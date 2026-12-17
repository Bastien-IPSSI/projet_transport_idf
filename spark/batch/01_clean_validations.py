"""Normalise les validations journalières d'Île-de-France Mobilités."""

import argparse
import codecs
import csv
import re
from collections import defaultdict
from functools import reduce
from pathlib import Path

from pyspark.sql import Observation, SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType

from idfm_xlsx import COLUMNS as XLSX_COLUMNS, DAILY_COLUMNS, read_workbook


SOURCE = "hdfs:///data/raw/validations"
DESTINATION = "hdfs:///data/processed/validations"
ARCHIVE_DIRECTORY = re.compile(r"(ferre|surface)_\d{4}")


def read_header(filesystem, path):
    stream = filesystem.open(path)
    try:
        sample = stream.readNBytes(64 * 1024)
    finally:
        stream.close()

    if sample.startswith((codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)):
        encoding, decoder = "UTF-16", "utf-16"
    else:
        encoding, decoder = "UTF-8", "utf-8-sig"

    try:
        # Le dernier caractère de l'échantillon peut être coupé au milieu.
        text = codecs.getincrementaldecoder(decoder)().decode(sample, final=False)
    except UnicodeDecodeError:
        encoding = "windows-1252"
        text = sample.decode(encoding, errors="replace")

    header = next(iter(text.splitlines()), "")
    for separator in (";", "\t", ","):
        fields = next(csv.reader([header], delimiter=separator))
        columns = tuple(value.strip().lower() for value in fields)
        if DAILY_COLUMNS.issubset(columns):
            return separator, encoding, columns
    return None


def find_daily_files(spark, source):
    # L'initialisation place les ZIP et les dossiers extraits au même niveau.
    root = spark._jvm.org.apache.hadoop.fs.Path(source)
    filesystem = root.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    text_files = defaultdict(list)
    excel_files = defaultdict(list)

    for entry in filesystem.listStatus(root):
        match = ARCHIVE_DIRECTORY.fullmatch(entry.getPath().getName())
        if not entry.isDirectory() or match is None:
            continue

        files = filesystem.listFiles(entry.getPath(), True)
        while files.hasNext():
            path = files.next().getPath()
            name = path.getName().lower()
            if name.startswith((".", "~$")):
                continue
            if name.endswith((".csv", ".txt", ".tsv")):
                layout = read_header(filesystem, path)
                if layout is not None:
                    text_files[(match[1], *layout)].append(path.toString())
                elif "_nb_" in name:
                    raise ValueError(f"En-tête de validations journalières inattendu dans {path}")
            elif name.endswith(".xlsx") and "_nb_" in name:
                excel_files[match[1]].append(path.toString())

    if not text_files and not excel_files:
        raise ValueError(f"Aucun fichier de validations journalières trouvé dans {source}")
    return text_files, excel_files


def read_text(spark, network, separator, encoding, columns, paths):
    schema = StructType([StructField(name, StringType()) for name in columns])
    raw = (
        spark.read.schema(schema)
        .options(header=True, sep=separator, encoding=encoding, multiLine=encoding == "UTF-16")
        .csv(paths)
    )
    return normalize_validations(raw, network)


def read_excel(spark, network, paths):
    workbooks = spark.read.format("binaryFile").load(paths).select("path", "content")
    rows = workbooks.rdd.flatMap(lambda workbook: read_workbook(workbook.path, workbook.content))
    schema = StructType([StructField(name, StringType()) for name in XLSX_COLUMNS])
    return normalize_validations(spark.createDataFrame(rows, schema), network)


def normalize_validations(raw, network):
    columns = raw.columns

    def optional_column(*names):
        for name in names:
            if name in columns:
                value = F.trim(F.col(name))
                return F.when(~value.isin("", "?"), value)
        return F.lit(None).cast("string")

    day = F.trim(F.col("jour"))
    date = F.coalesce(
        F.try_to_timestamp(day, F.lit("yyyy-MM-dd")),
        F.try_to_timestamp(day, F.lit("d/M/yyyy")),
        F.try_to_timestamp(day, F.lit("d/M/yy")),
    ).cast("date")
    title = F.upper(F.trim(F.col("categorie_titre")))
    count_text = F.trim(F.regexp_replace(F.lower(F.col("nb_vald")), r"[\s\u00a0\u202f]+", " "))

    # Certains fichiers IDFM séparent les milliers par des espaces, par exemple « 2 093 ».
    grouped_integer = r"^[+-]?[0-9]{1,3}( [0-9]{3})+$"
    raw = raw.withColumn(
        "nb_vald",
        F.when(count_text.rlike(grouped_integer), F.regexp_replace(count_text, " ", "")).otherwise(count_text),
    )

    # IDFM masque les valeurs de 1 à 4. On utilise 2 pour les agrégats.
    count = F.when(F.col("nb_vald") == "moins de 5", F.lit(2)).otherwise(F.expr("try_cast(nb_vald AS BIGINT)"))
    return raw.select(
        date.alias("date"),
        F.year(date).alias("annee"),
        F.lit(network).alias("reseau"),
        optional_column("id_refa_lda").alias("arret_id_lda"),
        optional_column("id_zdc").alias("arret_id_zdc"),
        optional_column("libelle_arret").alias("arret_nom"),
        optional_column("id_groupoflines", "id_groupofligne").alias("ligne_id_groupe"),
        F.when(title.isin("", "?") | title.isNull(), "NON DEFINI").otherwise(title).alias("categorie_titre"),
        count.alias("nb_validations"),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", default=SOURCE)
    parser.add_argument("--destination", default=DESTINATION)
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("Nettoyage des validations IDFM")
        .config("spark.sql.session.timeZone", "Europe/Paris")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .getOrCreate()
    )
    try:
        text_files, excel_files = find_daily_files(spark, args.source)
        frames = [read_text(spark, *layout, paths) for layout, paths in text_files.items()]
        if excel_files:
            spark.sparkContext.addPyFile(str(Path(__file__).with_name("idfm_xlsx.py").resolve()))
            frames.extend(read_excel(spark, network, paths) for network, paths in excel_files.items())
        validations = reduce(lambda left, right: left.unionByName(right), frames)

        valid = F.col("date").isNotNull() & F.coalesce(F.col("nb_validations") >= 0, F.lit(False))
        stats = Observation("nettoyage")
        observed = validations.observe(
            stats,
            F.count(F.lit(1)).alias("lues"),
            F.count(F.when(valid, 1)).alias("gardees"),
        )
        observed.filter(valid).write.mode("overwrite").partitionBy("annee", "reseau").parquet(args.destination)
        totals = stats.get
        print(f"Validations : {totals['gardees']} lignes écrites, {totals['lues'] - totals['gardees']} écartées.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
