"""Normalise les fichiers texte de validations journalières d'Île-de-France Mobilités."""

import argparse
import codecs
import csv
import re
from collections import defaultdict
from functools import reduce

from pyspark.sql import Observation, SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType


SOURCE = "hdfs:///data/raw/validations"
DESTINATION = "hdfs:///data/processed/validations"
ARCHIVE_DIRECTORY = re.compile(r"(ferre|surface)_\d{4}")
DAILY_COLUMNS = {"jour", "categorie_titre", "nb_vald"}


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
    groups = defaultdict(list)
    excel_files = []

    for entry in filesystem.listStatus(root):
        match = ARCHIVE_DIRECTORY.fullmatch(entry.getPath().getName())
        if not entry.isDirectory() or match is None:
            continue

        files = filesystem.listFiles(entry.getPath(), True)
        while files.hasNext():
            path = files.next().getPath()
            name = path.getName().lower()
            if name.endswith((".csv", ".txt", ".tsv")):
                layout = read_header(filesystem, path)
                if layout is not None:
                    groups[(match[1], *layout)].append(path.toString())
                elif "_nb_" in name and not name.startswith(("._", "~$")):
                    raise ValueError(f"En-tête de validations journalières inattendu dans {path}")
            elif name.endswith(".xlsx") and "_nb_" in name:
                excel_files.append(path.toString())

    if not groups:
        raise ValueError(f"Aucun fichier texte de validations journalières trouvé dans {source}")
    if excel_files:
        print(f"Fichiers Excel journaliers non traités par ce job : {len(excel_files)}", flush=True)
    return groups


def read_validations(spark, network, separator, encoding, columns, paths):
    schema = StructType([StructField(name, StringType()) for name in columns])
    raw = (
        spark.read.schema(schema)
        .options(header=True, sep=separator, encoding=encoding, multiLine=encoding == "UTF-16")
        .csv(paths)
    )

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
    ).cast("date")
    title = F.upper(F.trim(F.col("categorie_titre")))
    count_text = F.regexp_replace(F.lower(F.trim(F.col("nb_vald"))), r"[\s\u00a0\u202f]+", " ")

    # IDFM masque les valeurs de 1 à 4. On utilise 2 pour les agrégats.
    count = F.when(count_text == "moins de 5", F.lit(2)).otherwise(
        F.expr("try_cast(trim(nb_vald) AS BIGINT)")
    )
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
        groups = find_daily_files(spark, args.source)
        frames = [read_validations(spark, *layout, paths) for layout, paths in groups.items()]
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
