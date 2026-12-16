"""Calcule les agrégats de fréquentation et les exporte pour Streamlit."""

import argparse
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.pandas.types import to_arrow_schema


VALIDATIONS = "hdfs:///data/processed/validations"
REFERENTIEL = "hdfs:///data/processed/referentiel"
GOLD = "hdfs:///data/gold"
EXPORTS = "/exports"


def top_stations(validations, arrets):
    label = F.trim(F.col("arret_nom"))
    label = F.when(~F.upper(label).isin("", "?", "ND", "INCONNU", "NON DEFINI", "NON DÉFINI"), label)
    source_id = F.coalesce("arret_id_zdc", "arret_id_lda")
    # Un libellé exploitable garde sa place dans le classement si l'identifiant manque.
    source_key = F.coalesce(source_id, F.concat(F.lit("nom:"), F.upper(label)))
    station_counts = (
        validations.where(F.col("reseau") == "ferre")
        .select("annee", source_key.alias("id_source"), label.alias("nom_source"), "nb_validations")
        .where(F.col("id_source").isNotNull())
        .groupBy("annee", "id_source")
        .agg(F.sum("nb_validations").alias("nb_validations"), F.min("nom_source").alias("nom_source"))
    )

    parents = arrets.select(F.col("arret_id").alias("id_source"), "arret_id_zdc")
    yearly = (
        station_counts.join(parents, "id_source", "left")
        .withColumn("arret_id", F.coalesce("arret_id_zdc", "id_source"))
        .groupBy("annee", "arret_id")
        .agg(F.sum("nb_validations").alias("nb_validations"), F.min("nom_source").alias("nom_source"))
    )

    ranked = Window.partitionBy("annee").orderBy(F.desc("nb_validations"), "arret_id")
    return (
        yearly.join(arrets.select("arret_id", "arret_nom", "lat", "lon"), "arret_id", "left")
        .withColumn("arret_nom", F.coalesce("arret_nom", "nom_source"))
        .where(F.col("arret_nom").isNotNull())
        .withColumn("rang", F.row_number().over(ranked))
        .where(F.col("rang") <= 20)
        .select("annee", "arret_id", "arret_nom", "lat", "lon", "nb_validations")
    )


def write_tables(spark, tables, gold, exports):
    exports = Path(exports)
    exports.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".batch-", dir=exports) as staging:
        for name, table in tables.items():
            path = f"{gold.rstrip('/')}/{name}"
            table.write.mode("overwrite").parquet(path)

            # L'export est tiré du Parquet gold, avec les mêmes types même si la table est vide.
            saved = spark.read.parquet(path)
            saved.toPandas().to_parquet(
                Path(staging) / f"{name}.parquet", engine="pyarrow", index=False, schema=to_arrow_schema(saved.schema)
            )

        for name in tables:
            filename = f"{name}.parquet"
            (Path(staging) / filename).replace(exports / filename)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--validations", default=VALIDATIONS)
    parser.add_argument("--referentiel", default=REFERENTIEL)
    parser.add_argument("--gold", default=GOLD)
    parser.add_argument("--exports", default=EXPORTS)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Agrégats de fréquentation IDFM").getOrCreate()
    try:
        validations = spark.read.parquet(args.validations)
        referentiel = args.referentiel.rstrip("/")
        arrets = spark.read.parquet(f"{referentiel}/arrets")
        lignes = spark.read.parquet(f"{referentiel}/lignes")

        # Les totaux restent indépendants de la couverture du référentiel des arrêts.
        total = F.sum("nb_validations").alias("nb_validations")
        tables = {
            "validations_par_jour": validations.groupBy("date", "reseau").agg(total),
            "top_arrets": top_stations(validations, arrets),
            "validations_par_titre": validations.groupBy("annee", "categorie_titre").agg(total),
            "lignes": lignes.select("ligne_id", "ligne_nom", "mode"),
        }
        write_tables(spark, tables, args.gold, args.exports)
        print(f"Agrégats batch écrits dans {args.gold} et exportés dans {args.exports}.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
