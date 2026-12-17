"""Prépare les référentiels Parquet des arrêts et des lignes IDFM."""

import argparse
import math

from pyspark.sql import SparkSession, functions as F


SOURCE = "hdfs:///data/raw/referentiel"
DESTINATION = "hdfs:///data/processed/referentiel"


def lambert93_to_latlon(x, y):
    # Paramètres Lambert-93 et projection inverse IGN (ALG0004).
    exponent = 0.725607765053267
    eccentricity = 0.0818191910428158
    if x is None or y is None:
        return None

    east = x - 700_000.0
    north = 12_655_612.049876 - y
    radius = math.hypot(east, north)
    if radius == 0 or not math.isfinite(radius):
        return None

    longitude = 3.0 + math.degrees(math.atan2(east, north) / exponent)
    isometric_latitude = math.log(11_754_255.426096 / radius) / exponent
    sine_latitude = math.tanh(isometric_latitude)
    for _ in range(6):
        correction = eccentricity * math.atanh(eccentricity * sine_latitude)
        sine_latitude = math.tanh(isometric_latitude + correction)
    return math.degrees(math.asin(sine_latitude)), longitude


def read_csv(spark, source, filename):
    return spark.read.options(
        header=True, sep=";", encoding="UTF-8", multiLine=True, escape='"', mode="FAILFAST"
    ).csv(f"{source.rstrip('/')}/{filename}")


def stop_columns(prefix):
    return (
        F.trim(F.col(f"{prefix}id")).alias("arret_id"),
        F.trim(F.col(f"{prefix}name")).alias("arret_nom"),
        F.expr(f"try_cast({prefix}xepsg2154 AS DOUBLE)").alias("x"),
        F.expr(f"try_cast({prefix}yepsg2154 AS DOUBLE)").alias("y"),
        F.lit(prefix).alias("type_arret"),
    )


def build_stops(spark, source):
    correspondances = read_csv(spark, source, "zones-de-correspondance.csv").select(
        *stop_columns("zdc"), F.trim(F.col("zdcid")).alias("arret_id_zdc")
    )
    zones = read_csv(spark, source, "zones-d-arrets.csv").select(
        *stop_columns("zda"), F.trim(F.col("zdcid")).alias("arret_id_zdc")
    )
    parents = zones.select(F.col("arret_id").alias("arret_id_zda"), "arret_id_zdc")
    stops = (
        read_csv(spark, source, "arrets.csv")
        .select(*stop_columns("arr"), F.trim(F.col("zdaid")).alias("arret_id_zda"), "arrgeopoint")
        .join(parents, "arret_id_zda", "left")
    )

    # Une ligne par identifiant de référence et le rattachement à sa ZdC.
    # Les ID_REFA_LDA historiques se joignent directement à arret_id quand ils existent.
    coordinates = F.udf(lambert93_to_latlon, "struct<lat:double,lon:double>")
    native_point = F.split(F.col("arrgeopoint"), ",", 2)
    return (
        correspondances.unionByName(zones).unionByName(stops.drop("arret_id_zda"), allowMissingColumns=True)
        .where(F.col("arret_id").isNotNull() & (F.col("arret_id") != ""))
        .withColumn("point", coordinates("x", "y"))
        .select(
            "arret_id",
            "arret_nom",
            F.coalesce(F.get(native_point, 0).cast("double"), "point.lat").alias("lat"),
            F.coalesce(F.get(native_point, 1).cast("double"), "point.lon").alias("lon"),
            "type_arret",
            "arret_id_zdc",
        )
        .distinct()
    )


def build_lines(spark, source):
    return (
        read_csv(spark, source, "referentiel-des-lignes.csv")
        .select(
            F.trim(F.col("id_line")).alias("ligne_id"),
            F.coalesce(F.trim(F.col("name_line")), F.trim(F.col("shortname_line"))).alias("ligne_nom"),
            F.lower(F.trim(F.col("transportmode"))).alias("mode"),
            F.trim(F.col("id_groupoflines")).alias("ligne_id_groupe"),
        )
        .where(F.col("ligne_id").isNotNull() & (F.col("ligne_id") != ""))
        .distinct()
    )


def validate_keys(table, key):
    count, distinct_count = table.agg(F.count("*"), F.countDistinct(key)).first()
    if count == 0:
        raise ValueError(f"Le référentiel {key} est vide")
    if count != distinct_count:
        raise ValueError(f"Le référentiel contient plusieurs entrées pour un même {key}")
    return count


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", default=SOURCE)
    parser.add_argument("--destination", default=DESTINATION)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Référentiel des arrêts et des lignes IDFM").getOrCreate()
    try:
        arrets = build_stops(spark, args.source).cache()
        lignes = build_lines(spark, args.source).cache()
        nb_arrets = validate_keys(arrets, "arret_id")
        nb_lignes = validate_keys(lignes, "ligne_id")

        destination = args.destination.rstrip("/")
        arrets.write.mode("overwrite").parquet(f"{destination}/arrets")
        lignes.write.mode("overwrite").parquet(f"{destination}/lignes")
        print(f"Référentiel : {nb_arrets} arrêts et zones, {nb_lignes} lignes commerciales.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
