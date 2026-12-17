"""Spark Structured Streaming : Kafka -> HDFS + /exports.

Trois requêtes sur le même flux Kafka :
  1. brut      : tous les passages en Parquet dans hdfs:///data/streaming/passages (historique)
  2. retards   : retard moyen par gare, ligne et fenêtre de 15 min (agrégat avec état)
                 -> hdfs:///data/gold/rt_retards_par_ligne + /exports/rt_retards_par_ligne.parquet
  3. snapshot  : passages de la dernière collecte -> /exports/rt_derniers_passages.parquet
"""
import os

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

KAFKA = "kafka:9092"
TOPIC = "prim.passages"
HDFS = "hdfs://namenode:8020"
FENETRE = "15 minutes"  # aligné sur la collecte par défaut (POLL_SECONDS=900)
CLES = ["fenetre_debut", "arret_nom", "ligne_id"]

SCHEMA = StructType([
    StructField(nom, StringType())
    for nom in (
        "ts_collecte", "arret_id", "arret_nom", "ligne_id", "direction",
        "heure_prevue", "heure_estimee", "statut", "course_id",
    )
])

spark = (
    SparkSession.builder.appName("stream_passages")
    .config("spark.sql.session.timeZone", "Europe/Paris")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

brut = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

passages = (
    brut.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("p"))
    .select("p.*")
    .withColumn("ts_collecte", F.col("ts_collecte").cast("timestamp"))
    .withColumn("heure_prevue", F.col("heure_prevue").cast("timestamp"))
    .withColumn("heure_estimee", F.col("heure_estimee").cast("timestamp"))
    # Retard calculable seulement si l'heure théorique est fournie (souvent absente pour bus/métro)
    .withColumn(
        "retard_s",
        F.unix_timestamp("heure_estimee") - F.unix_timestamp("heure_prevue"),
    )
    .withColumn("date", F.to_date("ts_collecte"))
)


def exporter(df_pandas, nom):
    """Écriture atomique dans /exports pour que le dashboard ne lise jamais un fichier à moitié écrit."""
    temporaire = f"/exports/.{nom}.tmp"
    df_pandas.to_parquet(temporaire, index=False)
    os.replace(temporaire, f"/exports/{nom}")


# 1. Flux brut -> HDFS
requete_brut = (
    passages.writeStream.format("parquet")
    .option("path", f"{HDFS}/data/streaming/passages")
    .option("checkpointLocation", f"{HDFS}/checkpoints/passages_brut")
    .partitionBy("date")
    .trigger(processingTime="1 minute")
    .start()
)

# 2. Retard moyen par gare / ligne / fenêtre
# Une même course revient à chaque collecte tant qu'elle n'est pas passée :
# on compte donc les courses distinctes (approx_count_distinct).
retards = (
    passages.filter(F.col("retard_s").isNotNull())
    .withWatermark("ts_collecte", "1 hour")
    .groupBy(F.window("ts_collecte", FENETRE), "arret_nom", "ligne_id")
    .agg(
        F.round(F.avg("retard_s")).cast("int").alias("retard_moyen_s"),
        F.approx_count_distinct("course_id").alias("nb_passages"),
        F.round(F.avg((F.col("retard_s") >= 300).cast("int")) * 100, 1).alias("pct_retard_5min"),
    )
    .select(
        F.col("window.start").alias("fenetre_debut"),
        F.col("window.end").alias("fenetre_fin"),
        "arret_nom", "ligne_id", "retard_moyen_s", "nb_passages", "pct_retard_5min",
    )
)


def ecrire_retards(batch, batch_id):
    """Mode update : le batch ne contient que les fenêtres modifiées, on les fusionne avec l'existant."""
    nouveau = batch.toPandas()
    if nouveau.empty:
        return
    chemin = "/exports/rt_retards_par_ligne.parquet"
    if os.path.exists(chemin):
        nouveau = pd.concat([pd.read_parquet(chemin), nouveau])
    complet = nouveau.drop_duplicates(CLES, keep="last").sort_values(CLES)
    exporter(complet, "rt_retards_par_ligne.parquet")
    spark.createDataFrame(complet).write.mode("overwrite").parquet(f"{HDFS}/data/gold/rt_retards_par_ligne")
    print(f"[retards] batch {batch_id} : {len(complet)} lignes exportées", flush=True)


requete_retards = (
    retards.writeStream.outputMode("update")
    .foreachBatch(ecrire_retards)
    .option("checkpointLocation", f"{HDFS}/checkpoints/retards_par_ligne")
    .trigger(processingTime="1 minute")
    .start()
)


# 3. Dernière collecte (trains en retard en ce moment)
def ecrire_snapshot(batch, batch_id):
    derniere = batch.agg(F.max("ts_collecte")).first()[0]
    if derniere is None:
        return
    snapshot = (
        batch.filter(F.col("ts_collecte") == derniere)
        .dropDuplicates(["arret_id", "course_id"])
        .drop("date")
        .toPandas()
    )
    exporter(snapshot, "rt_derniers_passages.parquet")
    print(f"[snapshot] batch {batch_id} : {len(snapshot)} passages à {derniere}", flush=True)


requete_snapshot = (
    passages.writeStream.foreachBatch(ecrire_snapshot)
    .option("checkpointLocation", f"{HDFS}/checkpoints/derniers_passages")
    .trigger(processingTime="1 minute")
    .start()
)

spark.streams.awaitAnyTermination()
