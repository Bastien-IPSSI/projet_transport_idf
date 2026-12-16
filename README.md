# Transport IDF

Projet Big Data sur les données ouvertes Île-de-France Mobilités.

## Démarrage

Prérequis : Docker Desktop démarré, au moins 8 Go de mémoire disponibles et suffisamment d'espace disque.

```powershell
docker compose up -d --build
docker compose ps
docker compose run --rm init
docker compose exec namenode hdfs dfs -du -h /data/raw
```

L'initialisation télécharge les archives annuelles de validations ferré et surface de 2015 à 2025, le GTFS, les arrêts et les lignes dans `data/raw`, puis copie les archives et leur contenu décompressé dans HDFS. Elle vérifie que les fichiers bruts dans HDFS atteignent 2 Go. Une nouvelle exécution conserve les téléchargements locaux.

Interfaces : HDFS <http://localhost:9870>, Spark <http://localhost:8080>, dashboard <http://localhost:8501> quand l'application de la personne B est présente.

Les scripts Spark sont montés sous `/opt/jobs` dans le conteneur `spark-master` :

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/jobs/batch/01_clean_validations.py
```

Le stockage HDFS persiste dans les volumes Docker. `docker compose down` n'efface pas ces volumes.

## Temps réel

Chaque membre peut créer son `.env` à partir de `.env.example` et renseigner `PRIM_API_KEY`. La clé est destinée au producteur de la personne C. Kafka est accessible aux conteneurs sur `kafka:9092` et à l'hôte sur `localhost:29092`. Le topic est `prim.passages`.

Le service `producer` démarre avec `docker compose up` : il interroge l'API PRIM toutes les 60 s pour 8 grandes gares et publie un message par passage dans `prim.passages`. Pour vérifier :

```powershell
docker compose logs producer --tail 5
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic prim.passages --max-messages 2
```

Le traitement Spark Streaming écrit les passages en Parquet dans `/data/streaming/passages` (l'init doit avoir été lancée pour créer les dossiers HDFS). Il se lance avec le connecteur de même version que Spark :

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7 /opt/jobs/streaming/stream_passages.py
```

## Données

- [Historique ferré](https://data.iledefrance-mobilites.fr/explore/dataset/histo-validations-reseau-ferre/)
- [Historique surface](https://data.iledefrance-mobilites.fr/explore/dataset/histo-validations-reseau-surface/)
- [GTFS](https://www.data.gouv.fr/datasets/horaires-prevus-sur-les-lignes-de-transport-en-commun-dile-de-france-gtfs-datahub)
- [Référentiel des arrêts](https://data.iledefrance-mobilites.fr/explore/dataset/arrets/)
- [Référentiel des lignes](https://data.iledefrance-mobilites.fr/explore/dataset/referentiel-des-lignes/)
