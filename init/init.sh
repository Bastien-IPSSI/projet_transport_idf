#!/bin/sh
set -eu
python3 /opt/init/download.py
until hdfs dfs -test -d /; do sleep 3; done
hdfs dfs -rm -r -f /data/raw/validations /data/raw/gtfs /data/raw/referentiel
hdfs dfs -mkdir -p /data/raw/validations /data/raw/gtfs /data/raw/referentiel /data/processed /data/gold /data/streaming/passages /checkpoints
hdfs dfs -chmod -R 777 /data/processed /data/gold /data/streaming /checkpoints
hdfs dfs -put -f /data/raw/validations/* /data/raw/validations/
hdfs dfs -put -f /data/raw/gtfs/* /data/raw/gtfs/
hdfs dfs -put -f /data/raw/referentiel/* /data/raw/referentiel/
hdfs dfs -du -h /data/raw
bytes=$(hdfs dfs -du -s /data/raw | awk '{print $1}')
echo "Taille brute HDFS : $bytes octets"
test "$bytes" -ge 2000000000
