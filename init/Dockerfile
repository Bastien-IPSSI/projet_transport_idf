FROM apache/hadoop:3.4.2-lean
USER root
RUN apt-get update && apt-get install -y --no-install-recommends python3 && rm -rf /var/lib/apt/lists/*
COPY init/init.sh init/download.py /opt/init/
COPY docker/hadoop/core-site.xml docker/hadoop/hdfs-site.xml /opt/hadoop/etc/hadoop/
RUN chmod +x /opt/init/init.sh
ENTRYPOINT ["/opt/init/init.sh"]
