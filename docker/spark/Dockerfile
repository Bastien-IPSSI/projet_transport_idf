FROM apache/spark:3.5.7-scala2.12-java17-python3-ubuntu
ENV PATH="/opt/spark/bin:${PATH}"
USER root
RUN python3 -m pip install --no-cache-dir 'numpy<2' pandas pyarrow==12.0.1 requests kafka-python
USER spark
