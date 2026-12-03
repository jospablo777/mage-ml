# Spark Connect for the Spark stream tests (ADR-0047): Spark 4.1.4 in local mode, its Python
# workers on Python 3.12 with pyarrow and pandas (Spark needs the client's Python version;
# the image's own is 3.10), and in its jars, so it starts offline, the Kafka connector,
# Iceberg's runtime with its AWS bundle (S3FileIO for MinIO), and Delta, with Delta's
# extension and catalog set. 4.1 is the newest Spark that Iceberg (1.12) and Delta (4.4)
# both support. A
# foreachBatch function runs in a worker that is itself a Spark Connect client: the workers
# also have pyspark-client's libraries (grpcio, protobuf, zstandard).
FROM ghcr.io/astral-sh/uv:0.11.29 AS uv

FROM apache/spark:4.1.4-python3

USER root
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PYTHON_INSTALL_DIR=/opt/uv-python
RUN uv venv --python 3.12 /opt/workers \
    && uv pip install --python /opt/workers/bin/python pyarrow==26.0.0 pandas==3.0.6 \
        grpcio==1.84.0 grpcio-status==1.84.0 googleapis-common-protos==1.75.5 \
        protobuf==6.33.6 zstandard==0.25.0 pyyaml==6.0.3 \
    && mkdir -p /opt/ivy /checkpoints \
    && chown -R spark:spark /opt/workers /opt/uv-python /opt/ivy /checkpoints
ENV PYSPARK_PYTHON=/opt/workers/bin/python

# spark-submit resolves --packages before it looks for the class, which it then does not
# find; the resolved jars go into Spark's own. From a mirror of Maven Central first
# (ivysettings.xml), tried again after a pause when a server refuses.
COPY ivysettings.xml /opt/ivysettings.xml
USER spark
RUN for attempt in 1 2 3 4 5; do \
      /opt/spark/bin/spark-submit --conf spark.jars.ivy=/opt/ivy \
        --conf spark.jars.ivySettings=/opt/ivysettings.xml \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4,org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,org.apache.iceberg:iceberg-aws-bundle:1.12.0,io.delta:delta-spark_4.1_2.13:4.4.1 \
        --class none.Resolve /opt/spark/examples/jars/spark-examples.jar > /tmp/resolve.log 2>&1; \
      ls /opt/ivy/jars/*spark-sql-kafka*.jar > /dev/null 2>&1 && break; \
      tail -40 /tmp/resolve.log; sleep $((attempt * 20)); \
    done; \
    ls /opt/ivy/jars/*spark-sql-kafka*.jar
USER root
RUN cp /opt/ivy/jars/*.jar /opt/spark/jars/
USER spark

ENV SPARK_NO_DAEMONIZE=1
EXPOSE 15002
CMD ["/opt/spark/sbin/start-connect-server.sh", \
     "--master", "local[2]", \
     "--conf", "spark.driver.memory=1g", \
     "--conf", "spark.sql.shuffle.partitions=2", \
     "--conf", "spark.connect.grpc.binding.port=15002", \
     "--conf", "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension", \
     "--conf", "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog"]
HEALTHCHECK --interval=3s --timeout=5s --retries=100 \
    CMD bash -c 'echo > /dev/tcp/127.0.0.1/15002'
