FROM apache/spark:4.0.4-python3

ARG KAFKA_PACKAGE=org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.4
ENV KAFKA_PACKAGE=${KAFKA_PACKAGE} \
    IVY_DIR=/opt/spark/ivy \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

USER root
COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt \
    && mkdir -p /opt/app /opt/spark/ivy /opt/spark/checkpoints \
    && chown -R spark:spark /opt/app /opt/spark/ivy /opt/spark/checkpoints

WORKDIR /opt/app
COPY --chown=spark:spark main.py ./
COPY --chown=spark:spark stream/ stream/

USER spark

# Download the Kafka connector at build time, so containers start without fetching it.
RUN printf 'from pyspark.sql import SparkSession\nSparkSession.builder.getOrCreate().stop()\n' > /tmp/resolve.py \
    && /opt/spark/bin/spark-submit --conf spark.jars.ivy=${IVY_DIR} --packages ${KAFKA_PACKAGE} /tmp/resolve.py \
    && rm /tmp/resolve.py

CMD ["sh", "-c", "exec /opt/spark/bin/spark-submit --master local[2] --conf spark.driver.memory=1g --conf spark.sql.session.timeZone=UTC --conf spark.jars.ivy=${IVY_DIR} --packages ${KAFKA_PACKAGE} /opt/app/main.py"]
