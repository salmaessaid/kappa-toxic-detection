FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps && rm -rf /var/lib/apt/lists/*
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
# Telecharge le connecteur Kafka une seule fois, au build
RUN python -c "from pyspark.sql import SparkSession as S; S.builder.config('spark.jars.packages','org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3').getOrCreate().stop()"
ENV PYTHONPATH=/app/ml:/app/spark PYTHONUNBUFFERED=1
WORKDIR /app
