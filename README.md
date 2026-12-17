# Chicago Food Inspections - Spark Lakehouse

## Student
Abdelrahman Adel Ahmed
Student ID: 202301698

## Dataset
City of Chicago Food Inspections
Downloaded: 17 December 2026
Rows: 239,439
Columns: 17

HDFS source: /chicago/raw/food_inspections.csv

## Environment
- Apache Spark 3.5.7
- Hadoop 3.2.1
- Delta Lake 3.2.1
- Python 3.10.12
- Docker Desktop

## Project structure
- scripts/: Main PySpark pipeline and Delta smoke test
- spark/: Spark Dockerfile and Hadoop configuration
- docker-compose.spark.yml: Spark master and worker setup
- README.md: Setup and execution instructions

## Run instructions

Start Hadoop from the docker-hadoop folder:
docker compose up -d

Start Spark from this project folder:
docker compose -f docker-compose.spark.yml up -d

Copy the pipeline:
docker cp scripts/Chicago_Food_Lakehouse_Pipeline.py hadoop-spark-master:/tmp/Chicago_Food_Lakehouse_Pipeline.py

Run the pipeline:
docker exec hadoop-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --packages io.delta:delta-spark_2.12:3.2.1 --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog --conf spark.executor.cores=1 --conf spark.executor.memory=512m /tmp/Chicago_Food_Lakehouse_Pipeline.py

## Implemented tasks
1. Explicit-schema CSV ingestion
2. CSV vs Parquet comparison
3. Snappy and Gzip compression
4. Bronze, Silver and Gold Delta layers
5. Data quality and quarantine
6. Gold KPIs and violation analysis
7. Delta APPEND, MERGE, Time Travel and schema evolution
8. Three incremental batches and idempotency
9. Partition pruning, caching and formatted execution plans

## Data handling
Downloaded datasets, generated data, reports and screenshots are excluded from Git.
