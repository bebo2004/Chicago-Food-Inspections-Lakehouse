# Chicago Food Inspections - Spark Lakehouse

## Student
Abdelrahman Adel Ahmed
Student ID: 202301698

## Dataset
City of Chicago Food Inspections
Downloaded: 17 December 2026
Rows: 239,439
Columns: 17

HDFS source:
`/chicago/raw/food_inspections.csv`

## Environment
- Apache Spark 3.5.7
- Hadoop 3.2.1
- Delta Lake 3.2.1
- Python 3.10.12
- Docker Desktop

## Project contents
- scripts: PySpark pipeline and Delta smoke test
- spark: Dockerfile and Hadoop configuration
- docker-compose.spark.yml: Spark master and worker
- reports: Final project report

## Run instructions

First start the existing Hadoop cluster from the
docker-hadoop project folder:

`docker compose up -d`

Then, from this project folder, start Spark:

`docker compose -f docker-compose.spark.yml up -d --build`

Copy the pipeline into the Spark container:

`docker cp scripts/Chicago_Food_Lakehouse_Pipeline.py hadoop-spark-master:/tmp/Chicago_Food_Lakehouse_Pipeline.py`

Run the pipeline:

`docker exec hadoop-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --packages io.delta:delta-spark_2.12:3.2.1 --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog --conf spark.executor.cores=1 --conf spark.executor.memory=512m /tmp/Chicago_Food_Lakehouse_Pipeline.py`

## Implemented tasks
1. Explicit-schema CSV ingestion.
2. Partitioned Parquet, compression and query comparisons.
3. Bronze, Silver and Gold Delta layers.
4. Data quality checks and quarantine.
5. Gold KPIs and violation analysis.
6. Delta APPEND, MERGE, Time Travel and schema evolution.
7. Date-based incremental batches and idempotency.
8. Partition pruning, caching and formatted execution plans.

## Data handling
The downloaded CSV and generated Parquet/Delta data files
are excluded from this repository.
