# Chicago Food Inspections - Spark Lakehouse

## Student
Abdelrahman Adel Ahmed
Student ID: 202301698

## Dataset
City of Chicago Food Inspections
Source: https://data.cityofchicago.org/Health-Human-Services/Food-Inspections/4ijn-s7e5
Download date: 2026-12-17
CSV rows: 239,439
CSV columns: 17

The dataset is stored in HDFS at:
`/chicago/raw/food_inspections.csv`

## Environment
- Apache Spark 3.5.7
- Hadoop 3.2.1
- Delta Lake 3.2.1
- Python 3.10.12
- Docker Desktop

## Run instructions

Start Hadoop:
`docker compose up -d`

Start Spark:
`docker compose -f docker-compose.spark.yml up -d`

Copy the script:
`docker cp scripts/Chicago_Food_Lakehouse_Pipeline.py hadoop-spark-master:/tmp/Chicago_Food_Lakehouse_Pipeline.py`

Run:
`docker exec hadoop-spark-master /opt/spark/bin/spark-submit --packages io.delta:delta-spark_2.12:3.2.1 --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog /tmp/Chicago_Food_Lakehouse_Pipeline.py`

## Experiments
- CSV and Parquet comparison
- Snappy and Gzip compression
- Bronze, Silver and Gold Delta layers
- Data quality and quarantine
- KPIs and violation analysis
- Delta APPEND, MERGE, Time Travel and schema evolution
- Incremental processing and idempotency
- Partition pruning and caching optimization

## Important
The downloaded CSV and generated data files are excluded from Git.
