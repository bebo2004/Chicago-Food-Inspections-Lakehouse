"""Chicago Food Inspections - Spark Lakehouse Pipeline

Course assignment implementation for Spark 3.5.7 + Delta Lake 3.2.1.
Student: Abdelrahman Adel Ahmed | Student ID: 202301698
Input: hdfs://namenode:9000/chicago/raw/food_inspections.csv
Output: HDFS paths below /chicago/lakehouse

Run from the Spark container with --master spark://spark-master:7077,
--packages io.delta:delta-spark_2.12:3.2.1 and the Delta extension/catalog
configurations shown in the accompanying instructions.
"""

from datetime import timedelta
from time import perf_counter

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Row, Window
from pyspark.sql.functions import (
    avg,
    col,
    coalesce,
    count,
    countDistinct,
    current_timestamp,
    explode,
    lit,
    lower,
    max as spark_max,
    min as spark_min,
    regexp_replace,
    round as spark_round,
    split,
    sum as spark_sum,
    to_date,
    trim,
    when,
    year,
    row_number,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    DateType,
    DoubleType,
)


# -----------------------------------------------------------------------------
# 0. Configuration and helpers
# -----------------------------------------------------------------------------

HDFS_BASE = "/chicago"
RAW_CSV = f"{HDFS_BASE}/raw/food_inspections.csv"
LAKEHOUSE = f"{HDFS_BASE}/lakehouse"
PARQUET_SNAPPY = f"{HDFS_BASE}/parquet/snappy"
PARQUET_GZIP = f"{HDFS_BASE}/parquet/gzip"
BRONZE_PATH = f"{LAKEHOUSE}/bronze"
SILVER_PATH = f"{LAKEHOUSE}/silver"
QUARANTINE_PATH = f"{LAKEHOUSE}/quality_quarantine"
QUALITY_PATH = f"{LAKEHOUSE}/quality_summary"
GOLD_PATH = f"{LAKEHOUSE}/gold"
INCREMENTAL_PATH = f"{LAKEHOUSE}/incremental_inspections"
DELTA_DEMO_PATH = f"{LAKEHOUSE}/delta_operations_demo"


def log(title):
    print("\n" + "=" * 88)
    print(title)
    print("=" * 88, flush=True)


def elapsed(label, action):
    start = perf_counter()
    result = action()
    seconds = perf_counter() - start
    print(f"{label}: {seconds:.3f} seconds", flush=True)
    return result, seconds


def hdfs_size(path):
    jvm = spark._jvm
    jpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = jpath.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(jpath):
        return 0
    return int(fs.getContentSummary(jpath).getLength())


def show_size(label, path):
    size = hdfs_size(path)
    print(f"{label}: {size:,} bytes ({size / (1024 * 1024):.2f} MiB)", flush=True)
    return size


def write_delta(df, path, partition_cols=None):
    """Overwrite a Delta output including its schema, for repeatable reruns."""
    writer = (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
    )
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.save(path)


def delta_safe_column_name(name):
    """Return a Delta-compatible column name for source headers with spaces/symbols."""
    import re
    cleaned = re.sub(r"[^A-Za-z0-9_]+", "_", name.strip()).strip("_").lower()
    return cleaned or "unnamed_column"


def safe_delta_count(path):
    return spark.read.format("delta").load(path).count()


# -----------------------------------------------------------------------------
# 1. Spark session and explicit CSV schema
# -----------------------------------------------------------------------------

spark = (
    SparkSession.builder
    .appName("ChicagoFoodInspectionsLakehouse")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

log("ASSIGNMENT START: CHICAGO FOOD INSPECTIONS")
print("Dataset path:", RAW_CSV)
print("Spark version:", spark.version)

schema = StructType([
    StructField("Inspection ID", StringType(), True),
    StructField("DBA Name", StringType(), True),
    StructField("AKA Name", StringType(), True),
    StructField("License #", StringType(), True),
    StructField("Facility Type", StringType(), True),
    StructField("Risk", StringType(), True),
    StructField("Address", StringType(), True),
    StructField("City", StringType(), True),
    StructField("State", StringType(), True),
    StructField("Zip", StringType(), True),
    StructField("Inspection Date", StringType(), True),
    StructField("Inspection Type", StringType(), True),
    StructField("Results", StringType(), True),
    StructField("Violations", StringType(), True),
    StructField("Latitude", StringType(), True),
    StructField("Longitude", StringType(), True),
    StructField("Location", StringType(), True),
])

log("PART 1: READ CSV WITH AN EXPLICIT SCHEMA")
raw = spark.read.csv(RAW_CSV, header=True, schema=schema, mode="PERMISSIVE")
raw_count, raw_count_seconds = elapsed("CSV row count scan", lambda: raw.count())
print("CSV row count value:", raw_count)
print("CSV count scan time: {:.3f} seconds".format(raw_count_seconds))
print("CSV columns:", len(raw.columns))
raw.printSchema()

# Parse common date representations. Blank and malformed dates remain null for QA.
parsed_date = coalesce(
    to_date(trim(col("Inspection Date")), "MM/dd/yyyy"),
    to_date(trim(col("Inspection Date")), "M/d/yyyy"),
    to_date(trim(col("Inspection Date")), "yyyy-MM-dd"),
)
prepared = (
    raw.withColumn("inspection_date_parsed", parsed_date)
       .withColumn("inspection_year", year(col("inspection_date_parsed")))
       .withColumn("_ingested_at", current_timestamp())
)

# -----------------------------------------------------------------------------
# 2. CSV -> Parquet, partitioning, query timing and compression comparison
# -----------------------------------------------------------------------------

log("PART 2: CSV TO PARTITIONED PARQUET")
for codec, path in [("snappy", PARQUET_SNAPPY), ("gzip", PARQUET_GZIP)]:
    spark.conf.set("spark.sql.parquet.compression.codec", codec)
    _, seconds = elapsed(
        f"Write Parquet ({codec})",
        lambda p=path: prepared.write.mode("overwrite").partitionBy("inspection_year").parquet(p),
    )
    print(f"Parquet {codec} write time: {seconds:.3f} seconds")

csv_bytes = show_size("Raw CSV size", f"{HDFS_BASE}/raw")
snappy_bytes = show_size("Partitioned Parquet Snappy size", PARQUET_SNAPPY)
gzip_bytes = show_size("Partitioned Parquet Gzip size", PARQUET_GZIP)

csv_query_df = prepared
parquet_query_df = spark.read.parquet(PARQUET_SNAPPY)

query_functions = [
    ("Q1 - inspection outcomes", lambda d: d.groupBy("Results").count().orderBy("Results")),
    ("Q2 - inspections by risk", lambda d: d.groupBy("Risk").count().orderBy("Risk")),
    ("Q3 - inspections by year", lambda d: d.groupBy("inspection_year").count().orderBy("inspection_year")),
]

csv_timings = {}
parquet_timings = {}
for label, query in query_functions:
    result, seconds = elapsed(f"CSV {label}", lambda q=query: query(csv_query_df).collect())
    csv_timings[label] = seconds
    print("CSV result sample:", result[:12])
    result, seconds = elapsed(f"Parquet {label}", lambda q=query: query(parquet_query_df).collect())
    parquet_timings[label] = seconds
    print("Parquet result sample:", result[:12])

print("\nCSV vs Parquet query timings (seconds):")
for label, _ in query_functions:
    print(label, "CSV=", round(csv_timings[label], 3), "Parquet=", round(parquet_timings[label], 3))

print("\nParquet compression comparison:")
print("Snappy MiB:", round(snappy_bytes / (1024 * 1024), 2))
print("Gzip MiB:", round(gzip_bytes / (1024 * 1024), 2))

# -----------------------------------------------------------------------------
# 3. Bronze, Silver, quality checks and violation parsing
# -----------------------------------------------------------------------------

log("PART 3: BRONZE DELTA TABLE")
# Delta Lake rejects source CSV headers containing spaces or symbols (for example,
# "Inspection ID" and "License #"). Keep the original source untouched for the
# CSV/Parquet comparison, but normalize headers in the Bronze Delta layer.
bronze_prepared = prepared.toDF(*[delta_safe_column_name(c) for c in prepared.columns])
write_delta(bronze_prepared, BRONZE_PATH, ["inspection_year"])
bronze = spark.read.format("delta").load(BRONZE_PATH)
print("Bronze rows:", bronze.count())
print("Bronze columns:", bronze.columns)
show_size("Bronze Delta size", BRONZE_PATH)

log("PART 4: SILVER CLEANING AND DATA QUALITY")
normalized = prepared.select(
    col("Inspection ID").cast(LongType()).alias("inspection_id"),
    trim(col("DBA Name")).alias("dba_name"),
    trim(col("AKA Name")).alias("aka_name"),
    trim(col("License #")).alias("license_number"),
    trim(col("Facility Type")).alias("facility_type"),
    trim(col("Risk")).alias("risk"),
    trim(col("Address")).alias("address"),
    trim(col("City")).alias("city"),
    trim(col("State")).alias("state"),
    trim(col("Zip")).alias("zip_code"),
    col("inspection_date_parsed").alias("inspection_date"),
    trim(col("Inspection Type")).alias("inspection_type"),
    trim(col("Results")).alias("result"),
    trim(col("Violations")).alias("violations"),
    col("Latitude").cast(DoubleType()).alias("latitude"),
    col("Longitude").cast(DoubleType()).alias("longitude"),
    trim(col("Location")).alias("location"),
    col("inspection_year").cast("int").alias("inspection_year"),
)

# Empty strings are converted to null for selected text fields.
for field in ["dba_name", "facility_type", "risk", "city", "state", "result", "violations"]:
    normalized = normalized.withColumn(field, when(trim(col(field)) == "", None).otherwise(col(field)))

invalid = normalized.filter(
    col("inspection_id").isNull()
    | col("inspection_date").isNull()
    | col("result").isNull()
)
valid = normalized.filter(
    col("inspection_id").isNotNull()
    & col("inspection_date").isNotNull()
    & col("result").isNotNull()
)

invalid_count, _ = elapsed("Invalid records count", lambda: invalid.count())
valid_count, _ = elapsed("Valid records before deduplication", lambda: valid.count())

window = Window.partitionBy("inspection_id").orderBy(col("inspection_date").desc())
deduplicated = (
    valid.withColumn("_row_number", row_number().over(window))
         .filter(col("_row_number") == 1)
         .drop("_row_number")
)
silver_count, _ = elapsed("Silver distinct inspection count", lambda: deduplicated.count())
duplicate_count = valid_count - silver_count

silver = deduplicated.withColumn(
    "facility_type", coalesce(col("facility_type"), lit("Unknown"))
).withColumn(
    "risk", coalesce(col("risk"), lit("Unknown"))
).withColumn(
    "city", coalesce(col("city"), lit("Unknown"))
)

write_delta(invalid, QUARANTINE_PATH)
write_delta(silver, SILVER_PATH, ["inspection_year"])
silver = spark.read.format("delta").load(SILVER_PATH)
silver_count = silver.count()

quality_summary = spark.createDataFrame([
    (int(raw_count), int(invalid_count), int(duplicate_count), int(silver_count),
     int(normalized.filter(col("risk").isNull()).count()),
     int(normalized.filter(col("inspection_date").isNull()).count()))
], ["raw_rows", "invalid_rows_quarantined", "duplicate_rows_removed", "silver_rows", "missing_risk_before_fill", "invalid_or_missing_dates"])
write_delta(quality_summary, QUALITY_PATH)
print("Data quality summary:")
quality_summary.show(truncate=False)
print("Quarantine rows available at:", QUARANTINE_PATH)
print("Silver schema:")
silver.printSchema()
show_size("Silver Delta size", SILVER_PATH)

# Parse the pipe-separated violation descriptions into one row per violation.
log("PART 5: PARSE VIOLATIONS")
violations = (
    silver.select("inspection_id", "inspection_date", "risk", "result", explode(split(col("violations"), r"\s*\|\s*")).alias("violation_raw"))
          .withColumn("violation", trim(regexp_replace(col("violation_raw"), r"^\s*\d+\.\s*", "")))
          .filter(col("violation").isNotNull() & (col("violation") != "") & (~lower(col("violation")).contains("no violations")))
          .drop("violation_raw")
)

# -----------------------------------------------------------------------------
# 4. Gold tables, KPIs and findings
# -----------------------------------------------------------------------------

log("PART 6: GOLD TABLES AND KPIs")
result_lower = lower(trim(col("result")))
pass_expr = (result_lower == "pass")
fail_expr = result_lower.contains("fail")
condition_expr = result_lower.contains("condition")
high_risk_expr = lower(col("risk")).contains("high")

kpis = silver.agg(
    count("*").alias("total_inspections"),
    countDistinct("license_number").alias("distinct_facilities_by_license"),
    spark_sum(when(pass_expr, 1).otherwise(0)).alias("passed_inspections"),
    spark_sum(when(fail_expr, 1).otherwise(0)).alias("failed_inspections"),
    spark_sum(when(condition_expr, 1).otherwise(0)).alias("pass_with_conditions"),
    spark_sum(when(high_risk_expr, 1).otherwise(0)).alias("high_risk_inspections"),
).withColumn("pass_rate_pct", spark_round(col("passed_inspections") / col("total_inspections") * 100, 2)) \
 .withColumn("fail_rate_pct", spark_round(col("failed_inspections") / col("total_inspections") * 100, 2)) \
 .withColumn("conditional_rate_pct", spark_round(col("pass_with_conditions") / col("total_inspections") * 100, 2)) \
 .withColumn("high_risk_rate_pct", spark_round(col("high_risk_inspections") / col("total_inspections") * 100, 2))

by_year = silver.groupBy("inspection_year", "result").count().orderBy("inspection_year", "result")
by_risk = silver.groupBy("risk", "result").count().orderBy("risk", "result")
by_facility = silver.groupBy("facility_type", "result").count().orderBy("facility_type", "result")
by_city = silver.groupBy("city", "result").count().orderBy("city", "result")
common_violations = violations.groupBy("violation").count().orderBy(col("count").desc())

write_delta(kpis, f"{GOLD_PATH}/kpis")
write_delta(by_year, f"{GOLD_PATH}/outcomes_by_year")
write_delta(by_risk, f"{GOLD_PATH}/outcomes_by_risk")
write_delta(by_facility, f"{GOLD_PATH}/outcomes_by_facility_type")
write_delta(by_city, f"{GOLD_PATH}/outcomes_by_city")
write_delta(common_violations, f"{GOLD_PATH}/common_violations")

print("GOLD KPIs:")
kpis.show(truncate=False)
print("Outcomes by risk:")
by_risk.show(30, truncate=False)
print("Top facility types by inspection volume:")
silver.groupBy("facility_type").count().orderBy(col("count").desc()).show(10, truncate=False)
print("Top common violations:")
common_violations.show(10, truncate=False)

# -----------------------------------------------------------------------------
# 5. Delta Lake demonstrations: APPEND, MERGE, time travel, schema evolution,
#    history and a check constraint. This is an isolated demonstration table.
# -----------------------------------------------------------------------------

log("PART 7: DELTA OPERATIONS DEMONSTRATION")
demo_columns = ["inspection_id", "inspection_date", "result", "facility_type", "risk"]
demo_seed = silver.select(*demo_columns).limit(10)
write_delta(demo_seed, DELTA_DEMO_PATH)
print("Initial demo rows:", safe_delta_count(DELTA_DEMO_PATH))

# APPEND: append a copy of one existing sample row to demonstrate a new Delta version.
demo_seed.limit(1).write.format("delta").mode("append").save(DELTA_DEMO_PATH)
print("Rows after APPEND:", safe_delta_count(DELTA_DEMO_PATH))

# MERGE: update one matching row and insert one synthetic demonstration row.
demo_current = spark.read.format("delta").load(DELTA_DEMO_PATH)
max_id = demo_current.agg(spark_max("inspection_id")).first()[0] or 0
updated_row = demo_current.limit(1).withColumn("risk", lit("DEMO_MERGED"))

# Build the synthetic MERGE row against the actual current schema. This is
# robust if an earlier interrupted run left an evolved demo schema in HDFS.
insert_values = {field.name: None for field in demo_current.schema.fields}
insert_values.update({
    "inspection_id": int(max_id) + 1_000_000,
    "inspection_date": None,
    "result": "DEMO INSERT",
    "facility_type": "DEMO FACILITY",
    "risk": "DEMO RISK",
})
insert_row = spark.createDataFrame([insert_values], schema=demo_current.schema)
merge_source = updated_row.unionByName(insert_row)
DeltaTable.forPath(spark, DELTA_DEMO_PATH).alias("target").merge(
    merge_source.alias("source"), "target.inspection_id = source.inspection_id"
).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
print("Rows after MERGE:", safe_delta_count(DELTA_DEMO_PATH))

# TIME TRAVEL: read the first version before APPEND and MERGE.
time_travel = spark.read.format("delta").option("versionAsOf", 0).load(DELTA_DEMO_PATH)
print("Version 0 rows (Time Travel):", time_travel.count())

# SCHEMA EVOLUTION: append a new nullable column using mergeSchema.
evolved = spark.read.format("delta").load(DELTA_DEMO_PATH).limit(1).withColumn("evolution_note", lit("added with mergeSchema"))
evolved.write.format("delta").option("mergeSchema", "true").mode("append").save(DELTA_DEMO_PATH)
print("Schema after evolution:")
spark.read.format("delta").load(DELTA_DEMO_PATH).printSchema()

# CONSTRAINT: all demo inspection IDs must be positive. Attempt an invalid write
# and report whether Delta rejects it.
try:
    spark.sql(
        f"ALTER TABLE delta.`{DELTA_DEMO_PATH}` "
        "ADD CONSTRAINT positive_demo_inspection_id CHECK (inspection_id > 0)"
    )
    print("Constraint added: inspection_id > 0")
    evolved_schema = spark.read.format("delta").load(DELTA_DEMO_PATH).schema
    invalid_values = {field.name: None for field in evolved_schema.fields}
    invalid_values.update({
        "inspection_id": -1,
        "result": "INVALID",
        "facility_type": "DEMO",
        "risk": "DEMO",
    })
    invalid_demo = spark.createDataFrame([invalid_values], schema=evolved_schema)
    try:
        invalid_demo.write.format("delta").mode("append").save(DELTA_DEMO_PATH)
        print("WARNING: invalid demo append was not rejected by the constraint")
    except Exception as exc:
        print("Expected constraint rejection:", str(exc)[:500])
except Exception as exc:
    print("Constraint demonstration needs review on this runtime:", str(exc)[:500])

print("Delta table history:")
DeltaTable.forPath(spark, DELTA_DEMO_PATH).history().show(20, truncate=False)

# -----------------------------------------------------------------------------
# 6. Three date-based incremental batches; MERGE makes reruns idempotent.
# -----------------------------------------------------------------------------

log("PART 8: THREE DATE-BASED INCREMENTAL BATCHES")
date_bounds = silver.agg(spark_min("inspection_date").alias("min_date"), spark_max("inspection_date").alias("max_date")).first()
min_date, max_date = date_bounds["min_date"], date_bounds["max_date"]
if min_date is None or max_date is None:
    raise RuntimeError("No valid inspection dates were parsed; inspect the source date format.")

span_days = (max_date - min_date).days + 1
cut1 = min_date + timedelta(days=max(1, span_days // 3))
cut2 = min_date + timedelta(days=max(2, (2 * span_days) // 3))
print("Date range:", min_date, "to", max_date)
print("Batch boundaries:", cut1, cut2)

# Start fresh for a reproducible assignment run. The MERGE step itself is idempotent.
silver.limit(0).write.format("delta").mode("overwrite").save(INCREMENTAL_PATH)
batches = [
    ("batch_1_initial", min_date, cut1),
    ("batch_2_incremental", cut1, cut2),
    ("batch_3_incremental", cut2, max_date + timedelta(days=1)),
]

for batch_name, start_date, end_date in batches:
    batch_df = silver.filter((col("inspection_date") >= lit(start_date)) & (col("inspection_date") < lit(end_date)))
    batch_rows = batch_df.count()
    DeltaTable.forPath(spark, INCREMENTAL_PATH).alias("target").merge(
        batch_df.alias("source"), "target.inspection_id = source.inspection_id"
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    print(batch_name, "date range", start_date, "to", end_date, "rows", batch_rows,
          "incremental table rows", safe_delta_count(INCREMENTAL_PATH))

# Re-run batch 1 to demonstrate no duplicate records are created.
first_batch = silver.filter((col("inspection_date") >= lit(min_date)) & (col("inspection_date") < lit(cut1)))
before_rerun = safe_delta_count(INCREMENTAL_PATH)
DeltaTable.forPath(spark, INCREMENTAL_PATH).alias("target").merge(
    first_batch.alias("source"), "target.inspection_id = source.inspection_id"
).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
after_rerun = safe_delta_count(INCREMENTAL_PATH)
print("Idempotency test - rows before rerun:", before_rerun, "rows after rerun:", after_rerun)

# -----------------------------------------------------------------------------
# 7. Optimization experiments: partition pruning and caching; formatted plans.
# -----------------------------------------------------------------------------

log("PART 9: OPTIMIZATION EXPERIMENTS")
latest_year = silver.agg(spark_max("inspection_year")).first()[0]
print("Selected inspection year for partition pruning:", latest_year)

expr_query = silver.filter(year(col("inspection_date")) == lit(latest_year)).groupBy("risk").count()
partition_query = silver.filter(col("inspection_year") == lit(latest_year)).groupBy("risk").count()
_, expr_seconds = elapsed("Year filter using date expression", lambda: expr_query.collect())
_, partition_seconds = elapsed("Year filter using partition column", lambda: partition_query.collect())
print("Plan for partition-column filter:")
partition_query.explain("formatted")

_, uncached_seconds = elapsed("Group by risk before cache", lambda: silver.groupBy("risk").count().collect())
silver.cache()
silver.count()  # materialize the cache before measuring the same query
_, cached_seconds = elapsed("Group by risk after cache", lambda: silver.groupBy("risk").count().collect())
print("Plan for cached-data query:")
silver.groupBy("risk").count().explain("formatted")
print("Optimization comparison (seconds):")
print("Date expression:", round(expr_seconds, 3), "partition column:", round(partition_seconds, 3))
print("Before cache:", round(uncached_seconds, 3), "after cache:", round(cached_seconds, 3))

# -----------------------------------------------------------------------------
# 8. Final evidence summary
# -----------------------------------------------------------------------------

log("FINAL OUTPUT LOCATIONS AND EVIDENCE CHECKLIST")
for label, path in [
    ("Bronze Delta", BRONZE_PATH),
    ("Silver Delta", SILVER_PATH),
    ("Quarantine", QUARANTINE_PATH),
    ("Quality summary", QUALITY_PATH),
    ("Gold KPIs", f"{GOLD_PATH}/kpis"),
    ("Gold outcomes by risk", f"{GOLD_PATH}/outcomes_by_risk"),
    ("Gold common violations", f"{GOLD_PATH}/common_violations"),
    ("Incremental Delta", INCREMENTAL_PATH),
    ("Delta operations demo", DELTA_DEMO_PATH),
]:
    print(label, "->", path, "| size", f"{hdfs_size(path) / (1024 * 1024):.2f} MiB")

print("\nIMPORTANT: Save this console output and capture screenshots of:")
print("1) CSV schema and row count; 2) CSV/Parquet timings and compression sizes;")
print("3) Bronze/Silver/Gold locations and quality summary; 4) Delta history and operations;")
print("5) KPI/findings outputs; 6) three batch counts and idempotency test;")
print("7) formatted execution plans and optimization timings; 8) Spark Master UI.")

spark.stop()
print("\nPIPELINE COMPLETED")
