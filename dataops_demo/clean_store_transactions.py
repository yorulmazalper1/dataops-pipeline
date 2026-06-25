"""
Clean dirty_store_transactions and full-load it into PostgreSQL.

Runs INSIDE the spark_client container via spark-submit (triggered by an
Airflow SSHOperator). The code is delivered to spark_client by git-sync
(no manual copy).

Flow:
  RustFS (object storage)  --boto3 download-->  local CSV
    -> PySpark cleaning
    -> PostgreSQL (traindb.public.clean_data_transactions, full load / overwrite)

The object is read from RustFS with boto3 (S3 GET), which is fully compatible
with RustFS. spark-submit only needs the PostgreSQL JDBC jar:
  --packages org.postgresql:postgresql:42.7.3
"""
import boto3
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ---- Object storage (RustFS, S3 compatible) ----
RUSTFS_ENDPOINT = "http://rustfs:9000"
ACCESS_KEY = "dataops"
SECRET_KEY = "Ankara06"
BUCKET = "dataops-bronze"
SRC_KEY = "raw/dirty_store_transactions.csv"
LOCAL_PATH = "/tmp/dirty_store_transactions.csv"

# ---- Sink (PostgreSQL) ----
PG_URL = "jdbc:postgresql://postgres:5432/traindb"
PG_TABLE = "public.clean_data_transactions"
PG_USER = "airflow"
PG_PASS = "airflow"

# Columns that hold money values like "$31.6" -> 31.6
MONEY_COLS = ["mrp", "cp", "discount", "sp"]
# Categorical / id columns that may contain stray special characters
TEXT_COLS = ["store_id", "store_location", "product_category", "product_id"]


def download_from_object_storage():
    """Read the raw object from RustFS (S3 GET) to a local file."""
    s3 = boto3.client(
        "s3",
        endpoint_url=RUSTFS_ENDPOINT,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
    )
    s3.download_file(BUCKET, SRC_KEY, LOCAL_PATH)
    print(f"Downloaded s3://{BUCKET}/{SRC_KEY} -> {LOCAL_PATH}")


def clean(df):
    # 1) normalise column names -> lower snake_case
    for c in df.columns:
        df = df.withColumnRenamed(c, c.strip().lower())

    # 2) trim every string column
    for c, t in df.dtypes:
        if t == "string":
            df = df.withColumn(c, F.trim(F.col(c)))

    # 3) strip special characters from text/id columns
    for c in TEXT_COLS:
        if c in df.columns:
            df = df.withColumn(c, F.regexp_replace(F.col(c), r"[^A-Za-z0-9 ]", ""))
            df = df.withColumn(c, F.trim(F.col(c)))

    # 4) money columns: drop "$" and any non-numeric char, cast to double
    for c in MONEY_COLS:
        if c in df.columns:
            df = df.withColumn(
                c, F.regexp_replace(F.col(c), r"[^0-9.]", "").cast("double")
            )

    # 5) parse the transaction date
    if "date" in df.columns:
        df = df.withColumn("date", F.to_date(F.col("date")))

    # 6) drop full-row duplicates
    df = df.dropDuplicates()

    # 7) drop rows missing a primary identifier
    key_cols = [c for c in ["store_id", "product_id"] if c in df.columns]
    if key_cols:
        df = df.na.drop(subset=key_cols)

    return df


def main():
    download_from_object_storage()

    spark = SparkSession.builder.appName("clean_store_transactions").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw = spark.read.csv(f"file://{LOCAL_PATH}", header=True, inferSchema=False)
    print(f"RAW rows:   {raw.count()}")

    clean_df = clean(raw)
    print(f"CLEAN rows: {clean_df.count()}")
    clean_df.printSchema()
    clean_df.show(5, truncate=False)

    (
        clean_df.write.format("jdbc")
        .option("url", PG_URL)
        .option("dbtable", PG_TABLE)
        .option("user", PG_USER)
        .option("password", PG_PASS)
        .option("driver", "org.postgresql.Driver")
        .mode("overwrite")  # full load
        .save()
    )
    print(f"WROTE clean data -> {PG_TABLE}")

    spark.stop()


if __name__ == "__main__":
    main()
