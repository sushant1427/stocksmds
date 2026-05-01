import os
import boto3
import snowflake.connector
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

# ---------------- CONFIG ---------------- #

MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "password123"
BUCKET = "bronze-transactions"
LOCAL_DIR = "/opt/airflow/data/minio_downloads"

SNOWFLAKE_USER = "SUSHANT27"
SNOWFLAKE_PASSWORD = "Sushant1427@chavan"
SNOWFLAKE_ACCOUNT = "ey85427.ap-southeast-1"
SNOWFLAKE_WAREHOUSE = "COMPUTE_WH"
SNOWFLAKE_DB = "STOCKS_MDS"
SNOWFLAKE_SCHEMA = "STOCKS_MDS_COMMON"
SNOWFLAKE_TABLE = "BRONZE_STOCK_QUOTES_RAW"

# ---------------- TASK 1 ---------------- #

def download_from_minio():
    os.makedirs(LOCAL_DIR, exist_ok=True)

    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY
    )

    response = s3.list_objects_v2(Bucket=BUCKET)
    objects = response.get("Contents", [])

    local_files = []

    for obj in objects:
        key = obj["Key"]
        local_file = os.path.join(LOCAL_DIR, os.path.basename(key))

        s3.download_file(BUCKET, key, local_file)
        print(f"✅ Downloaded {key} -> {local_file}")

        local_files.append(local_file)

    print("📂 Total files downloaded:", local_files)
    return local_files


# ---------------- TASK 2 ---------------- #

def upload_to_snowflake(**kwargs):
    import snowflake.connector

    local_files = kwargs['ti'].xcom_pull(task_ids='download_minio')
    print("Files received from XCom:", local_files)

    if not local_files:
        print("No files to upload")
        return

    conn = snowflake.connector.connect(
        user=SNOWFLAKE_USER,
        password=SNOWFLAKE_PASSWORD,
        account=SNOWFLAKE_ACCOUNT,
        warehouse=SNOWFLAKE_WAREHOUSE,
        database=SNOWFLAKE_DB,
        schema=SNOWFLAKE_SCHEMA,
        role="ACCOUNTADMIN"
    )

    cur = conn.cursor()

    # 🔥 CRITICAL FIX
    cur.execute(f"USE DATABASE {SNOWFLAKE_DB}")
    cur.execute(f"USE SCHEMA {SNOWFLAKE_SCHEMA}")

    try:
        for f in local_files:
            print(f"Uploading: {f}")
            cur.execute(f"PUT file://{f} @%{SNOWFLAKE_TABLE} AUTO_COMPRESS=TRUE")

        stage_files = cur.execute(f"LIST @%{SNOWFLAKE_TABLE}").fetchall()
        print("Stage files:", stage_files)

        result = cur.execute(f"""
            COPY INTO STOCKS_MDS.STOCKS_MDS_COMMON.BRONZE_STOCK_QUOTES_RAW(V)
            FROM (
            SELECT $1 FROM @STOCKS_MDS.STOCKS_MDS_COMMON.%BRONZE_STOCK_QUOTES_RAW
            )
            FILE_FORMAT = (TYPE = JSON)
            ON_ERROR = 'CONTINUE';
        """).fetchall()

        print("COPY result:", result)

    finally:
        cur.close()
        conn.close()
# ---------------- DAG CONFIG ---------------- #

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2025, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    "minio_to_snowflake_pipeline",
    default_args=default_args,
    schedule_interval="*/5 * * * *",  # every 5 minutes
    catchup=False,
    description="Load data from MinIO to Snowflake",
) as dag:

    task1 = PythonOperator(
        task_id="download_minio",
        python_callable=download_from_minio,
    )

    task2 = PythonOperator(
        task_id="upload_to_snowflake",
        python_callable=upload_to_snowflake,
    )

    task1 >> task2