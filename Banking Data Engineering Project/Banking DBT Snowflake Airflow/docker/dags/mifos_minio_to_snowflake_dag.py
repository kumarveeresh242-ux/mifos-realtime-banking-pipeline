import os
from datetime import datetime, timedelta

import boto3
import snowflake.connector
from airflow import DAG
from airflow.operators.python import PythonOperator

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
BUCKET = os.getenv("MIFOS_MINIO_BUCKET", "mifos-raw")
LOCAL_DIR = "/tmp/mifos_minio_downloads"

SNOWFLAKE_USER = os.getenv("SNOWFLAKE_USER")
SNOWFLAKE_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
SNOWFLAKE_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
SNOWFLAKE_DB = os.getenv("MIFOS_SNOWFLAKE_DB", "MIFOS")
SNOWFLAKE_SCHEMA = os.getenv("MIFOS_SNOWFLAKE_SCHEMA", "RAW")

TABLES = [
    t.strip()
    for t in os.getenv(
        "MYSQL_TABLES",
        "acc_gl_account,acc_gl_journal_entry,m_client,m_loan,m_loan_transaction,m_savings_account,m_savings_account_transaction",
    ).split(",")
    if t.strip()
]


def download_from_minio():
    os.makedirs(LOCAL_DIR, exist_ok=True)
    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )
    local_files = {}
    for table in TABLES:
        prefix = f"{table}/"
        paginator = s3.get_paginator("list_objects_v2")
        local_files[table] = []
        for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if not key.endswith(".parquet"):
                    continue
                local_file = os.path.join(LOCAL_DIR, f"{table}__{os.path.basename(key)}")
                s3.download_file(BUCKET, key, local_file)
                local_files[table].append(local_file)
        print(f"{table}: downloaded {len(local_files[table])} file(s)")
    return local_files


def load_to_snowflake(**kwargs):
    local_files = kwargs["ti"].xcom_pull(task_ids="download_minio") or {}
    conn = snowflake.connector.connect(
        user=SNOWFLAKE_USER,
        password=SNOWFLAKE_PASSWORD,
        account=SNOWFLAKE_ACCOUNT,
        warehouse=SNOWFLAKE_WAREHOUSE,
        database=SNOWFLAKE_DB,
        schema=SNOWFLAKE_SCHEMA,
    )
    cur = conn.cursor()
    try:
        for table, files in local_files.items():
            if not files:
                continue
            tbl = table.upper()
            cur.execute(f"CREATE TABLE IF NOT EXISTS {tbl} (V VARIANT)")
            for f in files:
                cur.execute(f"PUT file://{f} @%{tbl} AUTO_COMPRESS=FALSE OVERWRITE=TRUE")
            cur.execute(
                f"""
                COPY INTO {tbl}
                FROM @%{tbl}
                FILE_FORMAT=(TYPE=PARQUET)
                ON_ERROR='CONTINUE'
                """
            )
            print(f"Loaded {len(files)} file(s) into {SNOWFLAKE_DB}.{SNOWFLAKE_SCHEMA}.{tbl}")
    finally:
        cur.close()
        conn.close()


default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="mifos_minio_to_snowflake",
    default_args=default_args,
    description="Load Mifos MySQL CDC Parquet files from MinIO into Snowflake MIFOS.RAW",
    schedule_interval="*/5 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["mifos", "mysql", "cdc"],
) as dag:
    t1 = PythonOperator(task_id="download_minio", python_callable=download_from_minio)
    t2 = PythonOperator(task_id="load_snowflake", python_callable=load_to_snowflake)
    t1 >> t2
