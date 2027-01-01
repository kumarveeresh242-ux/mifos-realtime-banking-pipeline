import json
import os
import time
from datetime import datetime

import boto3
import pandas as pd
from dotenv import load_dotenv
from kafka import KafkaConsumer

load_dotenv()

mysql_db = os.getenv("MYSQL_DATABASE", "mifos")
topic_prefix = os.getenv("MYSQL_TOPIC_PREFIX", "mifos_server")
tables = [t.strip() for t in os.getenv("MYSQL_TABLES", "").split(",") if t.strip()]
topics = [f"{topic_prefix}.{mysql_db}.{t}" for t in tables]

if not topics:
    raise SystemExit("ERROR: Set MYSQL_TABLES in .env.")

# Kafka consumer
consumer = KafkaConsumer(
    *topics,
    bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "host.docker.internal:29092"),
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id=os.getenv("MIFOS_KAFKA_GROUP", "mifos-consumer-group"),
    consumer_timeout_ms=5000,
    value_deserializer=lambda x: json.loads(x.decode("utf-8")) if x else None,
)

# MinIO client
s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
    aws_access_key_id=os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
    aws_secret_access_key=os.getenv("MINIO_SECRET_KEY", "minioadmin"),
)

bucket = os.getenv("MIFOS_MINIO_BUCKET", "mifos-raw")

if bucket not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
    s3.create_bucket(Bucket=bucket)
    print(f"Created MinIO bucket: {bucket}")

BATCH_SIZE = 5000
FLUSH_INTERVAL_SEC = 10
buffer = {topic: [] for topic in topics}
last_flush = time.time()


def write_to_minio(table_name, records):
    if not records:
        return
    df = pd.DataFrame(records)
    # Convert mixed/object columns cleanly to avoid pyarrow type errors on nullable fields
    for col in df.columns:
        if df[col].dtype == "object":
            df[col] = df[col].where(df[col].notna(), None)
    date_str = datetime.now().strftime("%Y-%m-%d")
    ts = datetime.now().strftime("%H%M%S%f")
    local_path = f"{table_name}_{date_str}_{ts}.parquet"
    df.to_parquet(local_path, engine="pyarrow", index=False)
    s3_key = f"{table_name}/date={date_str}/{table_name}_{ts}.parquet"
    s3.upload_file(local_path, bucket, s3_key)
    os.remove(local_path)
    print(f"✅ Uploaded {len(records)} records to s3://{bucket}/{s3_key}")


def flush_all():
    for topic, recs in buffer.items():
        if recs:
            write_to_minio(topic.split(".")[-1], recs)
            buffer[topic] = []


print(f"✅ Listening on {len(topics)} Mifos CDC topics -> s3://{bucket}/")
for t in topics:
    print(f"   - {t}")

try:
    while True:
        got_message = False
        for message in consumer:
            got_message = True
            event = message.value
            if not isinstance(event, dict):
                continue
            payload = event.get("payload") or {}
            record = payload.get("after")
            if not record:
                continue
            record["_cdc_op"] = payload.get("op")
            record["_cdc_ts_ms"] = payload.get("ts_ms")
            buffer[message.topic].append(record)

            if len(buffer[message.topic]) >= BATCH_SIZE:
                write_to_minio(message.topic.split(".")[-1], buffer[message.topic])
                buffer[message.topic] = []
                last_flush = time.time()

        # Flush small batches periodically even when stream is idle
        if (time.time() - last_flush) >= FLUSH_INTERVAL_SEC:
            flush_all()
            last_flush = time.time()

        if not got_message:
            time.sleep(0.5)
except KeyboardInterrupt:
    print("\nFlushing remaining records before exit...")
    flush_all()
    print("Stopped cleanly.")
