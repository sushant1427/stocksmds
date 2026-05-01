import json
import boto3
import time
from kafka import KafkaConsumer

# -----------------------------
# MinIO (S3) Configuration
# -----------------------------
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9002",
    aws_access_key_id="admin",
    aws_secret_access_key="password123"
)

bucket_name = "bronze-transactions"

# Ensure bucket exists (idempotent)
try:
    s3.head_bucket(Bucket=bucket_name)
    print(f"Bucket '{bucket_name}' already exists.")
except Exception:
    s3.create_bucket(Bucket=bucket_name)
    print(f"Created bucket '{bucket_name}'.")

# -----------------------------
# Kafka Consumer Configuration
# -----------------------------
consumer = KafkaConsumer(
    "stock-quotes",
    bootstrap_servers=["localhost:29092"],  # ✅ FIXED (IMPORTANT)
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="bronze-consumer-new",
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
)

print("✅ Consumer started: streaming and saving to MinIO...\n")

# -----------------------------
# Main Processing Loop
# -----------------------------
for message in consumer:
    print("RECEIVED RAW:", message.value)
    try:
        record = message.value

        symbol = record.get("symbol", "unknown")
        ts = record.get("fetched_at", int(time.time()))

        key = f"{symbol}/{ts}.json"

        s3.put_object(
            Bucket=bucket_name,
            Key=key,
            Body=json.dumps(record),
            ContentType="application/json"
        )

        print(f"✅ Saved: {symbol} → s3://{bucket_name}/{key}")

    except Exception as e:
        print(f"❌ Error processing message: {e}")