import boto3
from kafka import KafkaConsumer
import json
import pandas as pd
from datetime import datetime
import os
import time
from dotenv import load_dotenv

# -----------------------------
# Load secrets from .env
# -----------------------------
load_dotenv()

# Kafka consumer settings
consumer = KafkaConsumer(
    'banking_server.public.customers',
    'banking_server.public.accounts',
    'banking_server.public.transactions',
    bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP"),
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id=os.getenv("KAFKA_GROUP"),
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

# MinIO client
s3 = boto3.client(
    's3',
    endpoint_url=os.getenv("MINIO_ENDPOINT"),
    aws_access_key_id=os.getenv("MINIO_ACCESS_KEY"),
    aws_secret_access_key=os.getenv("MINIO_SECRET_KEY")
)

bucket = os.getenv("MINIO_BUCKET")

# Create bucket if not exists
if bucket not in [b['Name'] for b in s3.list_buckets()['Buckets']]:
    s3.create_bucket(Bucket=bucket)

# Consume and write function
def write_to_minio(table_name, records):
    if not records:
        return
    df = pd.DataFrame(records)
    date_str = datetime.now().strftime('%Y-%m-%d')
    file_path = f'{table_name}_{date_str}.parquet'
    df.to_parquet(file_path, engine='fastparquet', index=False)
    s3_key = f'{table_name}/date={date_str}/{table_name}_{datetime.now().strftime("%H%M%S%f")}.parquet'
    s3.upload_file(file_path, bucket, s3_key)
    os.remove(file_path)
    print(f'✅ Uploaded {len(records)} records to s3://{bucket}/{s3_key}')

# Batch consume
batch_size = int(os.getenv("KAFKA_BATCH_SIZE", "50"))
flush_interval_seconds = int(os.getenv("KAFKA_FLUSH_INTERVAL_SECONDS", "10"))
buffer = {
    'banking_server.public.customers': [],
    'banking_server.public.accounts': [],
    'banking_server.public.transactions': []
}
first_buffered_at = {topic: None for topic in buffer}

print("✅ Connected to Kafka. Listening for messages...")

while True:
    messages = consumer.poll(timeout_ms=1000, max_records=batch_size)

    for topic_partition, topic_messages in messages.items():
        topic = topic_partition.topic

        for message in topic_messages:
            event = message.value
            payload = event.get("payload", {})
            record = payload.get("after")  # Only take the actual row

            if record:
                if first_buffered_at[topic] is None:
                    first_buffered_at[topic] = time.monotonic()
                buffer[topic].append(record)
                print(f"[{topic}] -> {record}")  # Debugging

            if len(buffer[topic]) >= batch_size:
                write_to_minio(topic.split('.')[-1], buffer[topic])
                buffer[topic] = []
                first_buffered_at[topic] = None

    now = time.monotonic()
    for topic, records in buffer.items():
        should_flush = (
            records
            and first_buffered_at[topic] is not None
            and now - first_buffered_at[topic] >= flush_interval_seconds
        )
        if should_flush:
            write_to_minio(topic.split('.')[-1], records)
            buffer[topic] = []
            first_buffered_at[topic] = None