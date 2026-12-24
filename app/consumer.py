import json
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import boto3
import numpy as np
from confluent_kafka import Consumer, KafkaError

from app.model import FEATURE_NAMES, load_or_train_model

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "orders")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "order-risk-scorer-v1")
S3_BUCKET = os.getenv("S3_BUCKET", "order-risk-lake-29d3dc4919489296bf23d877cd")
S3_PREFIX = os.getenv("S3_PREFIX", "scored_orders")
AWS_REGION = os.getenv("AWS_REGION", "ap-south-1")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "10"))
FLUSH_INTERVAL_SECONDS = float(os.getenv("FLUSH_INTERVAL_SECONDS", "15"))
RISK_THRESHOLD = float(os.getenv("RISK_THRESHOLD", "0.7"))
MODEL_PATH = Path(os.getenv("MODEL_PATH", "artifacts/risk_model.joblib"))


def score_event(model, event: dict) -> dict:
    features = np.array(
        [[float(event[name]) for name in FEATURE_NAMES]],
        dtype=float,
    )
    prob = float(model.predict_proba(features)[0, 1])
    return {
        **event,
        "risk_score": round(prob, 4),
        "risk_label": "HIGH" if prob >= RISK_THRESHOLD else "LOW",
        "scored_at": datetime.now(timezone.utc).isoformat(),
    }


def upload_batch(s3_client, records: list[dict]) -> str:
    now = datetime.now(timezone.utc)
    dt = now.strftime("%Y-%m-%d")
    ts = now.strftime("%Y%m%dT%H%M%SZ")
    key = f"{S3_PREFIX}/dt={dt}/batch_{ts}_{uuid.uuid4().hex[:8]}.jsonl"
    body = "\n".join(json.dumps(rec) for rec in records) + "\n"

    s3_client.put_object(
        Bucket=S3_BUCKET,
        Key=key,
        Body=body.encode("utf-8"),
        ContentType="application/x-ndjson",
    )
    return key


def flush_buffer(s3_client, consumer: Consumer, buffer: list[dict]) -> None:
    if not buffer:
        return
    key = upload_batch(s3_client, buffer)
    consumer.commit(asynchronous=False)
    print(
        f"Uploaded {len(buffer)} scored orders -> s3://{S3_BUCKET}/{key} (offsets committed)",
        flush=True,
    )
    buffer.clear()


def main() -> None:
    model = load_or_train_model(MODEL_PATH)
    s3_client = boto3.client("s3", region_name=AWS_REGION)
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([TOPIC])

    print(
        f"Listening on {BOOTSTRAP_SERVERS} topic='{TOPIC}' group='{GROUP_ID}' -> "
        f"s3://{S3_BUCKET}/{S3_PREFIX}/ (batch={BATCH_SIZE}, flush={FLUSH_INTERVAL_SECONDS}s)",
        flush=True,
    )

    buffer: list[dict] = []
    last_flush = time.monotonic()

    try:
        while True:
            msg = consumer.poll(1.0)
            now = time.monotonic()

            if msg is None:
                if buffer and (now - last_flush) >= FLUSH_INTERVAL_SECONDS:
                    flush_buffer(s3_client, consumer, buffer)
                    last_flush = now
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"Kafka error: {msg.error()}", flush=True)
                continue

            try:
                event = json.loads(msg.value().decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                print(f"Skipping unreadable message at offset {msg.offset()}: {exc}", flush=True)
                continue

            missing = [name for name in FEATURE_NAMES if name not in event]
            if missing:
                print(
                    f"Skipping schema-mismatch message offset={msg.offset()} missing={missing}",
                    flush=True,
                )
                continue

            scored = score_event(model, event)
            buffer.append(scored)
            print(
                f"Scored {scored['order_id']} amount={scored['amount']} "
                f"risk_score={scored['risk_score']} label={scored['risk_label']}",
                flush=True,
            )

            if len(buffer) >= BATCH_SIZE or (now - last_flush) >= FLUSH_INTERVAL_SECONDS:
                flush_buffer(s3_client, consumer, buffer)
                last_flush = now
    except KeyboardInterrupt:
        print("Consumer stopping; flushing remaining buffer...", flush=True)
    finally:
        if buffer:
            flush_buffer(s3_client, consumer, buffer)
        consumer.close()


if __name__ == "__main__":
    main()