import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "orders")
EVENT_COUNT = int(os.getenv("EVENT_COUNT", "20"))
SLEEP_SECONDS = float(os.getenv("SLEEP_SECONDS", "0.5"))


def generate_order(seq: int) -> dict:
    risky = random.random() < 0.30
    if risky:
        amount = round(random.uniform(22000, 49500), 2)
        items_count = random.randint(6, 15)
        account_age_days = random.randint(1, 90)
        is_international = 1
        hour_of_day = random.choice([0, 1, 2, 3, 4, 23])
        country = random.choice(["US", "SG", "GB", "AE"])
    else:
        amount = round(random.uniform(200, 12000), 2)
        items_count = random.randint(1, 5)
        account_age_days = random.randint(120, 1000)
        is_international = 0
        hour_of_day = random.randint(9, 21)
        country = "IN"

    return {
        "order_id": f"ORD-{seq:04d}-{uuid.uuid4().hex[:6].upper()}",
        "event_ts": datetime.now(timezone.utc).isoformat(),
        "country": country,
        "amount": amount,
        "items_count": items_count,
        "account_age_days": account_age_days,
        "is_international": is_international,
        "hour_of_day": hour_of_day,
    }


def delivery_report(err, msg) -> None:
    if err is not None:
        print(f"Delivery failed: {err}", flush=True)
    else:
        print(
            f"Sent to {msg.topic()} [partition={msg.partition()} offset={msg.offset()}] "
            f"key={msg.key().decode('utf-8')}",
            flush=True,
        )


def main() -> None:
    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    print(
        f"Producing to {BOOTSTRAP_SERVERS} topic='{TOPIC}' "
        f"(count={'infinite' if EVENT_COUNT == 0 else EVENT_COUNT})",
        flush=True,
    )

    seq = 1
    try:
        while EVENT_COUNT == 0 or seq <= EVENT_COUNT:
            order = generate_order(seq)
            producer.produce(
                TOPIC,
                key=order["order_id"].encode("utf-8"),
                value=json.dumps(order).encode("utf-8"),
                callback=delivery_report,
            )
            producer.poll(0)
            seq += 1
            time.sleep(SLEEP_SECONDS)
    except KeyboardInterrupt:
        print("Producer interrupted by user.", flush=True)
    finally:
        remaining = producer.flush(10)
        print(f"Done. Messages still queued: {remaining}", flush=True)


if __name__ == "__main__":
    main()