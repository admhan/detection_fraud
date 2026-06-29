"""
Kafka producer — simulates payment transaction events.

Rate:    50 transactions/second
Users:   pool of 50 (u1000–u1050)
Topic:   transactions
Schema:  user_id, transaction_id, amount, currency, timestamp, location, method
"""

import json
import time
import random
from datetime import datetime, timezone

from faker import Faker
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

KAFKA_BROKER = "localhost:9092"
TOPIC = "transactions"
TARGET_RATE = 50          # messages per second
PRINT_EVERY = 100         # log progress every N messages

USERS = [f"u{i}" for i in range(1000, 1051)]   # 51 users u1000..u1050
CURRENCIES = ["EUR", "USD", "GBP", "CHF"]
METHODS = ["credit_card", "debit_card", "paypal", "apple_pay", "bank_transfer"]

fake = Faker()


def make_transaction(seq: int) -> dict:
    return {
        "user_id": random.choice(USERS),
        "transaction_id": f"t-{seq:07d}",
        "amount": round(random.uniform(1.0, 5000.0), 2),
        "currency": random.choice(CURRENCIES),
        "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "location": fake.city(),
        "method": random.choice(METHODS),
    }


def create_producer(retries: int = 10, delay: float = 3.0) -> KafkaProducer:
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=3,
                linger_ms=10,       # small batch window for throughput
                batch_size=16384,
            )
            print(f"[producer] Connected to Kafka at {KAFKA_BROKER}")
            return producer
        except NoBrokersAvailable:
            print(f"[producer] Broker not available (attempt {attempt}/{retries}), retrying in {delay}s...")
            time.sleep(delay)
    raise RuntimeError(f"Could not connect to Kafka after {retries} attempts.")


def run(duration_seconds=None):
    """
    Send transactions indefinitely (or for `duration_seconds` if set).
    """
    producer = create_producer()

    seq = 1
    sent = 0
    interval = 1.0 / TARGET_RATE      # seconds between sends = 0.02 s
    start = time.monotonic()
    deadline = (start + duration_seconds) if duration_seconds else None

    print(f"[producer] Sending to topic '{TOPIC}' at {TARGET_RATE} msg/s...")

    try:
        while True:
            if deadline and time.monotonic() >= deadline:
                break

            tx = make_transaction(seq)
            producer.send(TOPIC, value=tx)

            sent += 1
            seq += 1

            if sent % PRINT_EVERY == 0:
                elapsed = time.monotonic() - start
                rate = sent / elapsed
                print(f"[producer] {sent:,} messages sent | elapsed {elapsed:.1f}s | rate {rate:.1f} msg/s")

            # pace to TARGET_RATE
            expected_time = start + seq / TARGET_RATE
            sleep_for = expected_time - time.monotonic()
            if sleep_for > 0:
                time.sleep(sleep_for)

    except KeyboardInterrupt:
        print("\n[producer] Interrupted by user.")
    finally:
        producer.flush()
        producer.close()
        elapsed = time.monotonic() - start
        print(f"[producer] Done. {sent:,} messages in {elapsed:.1f}s ({sent/elapsed:.1f} msg/s avg)")


if __name__ == "__main__":
    import sys
    duration = float(sys.argv[1]) if len(sys.argv) > 1 else None
    run(duration_seconds=duration)
