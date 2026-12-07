import csv
import json
import os
import time
from kafka import KafkaProducer

TOPIC_NAME = "transactions"
BOOTSTRAP_SERVERS = ["localhost:9092"]
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CSV_FILE = os.path.join(BASE_DIR, "data", "transactions.csv")


def run_producer(delay=0.5):
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"Streaming JSON transactions from {CSV_FILE} to topic '{TOPIC_NAME}'...")

    with open(CSV_FILE, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row_num, row in enumerate(reader, start=1):
            event = {
                "transaction_id": int(row["transaction_id"]),
                "user_id": int(row["user_id"]),
                "amount": float(row["amount"]),
                "timestamp": row["timestamp"],
            }
            producer.send(TOPIC_NAME, value=event)
            print(f"[Producer] Event {row_num} sent -> {event}")
            time.sleep(delay)

    producer.flush()
    producer.close()
    print("Finished streaming transactions.")


if __name__ == "__main__":
    run_producer()
