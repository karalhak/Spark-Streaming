import json
from kafka import KafkaConsumer

TOPIC_NAME = "transactions"
BOOTSTRAP_SERVERS = ["localhost:9092"]


def run_debugger():
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        auto_offset_reset="earliest",
        group_id="debug-group",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    print(f"Debugging raw messages on topic '{TOPIC_NAME}' (Ctrl+C to stop)...")
    try:
        for msg in consumer:
            print(f"[Debug Consumer] partition={msg.partition}, offset={msg.offset} | {msg.value}")
    except KeyboardInterrupt:
        print("\nStopping debug consumer...")
    finally:
        consumer.close()


if __name__ == "__main__":
    run_debugger()
