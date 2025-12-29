import json
import os
from kafka import KafkaConsumer


KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
DECISIONS_TOPIC = os.getenv("KAFKA_DECISIONS_TOPIC", "decisions")

GROUP_ID = os.getenv("VIEWER_GROUP_ID", "decision-viewer-latest")


def main():
    consumer = KafkaConsumer(
        DECISIONS_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id=GROUP_ID,
    )

    print(f"Decision viewer started. Watching topic: {DECISIONS_TOPIC} (group={GROUP_ID})")

    for msg in consumer:
        d = msg.value
        print("DECISION:", d)


if __name__ == "__main__":
    main()
