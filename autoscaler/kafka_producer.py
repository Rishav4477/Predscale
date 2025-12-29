import os
import json
from typing import Any, Dict

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")


class KafkaProducerClient:
    def __init__(self, topic: str):
        try:
            from kafka import KafkaProducer
        except Exception as e:
            raise RuntimeError("kafka-python not installed. Run: pip install kafka-python") from e

        self.topic = topic
        self._producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda x: json.dumps(x).encode("utf-8"),
        )

    def send(self, payload: Dict[str, Any]) -> None:
        self._producer.send(self.topic, payload)
        self._producer.flush()
