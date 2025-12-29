import os
import json
from typing import Any, Dict, Optional, Iterator

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")


def _parse_json_value(v: Any) -> Optional[Dict[str, Any]]:
    if v is None:
        return None
    if isinstance(v, (bytes, bytearray)):
        try:
            v = v.decode("utf-8", errors="replace")
        except Exception:
            return None
    if isinstance(v, str):
        v = v.strip()
        if not v:
            return None
        try:
            return json.loads(v)
        except Exception:
            return None
    if isinstance(v, dict):
        return v
    return None


class KafkaConsumerClient:
    """
    Simple wrapper around kafka-python KafkaConsumer.
    """

    def __init__(
        self,
        topic: str,
        group_id: str = "predscale",
        auto_offset_reset: str = "latest",
    ):
        try:
            from kafka import KafkaConsumer  # kafka-python
        except Exception as e:
            raise RuntimeError(
                "kafka-python not installed. Run: pip install kafka-python"
            ) from e

        self.topic = topic
        self._consumer = KafkaConsumer(
            topic,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            group_id=group_id,
            auto_offset_reset=auto_offset_reset,
            enable_auto_commit=True,
            value_deserializer=lambda x: x,  # parse ourselves
            consumer_timeout_ms=1000,
        )

    def __iter__(self) -> Iterator[Dict[str, Any]]:
        while True:
            for msg in self._consumer:
                d = _parse_json_value(msg.value)
                if d is not None:
                    yield d


# Backwards-compatible alias (your worker was importing this)
KafkaTopicConsumer = KafkaConsumerClient
