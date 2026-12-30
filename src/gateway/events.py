"""Event stream: local in-memory simulation by default.
Kafka producer code path is included for docker-compose deployment
(kafka-python, optional dependency); it is not required locally.
"""
import threading, collections, os

class EventBus:
    def __init__(self):
        self.lock = threading.Lock()
        self.events = collections.deque(maxlen=100000)
        self.kafka = None
        if os.environ.get("KAFKA_BOOTSTRAP"):
            try:  # pragma: no cover
                from kafka import KafkaProducer
                import json
                self.kafka = KafkaProducer(
                    bootstrap_servers=os.environ["KAFKA_BOOTSTRAP"],
                    value_serializer=lambda v: json.dumps(v).encode())
            except Exception:
                self.kafka = None
    def publish(self, topic, event):
        with self.lock:
            self.events.append({"topic": topic, **event})
        if self.kafka:  # pragma: no cover
            self.kafka.send(topic, event)
    def count(self, topic=None):
        with self.lock:
            return sum(1 for e in self.events if topic is None or e["topic"] == topic)
