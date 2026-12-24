"""A bounded Kafka producer and reader for one lesson. One partition per run."""
import json
import uuid
from kafka import KafkaProducer, KafkaConsumer, TopicPartition


def through_kafka(rows, source):
    broker = "127.0.0.1:9092"
    topic = "quanflow." + source
    batch = uuid.uuid4().hex.encode()
    producer = KafkaProducer(bootstrap_servers=broker, acks="all",
                             max_block_ms=20000, retries=2)
    try:
        # Send live candles as they arrive. Track exactly the acknowledged offsets.
        pending = [producer.send(topic, json.dumps(row).encode(),
                                 key=batch, partition=0) for row in rows]
        sent = {future.get(timeout=30).offset for future in pending}
    finally:
        producer.close(timeout=10)
    if not sent:
        raise RuntimeError("No events published")
    consumer = KafkaConsumer(bootstrap_servers=broker, enable_auto_commit=False,
                             group_id=None, consumer_timeout_ms=15000,
                             auto_offset_reset="earliest")
    try:
        tp = TopicPartition(topic, 0)
        consumer.assign([tp])
        consumer.seek(tp, min(sent))
        for event in consumer:
            if event.key == batch and event.offset in sent:
                sent.remove(event.offset)
                yield json.loads(event.value)
            if not sent:
                return
        raise RuntimeError(f"{len(sent)} Kafka events missing. Retry this batch.")
    finally:
        consumer.close()
