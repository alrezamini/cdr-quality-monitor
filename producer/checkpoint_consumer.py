import json
import time

from confluent_kafka import Consumer, TopicPartition, KafkaError, KafkaException
from load_env import CHECKPOINT_TOPIC, BOOTSTRAP_SERVERS


class KafkaCheckpointConsumer:

    def __init__(self):
        self.consumer = Consumer({
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": "checkpoint-reader",
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
            "enable.partition.eof": True,
        })

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.consumer.close()

    def load_checkpoint(self):

        partition = TopicPartition(CHECKPOINT_TOPIC, 0)

        watermarks = self.consumer.get_watermark_offsets(
            partition,
            timeout=10
        )

        if watermarks is None:
            raise TimeoutError("Could not retrieve checkpoint offsets")

        low, high = watermarks

        if low == high:
            return 0

        partition.offset = low
        self.consumer.assign([partition])

        latest_checkpoint = 0

        start_time = time.monotonic()
        timeout = 30

        while True:

            if time.monotonic() - start_time >= timeout:
                raise TimeoutError("Reading checkpoint timed out")

            msg = self.consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():

                if msg.error().code() == KafkaError._PARTITION_EOF:
                    break

                raise KafkaException(msg.error())

            latest_checkpoint = json.loads(msg.value())["offset"]

        return latest_checkpoint