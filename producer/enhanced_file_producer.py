import time
import json
from confluent_kafka import Producer
from checkpoint_consumer import KafkaCheckpointConsumer
from error_handler.error_handler import KafkaErrorHandler
from load_env import *

# --------------------------------------------------------------------

class KafkaFileProducer:

    def __init__(self):
        self.producer = Producer({
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "transactional.id": TRANSACTIONAL_ID,
            "enable.idempotence": True,
        })

        self.producer.init_transactions()

    def __enter__(self):
        self.file = open(INPUT_FILE, "rb")
        with KafkaCheckpointConsumer() as consumer:
            offset = consumer.load_checkpoint()
        self.file.seek(offset)
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.file.close()

    def rate_limit(self, start_time, interval):
        elapsed = time.monotonic() - start_time
        wait_time = max(0, interval - elapsed)
        time.sleep(wait_time)

    def produce(self):
        interval = BATCH_SIZE / RATE

        while True:

            start_time = time.monotonic()
            counter = 0

            self.producer.begin_transaction()

            while counter < BATCH_SIZE:

                record = self.file.readline()

                if not record:
                    break

                partition_key = str(json.loads(record)["cell_id"])

                self.producer.produce(
                    topic=TOPIC,
                    key=partition_key,
                    value=record,
                )

                self.producer.poll(0)

                counter += 1

            if counter == 0:
                KafkaErrorHandler.abort(self.producer)
                break

            self.producer.produce(
                topic=CHECKPOINT_TOPIC,
                key="checkpoint",
                value=json.dumps({
                    "offset": self.file.tell()
                })
            )

            KafkaErrorHandler.commit(self.producer)

            self.rate_limit(start_time, interval)


if __name__ == "__main__":
    with KafkaFileProducer() as kf:
        kf.produce()