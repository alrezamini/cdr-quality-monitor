import time
import json
import os
import logging
from confluent_kafka import Producer
from load_env import *

# --------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

class KafkaFileProducer:

    def __init__(self):
        logging.info("Initializing Kafka Producer")
        
        self.producer = Producer({
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "transactional.id": TRANSACTIONAL_ID,
            "enable.idempotence": True,
        })
        self.producer.init_transactions()

    def __enter__(self):
        self.file = open(INPUT_FILE, "rb")
        offset = self.load_checkpoint()
        self.file.seek(offset)
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.file.close()
        self.producer.flush()

    def load_checkpoint(self):
        try:
            with open(CHECKPOINT_FILE, "r") as file:
                offset = json.load(file)["offset"]
                logging.info(f"resuming from offset: {offset}")
                return offset
        except FileNotFoundError:
            return 0
        
    def save_checkpoint(self, offset):
        temp_file = CHECKPOINT_FILE + ".tmp"

        with open(temp_file, "w") as file:
            json.dump({"offset": offset}, file)
            file.flush()
            os.fsync(file.fileno())

        os.replace(temp_file, CHECKPOINT_FILE)

    def rate_limit(self, start_time, interval):
        elapsed = time.monotonic() - start_time
        wait_time = max(0, interval - elapsed)
        time.sleep(wait_time)

    def test_hook(self, point):
        if TEST_HOOK == point:
            logging.info(f"current file offset: {self.file.tell()}")
            logging.info(f"test hook activated: {point}")
            time.sleep(60)

    def produce(self):
        interval = BATCH_SIZE / RATE
        counter = 0

        while True:

            start_time = time.monotonic()

            self.producer.begin_transaction()

            try:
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
                    self.producer.abort_transaction()
                    break

                self.test_hook("before_commit")
                self.producer.commit_transaction()
                self.test_hook("after_commit")
                
                self.save_checkpoint(self.file.tell())
                self.test_hook("after_checkpoint")

            except Exception:
                self.producer.abort_transaction()
                raise

            counter = 0
            self.rate_limit(start_time, interval)


if __name__ == "__main__":
    with KafkaFileProducer() as kf:
        kf.produce()