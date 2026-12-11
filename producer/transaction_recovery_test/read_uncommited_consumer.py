import logging
from confluent_kafka import Consumer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

consumer = Consumer({
    "bootstrap.servers": "127.0.0.1:9094",
    "group.id": "test-read-uncommitted",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "isolation.level": "read_uncommitted"
})

consumer.subscribe(["cdr-events-dev"])

counter = 0

logging.info("Consumer started: read_uncommitted")

try:
    while True:
        msg = consumer.poll(1)

        if msg is None:
            continue

        if msg.error():
            logging.error("Consumer error: %s", msg.error())
            continue

        counter += 1

        logging.info("Received record #%d", counter)

except KeyboardInterrupt:
    logging.info("Consumer stopped")

finally:
    logging.info("Total records received: %d", counter)
    consumer.close()