import logging
import json
from collections import Counter
from confluent_kafka import Consumer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

consumer = Consumer({
    "bootstrap.servers": "127.0.0.1:9094",
    "group.id": "test-read-committed",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "isolation.level": "read_committed"
})

consumer.subscribe(["cdr-events-dev"])

event_ids = set()
total = 0
duplicates = 0

logging.info("Consumer started: read_committed")

try:
    while True:
        msg = consumer.poll(1)

        if msg is None:
            continue

        if msg.error():
            logging.error("Consumer error: %s", msg.error())
            continue

        record = json.loads(msg.value().decode("utf-8"))
        event_id = record["event_id"]

        total += 1

        if event_id in event_ids:
            duplicates += 1
            logging.warning("Duplicate event_id detected: %s", event_id)
        else:
            event_ids.add(event_id)

except KeyboardInterrupt:
    logging.info("Consumer stopped")

finally:
    logging.info("Total records received: %d", total)
    logging.info("Unique event_ids: %d", len(event_ids))
    logging.info("Duplicate records: %d", duplicates)
    consumer.close()