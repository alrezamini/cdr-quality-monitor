import time
from confluent_kafka import KafkaException
from load_env import COMMIT_MAX_RETRIES

class KafkaErrorHandler:

    @staticmethod
    def commit(producer):

        for attempt in range(COMMIT_MAX_RETRIES):

            try:
                producer.commit_transaction(10)
                return

            except KafkaException as e:

                kafka_error = e.args[0]

                if kafka_error.txn_requires_abort():
                    producer.abort_transaction()
                    raise

                elif kafka_error.retriable():
                    time.sleep(attempt)

                else:
                    raise

        raise TimeoutError("Maximum commit retries exceeded")

    @staticmethod
    def abort(producer):
        producer.abort_transaction()