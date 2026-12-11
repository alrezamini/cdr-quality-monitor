import os

# --------------------------------------------------------------------

INPUT_FILE = os.getenv("INPUT_FILE")

BOOTSTRAP_SERVERS = os.getenv("BOOTSTRAP_SERVERS")

TOPIC = os.getenv("TOPIC")

RATE = int(os.getenv("RATE"))

BATCH_SIZE = int(os.getenv("BATCH_SIZE"))

CHECKPOINT_FILE = os.getenv("CHECKPOINT_FILE")

TRANSACTIONAL_ID = os.getenv("TRANSACTIONAL_ID")

CHECKPOINT_TOPIC = os.getenv("CHECKPOINT_TOPIC")

COMMIT_MAX_RETRIES = int(os.getenv("COMMIT_MAX_RETRIES"))

TEST_HOOK = os.getenv("TEST_HOOK")