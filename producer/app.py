"""PLACEHOLDER producer.

This file shows the contract. The producer colleague replaces it.
The real producer must read CDR_FILE and send each record to KAFKA_TOPIC_CDR.
This placeholder only reads the file and counts the records.
"""
import gzip
import json
import os
import sys

REQUIRED_VARS = ["KAFKA_BOOTSTRAP", "KAFKA_TOPIC_CDR", "CDR_FILE", "CELL_FILE", "DATASET"]


def main() -> int:
    missing = [name for name in REQUIRED_VARS if not os.environ.get(name)]
    if missing:
        print(f"ERROR: missing environment variables: {missing}", file=sys.stderr)
        return 1

    for name in REQUIRED_VARS:
        print(f"{name}={os.environ[name]}")

    cdr_file = os.environ["CDR_FILE"]
    if not os.path.exists(cdr_file):
        print(f"ERROR: file not found: {cdr_file}", file=sys.stderr)
        return 1

    count = 0
    with gzip.open(cdr_file, "rt", encoding="utf-8") as handle:
        for line in handle:
            json.loads(line)
            count += 1

    print(f"PLACEHOLDER: read {count} records from {cdr_file}.")
    print("PLACEHOLDER: no records were sent to Kafka.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
