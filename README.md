# Kafka CDR Producer: Transactional Batch Processing & Checkpointing

A Python-based data ingestion project that reads telecom Call Detail
Records (CDRs) from JSONL files and publishes them to Apache Kafka in
batches.

The project focuses on reliable file-based ingestion, controlled message
production rates, Kafka transactions, checkpoint-based recovery, and
crash-recovery testing.

## Key Features

-   **Batch processing:** Reads and produces records in configurable
    batches.
-   **Direct file streaming:** Reads records sequentially from a JSONL
    file instead of loading the entire dataset into memory.
-   **Byte-offset checkpoints:** Uses `tell()` and `seek()` to save and
    restore the input file position.
-   **Two checkpointing strategies:**
    -   Local checkpointing in a JSON file.
    -   Transactional checkpointing in a dedicated Kafka topic.
-   **Kafka transactions:** Commits each batch as a transaction.
-   **Idempotent producer configuration:** Enables Kafka producer
    idempotence.
-   **Rate limiting:** Controls the target production rate through
    environment variables.
-   **Docker Compose deployment:** Starts Kafka, creates the required
    topics, and runs the producer in the intended order.
-   **Crash-recovery tests:** Simulates failures at different stages of
    the transaction and checkpoint lifecycle.

## Architecture

The project uses Docker Compose to manage three main services:

1.  **Kafka Broker** -- Receives and stores the produced CDR messages.
2.  **Create Topic** -- Creates the data topic and checkpoint topic
    after Kafka becomes available.
3.  **Producer** -- Reads records from the input JSONL file and
    publishes them to Kafka.

The producer reads the input dataset directly from a mounted, read-only
directory. The checkpoint directory is mounted separately so that local
checkpoint files can survive container recreation.

### Data flow

``` text
JSONL Input File
       |
       v
Python Producer
       |
       |-- Read records sequentially
       |-- Build batches using BATCH_SIZE
       |-- Apply RATE limit
       |
       v
Kafka Transaction
       |
       |----------------------|
       v                      v
   Data Topic           Checkpoint Topic
                          (Enhanced version)
```

## Producer Implementations

Two producer implementations are included.

### 1. `file_producer.py` --- Local Checkpointing

This implementation stores the input file's byte offset in a local JSON
checkpoint file.

Processing flow:

1.  Read the last saved offset from the checkpoint file.
2.  Use `seek()` to resume reading from that position.
3.  Begin a Kafka transaction.
4.  Read records directly from the JSONL file and produce them to the
    data topic.
5.  Commit the Kafka transaction.
6.  Save the new file offset locally.

**Important recovery characteristic:** Kafka commit and local checkpoint
persistence are two independent operations. If the producer crashes
after the Kafka transaction commits but before the local checkpoint is
saved, the same batch can be produced again after restart.

This implementation therefore has **at-least-once delivery behavior**
and can produce duplicates in that failure window.

### 2. `enhanced_file_producer.py` --- Transactional Checkpointing

This implementation stores checkpoint records in a dedicated Kafka topic
instead of relying on a local checkpoint file.

Processing flow:

1.  Read the latest committed checkpoint from the checkpoint topic.
2.  Resume the input file using `seek()`.
3.  Begin a Kafka transaction.
4.  Produce the CDR records to the data topic.
5.  Produce the new checkpoint to the checkpoint topic in the same
    transaction.
6.  Commit the transaction.

Because the data records and their checkpoint are committed in the same
Kafka transaction, they become visible together to consumers configured
with `isolation.level=read_committed`.

This provides **exactly-once processing semantics within the Kafka
transaction boundary**, provided the transactional producer, checkpoint
recovery, and consumers are configured correctly. It does not
automatically extend exactly-once guarantees to external systems.

## Batch Processing and Rate Limiting

The producer processes the input file sequentially. Records are not
accumulated in a Python list before being sent to Kafka. A counter
tracks the number of records produced in the current batch.

This approach avoids retaining complete batches in memory and keeps
memory usage predictable.

The input file is opened using a context manager, so it is automatically
closed when the processing scope exits.

The target production rate is controlled by `RATE`, while `BATCH_SIZE`
determines the number of records in each batch.

The target interval for a batch is calculated as:

``` text
interval = BATCH_SIZE / RATE
```

For example, with `BATCH_SIZE=100` and `RATE=100`, the target interval
is one second per batch.

`RATE` is a target production rate; it does not guarantee that Kafka
will persist messages at exactly that rate. Actual throughput also
depends on the broker, disk, network, and producer configuration.

## Kafka Topics

The project uses two topics:

  -----------------------------------------------------------------------
  Topic                               Purpose
  ----------------------------------- -----------------------------------
  Data topic (`TOPIC`)                Stores the CDR records.

  Checkpoint topic                    Stores file-position checkpoints
  (`CHECKPOINT_TOPIC`)                for the enhanced producer.
  -----------------------------------------------------------------------

The data topic's partition count and replication factor are
configurable.

The checkpoint topic is created with:

-   One partition, to keep checkpoint ordering straightforward.
-   `cleanup.policy=compact`, so Kafka can retain the latest value for a
    checkpoint key while cleaning up older values.

The `create_topic.sh` script creates the required topics. It uses
`--if-not-exists` to avoid failing when a topic already exists.

## Configuration

The project separates Development and Production settings into example
environment files:

-   `.env.dev.example`
-   `.env.prod.example`

The main configuration variables are:

  -----------------------------------------------------------------------
  Variable                            Description
  ----------------------------------- -----------------------------------
  `INPUT_FILE`                        Path to the input JSONL file.

  `RATE`                              Target number of records to produce
                                      per second.

  `BATCH_SIZE`                        Number of records in each batch.

  `CHECKPOINT_FILE`                   Local checkpoint file path used by
                                      `file_producer.py`.

  `BOOTSTRAP_SERVERS`                 Kafka bootstrap server address.

  `TOPIC`                             Data topic name.

  `CHECKPOINT_TOPIC`                  Checkpoint topic name used by the
                                      enhanced producer.

  `TRANSACTIONAL_ID`                  Stable transactional ID for the
                                      producer.

  `PARTITIONS`                        Number of partitions for the data
                                      topic.

  `REPLICATION_FACTOR`                Replication factor used when
                                      creating topics.

  `COMMIT_MAX_RETRIES`                Maximum number of retry attempts in
                                      the enhanced commit error handler.
  -----------------------------------------------------------------------

`CHECKPOINT_FILE` is used by the local-checkpoint implementation.
`CHECKPOINT_TOPIC` is used by the enhanced Kafka-based checkpoint
implementation.

The example environment files contain sample configuration. Adjust file
paths, topic names, rates, and other values to match your environment.

## Getting Started

### Prerequisites

-   Docker
-   Docker Compose (Compose v2)
-   The project source code and input JSONL dataset

You do not need to install Kafka or the Python dependencies directly on
your host when using the Docker Compose setup.

### 1. Clone the repository

``` bash
git clone https://github.com/alrezamini/cdr-quality-monitor.git
cd cdr-quality-monitor
```

### 2. Prepare the input dataset

Place the JSONL input file in the corresponding dataset directory and
make sure that `INPUT_FILE` in the selected environment file points to
the correct path.

The input data is expected to be JSON Lines: each line contains one
independent JSON record.

The original input datasets were provided as GZIP files and extracted to
JSONL. This makes sequential reading and byte-offset checkpointing with
`tell()` and `seek()` straightforward.

**Important:** Keep the input file unchanged while a producer is running
or when resuming from a saved byte offset. Changing the file contents
can invalidate the saved checkpoint position.

### 3. Configure the environment

For Development, review:

``` bash
.env.dev.example
```

For Production, review:

``` bash
.env.prod.example
```

Update the values if your dataset paths or desired settings differ.

### 4. Start the Development environment

``` bash
ENV_FILE=.env.dev.example docker compose up -d
```

### 5. Start the Production environment

``` bash
ENV_FILE=.env.prod.example docker compose up -d
```

Docker Compose starts the Kafka broker, waits for it to become
available, runs the topic-creation service, and then starts the
producer.

### 6. Check service logs

``` bash
docker compose logs -f kafka
docker compose logs -f create-topic
docker compose logs -f producer
```

### 7. Stop the services

``` bash
docker compose down
```

This stops and removes the Compose containers and network. Check your
volume configuration before removing any persistent data.

## Transaction and Recovery Testing

The project includes crash-recovery test hooks in `file_producer.py`.
They allow the producer to pause at specific points so that the
container can be terminated with `SIGKILL`.

The three hooks are:

  -----------------------------------------------------------------------
  Hook                                Failure point
  ----------------------------------- -----------------------------------
  `before_commit`                     After producing a batch, before
                                      committing the Kafka transaction.

  `after_commit`                      After a successful Kafka commit,
                                      before saving the local checkpoint.

  `after_checkpoint`                  After the Kafka commit and local
                                      checkpoint save.
  -----------------------------------------------------------------------

The recovery test consumers are located in:

``` text
producer/transaction_recovery_test/
```

They use different isolation levels:

-   `read_committed`: Reads only committed transactional messages.
-   `read_uncommitted`: Can also observe messages from open or
    uncommitted transactions.

The consumers inspect record counts and `event_id` values to help
identify duplicate records.

### Test 1: Crash before commit

Start the Development producer with the `before_commit` hook:

``` bash
ENV_FILE=.env.dev.example TEST_HOOK=before_commit docker compose up -d producer
```

After the hook appears in the producer logs, terminate the container:

``` bash
docker compose kill -s SIGKILL producer
```

**Observed result in the documented test:**

-   `read_committed` observed **0 records**.
-   `read_uncommitted` observed **100 records**.

This demonstrates that records from the uncommitted transaction were not
visible to the `read_committed` consumer, while they were observable by
the `read_uncommitted` consumer in this test.

### Test 2: Crash after commit, before local checkpoint

Start the producer with the `after_commit` hook:

``` bash
ENV_FILE=.env.dev.example TEST_HOOK=after_commit docker compose up -d producer
```

After the hook appears in the logs, terminate the container:

``` bash
docker compose kill -s SIGKILL producer
```

**Before restarting the producer:**

-   `read_committed` observed **100 records**.
-   **100 unique `event_id` values** were found.
-   **0 duplicates** were present at that point.

At this stage, the Kafka transaction had committed successfully, but
the local checkpoint had not yet been updated.

**After restarting the producer:**

Because the local checkpoint still contained the previous file offset,
the producer resumed from that old position and sent the same 100-record
batch to Kafka again. As a result, **100 duplicate records were added**.
The recovery consumer detected repeated `event_id` values.

This test demonstrates that a crash between the Kafka transaction commit
and local checkpoint persistence can cause the same batch to be
reprocessed after restart. Kafka producer idempotence does not prevent
this application-level duplication because the producer is replaying
the records from the input file.

### Test 3: Crash after checkpoint save

Start the producer with the `after_checkpoint` hook:

``` bash
ENV_FILE=.env.dev.example TEST_HOOK=after_checkpoint docker compose up -d producer
```

After the hook appears in the logs, terminate the container:

``` bash
docker compose kill -s SIGKILL producer
```

Restart the producer without a test hook:

``` bash
ENV_FILE=.env.dev.example docker compose up -d producer
```

**Observed result in the documented test:**

The producer restored the byte offset:

``` text
18293
```

The log reported that it was resuming from this offset. This confirmed
that the local checkpoint was successfully recovered and that the
producer could continue reading from the saved file position.

The report also records 10,100 visible records after the subsequent run,
including the 100 records duplicated by the earlier `after_commit` test.
That duplicate count belongs to the accumulated test data, not to the
`after_checkpoint` hook itself.

## Important Implementation Details

### Kafka transactions

Each batch is produced inside a Kafka transaction:

1.  `begin_transaction()`
2.  Produce the batch records.
3.  `commit_transaction()`
4.  Abort the transaction when an abort is required.

The producer uses a stable `TRANSACTIONAL_ID` and enables idempotence.
The `produce()` method is asynchronous: successful invocation means the
message was accepted into the producer's local queue, not necessarily
committed by the broker. The transaction commit is the operation that
finalizes the batch.

### Commit error handling

The enhanced producer includes a `KafkaErrorHandler` to handle
transaction commit errors.

It distinguishes between:

-   **Abort-required errors:** Abort the transaction and propagate the
    error.
-   **Retriable errors:** Wait and retry the commit.
-   **Non-retriable errors:** Propagate the error.

`COMMIT_MAX_RETRIES` limits the number of attempts. If all attempts are
exhausted, the handler raises a `TimeoutError` instead of retrying
indefinitely.

### Checkpoint recovery

The input file is opened in binary mode so that saved offsets represent
byte positions. The producer uses:

-   `tell()` to obtain the current byte position.
-   `seek()` to resume from a saved byte position.

The enhanced checkpoint consumer reads the checkpoint topic with
`isolation.level=read_committed`, so it does not use checkpoints from
uncommitted transactions.

## Project Structure

The main project components are:

``` text
.
├── docker-compose.yml
├── create_topic.sh
├── .env.dev.example
├── .env.prod.example
└── producer/
    ├── Dockerfile
    ├── requirements.txt
    ├── load_env.py
    ├── file_producer.py
    ├── enhanced_file_producer.py
    ├── checkpoint_consumer.py
    ├── checkpoints/
    ├── datasets/
    │   ├── dev/
    │   └── prod/
    └── transaction_recovery_test/
        ├── read_commited_consumer.py
        └── read_uncommited_consumer.py
```

## Notes and Limitations

-   The local checkpoint implementation can resend a batch if the
    producer crashes after Kafka commit but before the checkpoint is
    saved.
-   Kafka producer idempotence does not eliminate duplicates caused by
    restarting the application from an outdated file checkpoint.
-   The enhanced implementation coordinates data records and checkpoint
    records in one Kafka transaction. Its exactly-once guarantee is
    limited to the Kafka transaction boundary.
-   Consumers that need to ignore uncommitted transactional records
    should use `isolation.level=read_committed`.
-   The input file must remain stable when byte-offset checkpoints are
    used.
-   `RATE` controls the target production rate; actual broker throughput
    must be measured in the target environment.

## Technologies

-   Python
-   Apache Kafka
-   `confluent-kafka-python`
-   Docker
-   Docker Compose
-   Bash
-   JSONL

## Author

**Alireza Amini Jezeh**

-   GitHub: [@alrezamini](https://github.com/alrezamini)
