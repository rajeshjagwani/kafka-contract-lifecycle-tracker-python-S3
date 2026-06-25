# ⚖️ Kafka Contract Lifecycle Tracker — Python (S3 data-lake sink)

S3 data-lake version of [`kafka-contract-lifecycle-tracker-python`](../kafka-contract-lifecycle-tracker-python). Everything from v1 still works (REST API + event-sourcing projection), **plus** a new **Kafka → S3 sink**: contract events are micro-batched and written to an object store as **date-partitioned Parquet** — the classic streaming-to-datalake pattern (`Kafka → object store → Spark`).

Because the contract-event log is **immutable and append-only**, the files in S3 become the durable, replayable system of record for every contract's full history.

Runs **fully locally and for free** against **MinIO** (S3-compatible), then points at **real AWS S3** by changing a few settings.

Built with **Python 3.11+ · confluent-kafka · FastAPI · boto3 · pyarrow · Docker Compose**.

---

## 🧩 Architecture

```
   POST /api/contracts/{id}/events
            │
            ▼
   ┌─────────────────────┐  key = contract_id   ┌───────────────────────┐
   │ ContractEventProducer ─────────────────▶   │   Kafka topic         │
   └─────────────────────┘  value = JSON         │   "contract-events"   │
                                                 └─────┬─────────────┬───┘
                       group A (live)                  │             │  group B (sink)
                       ┌────────────────────────┐      │             │  ┌──────────────────────┐
                       │ ContractEventConsumer   │ ◀────┘             └─▶│ S3SinkConsumer        │
                       │  projection: status +   │                      │  micro-batch + flush  │
                       │  full audit trail       │                      └───────────┬───────────┘
                       └────────────────────────┘                                  │ Parquet
                                                                                    ▼
                                                       s3://contracts-lake/contract-events/
                                                            dt=YYYY-MM-DD/part-*.parquet
                                                       (MinIO locally, or AWS S3)
```

Two **separate consumer groups** read the same topic independently: group A maintains the in-memory event-sourcing projection; group B batches the raw events to the lake. The sink commits Kafka offsets **only after** a successful S3 write (at-least-once).

---

## ⚙️ Concepts demonstrated (added in the S3 version)

- **Streaming → data lake**: Kafka consumer that sinks an immutable event log to object storage
- **Date-partitioned Parquet** in Hive-style layout (`dt=YYYY-MM-DD/`) — Spark/Hadoop-native
- **Micro-batching** (flush by size *or* time)
- **At-least-once** delivery to the lake (manual offset commit after write)
- **MinIO ↔ AWS S3 parity** via the same `boto3` API + an endpoint URL switch
- Two independent **consumer groups** on one topic
- (from v1) event sourcing, keyed producer, JSON (de)serialization, KRaft broker

---

## 🚀 Run it

### 1. Start Kafka + MinIO
```bash
docker compose up -d
```
MinIO console: http://localhost:9001 (login `minioadmin` / `minioadmin`).

### 2. Install deps & start the app
```bash
python -m venv .venv
# Windows:  .venv\Scripts\activate   |   macOS/Linux:  source .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --reload
```
On startup the sink creates the `contracts-lake` bucket automatically.

### 3. Emit contract events
```bash
BASE=http://localhost:8000/api/contracts/CTR-2025-0007/events
curl -X POST $BASE -H "Content-Type: application/json" -d '{"status":"DRAFTED","actor":"legal.team"}'
curl -X POST $BASE -H "Content-Type: application/json" -d '{"status":"REVIEWED","actor":"counsel"}'
curl -X POST $BASE -H "Content-Type: application/json" -d '{"status":"SIGNED","actor":"counterparty"}'
```
After the batch fills (50) or the 10s timer fires:
```
Wrote 3 records -> s3://contracts-lake/contract-events/dt=2026-06-25/part-....parquet
```

### 4. Inspect the lake
```bash
aws --endpoint-url http://localhost:9000 s3 ls s3://contracts-lake/contract-events/ --recursive
```
(or browse it in the MinIO console)

### 5. Read it with PySpark
```python
spark = (SparkSession.builder
    .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .getOrCreate())

df = spark.read.parquet("s3a://contracts-lake/contract-events/")
df.groupBy("status").count().show()
```

### 6. Stop
```bash
docker compose down            # add -v to also wipe the MinIO volume
```

---

## ☁️ Switch to real AWS S3

No code changes — just settings (env vars):
```bash
export S3_ENDPOINT_URL=""                 # empty -> real AWS endpoints
export S3_ACCESS_KEY=<your-key>           # or use an IAM role and remove these
export S3_SECRET_KEY=<your-secret>
export S3_REGION=us-east-1
export S3_BUCKET=<your-real-bucket>
```
Other knobs: `SINK_FORMAT=json` (skip pyarrow), `SINK_BATCH_SIZE`, `SINK_FLUSH_SECONDS`.

---

## 🧪 Test
```bash
pytest
```
Dependency-free unit tests of the lake layout + the event model (no broker, no boto3, no pyarrow needed). End-to-end S3 writes are verified by running the app against MinIO.

---

## 📁 Project layout (changes vs v1 in **bold**)
```
kafka-contract-lifecycle-tracker-python-S3/
├── docker-compose.yml          # Kafka (KRaft) + **MinIO**
├── requirements.txt            # + **boto3, pyarrow**
└── app/
    ├── main.py                 # wires in the **S3 sink**
    ├── config.py               # + **S3 / sink settings**
    ├── models.py               # ContractStatus + ContractEvent (unchanged)
    ├── topics.py               # creates the topic (unchanged)
    ├── producer.py             # keyed producer (unchanged)
    ├── consumer.py             # event-sourcing projection (unchanged)
    ├── **paths.py**            # pure lake-key layout helpers
    ├── **storage.py**          # boto3 S3/MinIO client + Parquet/JSON writer
    └── **s3_sink.py**          # micro-batching Kafka -> S3 consumer
└── tests/
    ├── test_models.py
    └── **test_paths.py**
```
