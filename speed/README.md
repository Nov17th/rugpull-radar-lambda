# TV4 Speed-Layer Foundation (G1)

The December 15 framework reads `pump.create`, `pump.trade`, `pump.complete` and
normalizes them with Spark SQL. It has checkpointed Kafka and file-envelope
sources, a JSON development sink, and partition-local Elasticsearch bulk writes.
It emits **development observations, not checkpoint scores or model predictions**.
Do not use its event index as a production raw-log archive.

## Setup

Use the repository's Python 3.12 / PySpark 4.3.0 environment and Java 17+:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
export SPARK_LOCAL_IP=127.0.0.1  # local laptop smoke runs only
```

Activating the environment also keeps Python workers on the driver's Python
version. For a distributed run, configure the worker environment and ship
`common/` and `speed/` with the team's Spark packaging; paths and partition counts
are parameters, not fixed machine names.

## Local File Smoke Run

The fixture is deliberately synthetic and uses an August 22 validation date.
It does not read historical labels or the locked test period.

```bash
python -m checks.speed_fixture --out-dir data/tv4-smoke/fixture
python -m speed.stream --master 'local[2]' --source files --sink json \
  --input data/tv4-smoke/fixture/input --output data/tv4-smoke/json \
  --checkpoint checkpoints/tv4-file --available-now \
  --progress-json data/tv4-smoke/file-progress.json
```

Re-run only the second command with the same checkpoint/output to check that
already processed input is not appended again. Use fresh paths for a different
source, sink, or schema; do not delete another job's checkpoint.

## Kafka To Elasticsearch Smoke Run

Start the existing Kafka stack. Use TV2's Elasticsearch endpoint, or an isolated
local development container (not a change to the team's shared Compose):

```bash
docker compose -f compose/docker-compose.yml up -d kafka kafka-init
docker run --name tv4-es-smoke -p 127.0.0.1:19200:9200 \
  -e discovery.type=single-node -e xpack.security.enabled=false \
  -e 'ES_JAVA_OPTS=-Xms512m -Xmx512m' --memory=1g -d \
  docker.elastic.co/elasticsearch/elasticsearch:8.19.0
```

If that container already exists, start it with `docker start tv4-es-smoke`
instead of creating or deleting containers. Once services are healthy:

Use an isolated local broker for this smoke run. `starting-offsets earliest`
reads the existing contents of all three topics, not just this fixture; do not
point these development commands at a shared/live broker.

```bash
python -m checks.speed_fixture --out-dir data/tv4-smoke/kafka-fixture --publish
python -m speed.stream --master 'local[2]' --source kafka --sink elasticsearch \
  --starting-offsets earliest --checkpoint checkpoints/tv4-kafka \
  --es-url http://localhost:19200 --index-prefix speed-tv4-smoke \
  --available-now --progress-json data/tv4-smoke/kafka-progress.json
```

The Kafka connector is resolved with the running PySpark version and Scala 2.13.
Containers use `--bootstrap kafka:9092`; host programs use the shared default
`localhost:9094`. Set `--es-url` to the endpoint reachable by Spark workers.

Replaying the same Kafka positions into the same index uses the same IDs, so
partial bulk-write retries overwrite rather than duplicate documents. Do not
republish fixtures merely to test consumer retry: new Kafka offsets represent
new observations. This is an at-least-once external sink with idempotent IDs,
not a claim of distributed exactly-once transactions.

## Contract And Safety

- Canonical fields include mint, event kind, slot/signature, wallet, event time,
  time source, source topic/partition/offset, and a payload hash. Raw JSON is not
  copied into Elasticsearch.
- The current collector supplies `ts` for trades, but only `seen_at` for creates
  and completions. Those fallbacks are explicitly marked; Kafka append time is
  a final marked fallback. True event-time checkpoint parity remains G2 work
  requiring an agreed producer clock.
- Missing mint/time, unsupported topics and invalid JSON are retained with a
  `validation_error`. The ES sink routes them to `<prefix>-invalid-<UTC date>`.
- Valid events use `<prefix>-<UTC date>` and ID `topic:partition:offset`.
  Multiple logs in one transaction therefore do not collapse by signature.
- Worker failures and bulk failures propagate to Spark. Checkpoints and stable
  IDs provide safe retries; no driver collection of the event stream is used.
- UTC serialization happens in Spark before the Python I/O boundary.
- `--progress-json` records recent Spark progress and wall runtime. These smoke
  summaries are not the later latency/throughput benchmark.

## Tests And Later Milestones

```bash
python -m pytest -q
```

Tests cover the current producer contract, explicit time-source fallbacks,
invalid messages, distinct Kafka identities, checkpoint restart, ES actions,
and serialization of Spark's native progress report.

G2 adds per-token state/timers and initial scoring. G2/G3 adds hourly buyer
reputation, shared features and MLlib model application, then batch parity.
The replay-speed benchmark, p50/p95 latency and consumer lag are later work.
