# TV4 G1 Speed-Layer Validation

Date: 15 December 2026. Scope: the initial Structured Streaming job from Kafka
to Elasticsearch. This is not checkpoint scoring or a completed speed layer.

## Implemented

- Consume the shared `pump.create`, `pump.trade`, `pump.complete` topics.
- Normalize the current collector payloads using Spark SQL, not row-wise UDFs
  or driver collection of the stream.
- Preserve source topic/partition/offset and distinguish payload event time,
  collector `seen_at`, and Kafka timestamp fallbacks.
- Use checkpointed Kafka ingestion and a file-envelope source for local checks.
- Write partition-local Elasticsearch bulk requests through a reusable
  `common/es_sink.py` function.
- Use stable Kafka-position IDs and UTC day indices. Retain invalid messages
  with a reason and route them to a separate invalid-observation index.
- Export Spark's native JSON progress representation, including UUID fields,
  and release Spark even if report writing fails.

Raw JSON is not copied into Elasticsearch. The development observations are
neither production raw-log storage nor model predictions.

## Verification

| Check | Result |
|---|---|
| Automated tests | 5 passed |
| File-source checkpoint restart | Same 5 fixture messages, no duplicate output |
| Invalid-message and error-index actions | Passed in automated tests |
| Real local Kafka -> Spark -> Elasticsearch | 3 synthetic events indexed |
| Event kinds | create, trade, complete |
| Fresh-checkpoint replay of the same Kafka positions | 3 input events replayed |
| ES document count before / after replay | 3 / 3 |
| Kafka-position IDs and UTC timestamps | Verified unchanged |
| Data used | Synthetic August 22 events only |

The live smoke used these positions, all in the isolated local test broker:

| ID | Event time in Elasticsearch | Time source |
|---|---|---|
| `pump.create:3:0` | `2026-08-22T00:00:00.000Z` | collector `seen_at` |
| `pump.trade:3:0` | `2026-08-22T00:00:01.000Z` | payload `ts` |
| `pump.complete:3:0` | `2026-08-22T00:01:01.000Z` | collector `seen_at` |

The invalid-message path is covered by tests; the live Kafka smoke contains
three valid synthetic messages. This is an at-least-once external sink with
idempotent writes, not a distributed exactly-once transaction claim.

Runtime: Python 3.12.7, PySpark 4.3.0, Kafka 4.1.0, Elasticsearch server 8.19.0
and Python client 8.19.3, aiokafka 0.15.0, Java 21. Local smoke uses `local[2]`.
The Elasticsearch container is isolated on localhost port 19200; the team's
shared Compose configuration and Kafka contract were not changed.

Commands: [speed/README.md](../speed/README.md). Generated logs, progress JSON,
fixture messages and the machine-readable validation summary are under
`data/tv4-smoke/` and are not committed.

## Handoffs And Limits

1. **TV1 producer contract:** creates and completions currently lack payload
   event timestamps, unlike trades. Confirm authoritative creation/completion
   `ts`, or explicitly agree on the marked receive-time fallback before
   checkpoint/batch-parity work. The current job does not conceal that mismatch.
2. **TV2 runtime:** confirm the shared Spark 4.3.0 worker environment and ES
   endpoint. Ship the Python modules to workers for distributed deployment.
3. **TV3 shared layer:** agree on batch labels/features/reputation interfaces.
   The common bulk writer is available for reuse.
4. **TV5 serving:** these are synthetic development observations. The final
   scoring-document mapping remains to be integrated.

Per-token state/timers, 0/30/60/300-second scores, hourly buyer reputation,
MLlib models, real-chain stream verification, batch/stream score parity and
1x/10x/60x latency/lag benchmarks are later milestones. No such results are
claimed by this G1 validation.
