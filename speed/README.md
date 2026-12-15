# Streaming pilot

Replay of August data (train period only) through Kafka into HDFS and a minimal speed layer.

| Step | Code | Output |
|---|---|---|
| Replay producer | `ingest/replay.py` (host, `aiokafka`, `pyarrow`) | `pump.create`, `pump.trade`, `pump.complete`, keyed by mint, in event-time order, `--speed` x |
| Kafka -> HDFS raw | `speed/stream_pilot.py`, query 1 | `/rugpull/raw/stream/topic=<t>/hour=<yyyy-MM-dd-HH>/` parquet, checkpoints in `/rugpull/checkpoints/` |
| Speed layer | `speed/stream_pilot.py`, query 2 | Elasticsearch index `scores` (id `mint:t`) and `/rugpull/speed/scores` |
| Check | `speed/compare_batch.py` | speed rows vs the same features computed from `clean/trades` |

Features at t = 30 s and 60 s (`batch/core.py` checkpoint_features, shared with the batch layer) from trades
with `offset_s <= t`: `n_trades`, `n_wallets`, `buy_sol`, `sell_sol`, `real_sol_now` (last trade by slot,
tx_index, src_file, src_row), `real_sol_max`, and `open_t` = not graduated by created_ts + t (pump.complete) and
the curve above 1% of its peak. Open rows get `score` from the batch GBT of their checkpoint (`batch/model.py`,
`models/gbt_<t>` on HDFS); the serving index `tokens` gets `speed.s<t>` and `latest_score` (`serving/es.py`). A row is emitted when the event-time
watermark (delay 90 s) passes `created_ts + t`; the replay ends with a `__watermark__` event so the last
tokens are emitted too.

```bash
docker compose -f compose/docker-compose.pilot.yml --profile stream up -d kafka kafka-init
STREAM_RUN=_r1 docker compose -f compose/docker-compose.pilot.yml run --rm -e STREAM_RUN spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 --conf spark.sql.shuffle.partitions=4 \
  speed/stream_pilot.py --minutes 10 &
python ingest/replay.py --start 2026-08-20T12:00 --end 2026-08-20T14:00 --speed 60   # venv with aiokafka, pyarrow
docker compose -f compose/docker-compose.pilot.yml run --rm spark-submit speed/compare_batch.py \
  --start 2026-08-20T12:00 --end 2026-08-20T14:00
```

`--packages` downloads the Kafka connector and its dependencies from Maven Central on first use (63 MB, cached
in the `ivy-cache` volume). The replay refuses any range that touches 11 Sep - 7 Oct.

First runs on the Acer laptop (15 Dec 2026), replay x60:

| Run | Event time | Messages | Speed vs batch | Kafka -> ES latency p50 / p95 | Peak RAM |
|---|---|---|---|---|---|
| 1: 64 shuffle partitions, 4 cores | 20 Aug 12:00-14:00 | 269,660 | 30 s: 2,922/2,922 equal; 60 s: 2,927/2,927 | 30.1 s / 43.6 s (micro-batch ~15 s) | 5.5 GiB batch alone |
| 2: 4 partitions, 2 cores, batch `curated.py` running at the same time | 20 Aug 16:00-17:00 | 196,048 | 30 s: 1,909/1,909 equal; 60 s: 1,911/1,911 | 13.0 s / 20.0 s (micro-batch ~5 s) | 6.6 GiB all services |

Latency is measured from the send time of the last trade in a row to the write into Elasticsearch, so it
includes the watermark wait (90 s of event time = 1.5 s of wall time at x60).

Raw zone: `/rugpull/raw/stream` holds 465,710 rows after both runs = 465,708 replayed messages + 2 end markers,
no duplicate (topic, partition, offset). The raw query keeps one checkpoint across runs: in run 2 it first had
a new checkpoint and wrote nothing (the file sink skipped batch ids its log had already committed); with the
fixed checkpoint it resumed from its Kafka offsets and wrote the run 2 messages.

Step 1b run (16 Dec 2026), after the shared code, graduation join and scoring: replay of 20 Aug 12:00-14:00 at x60,
269,660 messages. Speed vs batch (features, open_t, score): 30 s 2,922/2,922 equal (542 closed, 2,380 scored),
60 s 2,927/2,927 (849 closed, 2,078 scored), largest score difference 0. Kafka -> ES latency p50 10.3 s, p95 13.2 s
(micro-batch ~4.4 s). Peak RAM of all containers during the stream run 5.4 GiB.
