# Streaming pilot

Replay of August data (train period only) through Kafka into HDFS and a minimal speed layer.

| Step | Code | Output |
|---|---|---|
| Replay producer | `ingest/replay_stream.py` (host, `duckdb`, `aiokafka`) from the raw HF files | live-format records on `pump.create`, `pump.trade`, `pump.complete`, `pump.gaps`, keyed by mint, in event-time order, `--speed` x |
| End marker | `speed/flush_watermark.py` | one `__watermark__` token 600 s after the window, so the last tokens are emitted |
| Kafka -> HDFS raw | `speed/stream_pilot.py`, query 1 | `/rugpull/raw/stream/topic=<t>/hour=<yyyy-MM-dd-HH>/` parquet, checkpoints in `/rugpull/checkpoints/` |
| Speed layer | `speed/stream_pilot.py`, query 2 | Elasticsearch index `scores` (id `mint:t`) and `/rugpull/speed/scores` |
| Check | `speed/compare_batch.py` | speed rows vs the same features computed from `clean/trades` |

Records carry no created_ts or offset: `speed/events.py` joins each trade and graduation to its `pump.create`
record by mint (stream-stream join, event time within 60 s of creation, watermark 90 s); tokens created before
the stream started are dropped. Ties on (slot, tx_index) follow arrival order in Kafka (partition, offset): every
record of a mint is keyed to one partition and the replay sends ties in HF source order, so this is the batch
order (slot, tx_index NULL last, src_file, hf_row); on a live stream there is no HF row and arrival order is the
order. `pump.gaps` records are written to the raw zone (event hour = gap end) and do not change speed features.

Features at t = 30 s and 60 s (`batch/core.py` checkpoint_features, shared with the batch layer) from trades
with `offset_s <= t`: `n_trades`, `n_wallets`, `buy_sol`, `sell_sol`, `real_sol_now` (last trade by slot,
tx_index, src_file, src_row), `real_sol_max`, and `open_t` = not graduated by created_ts + t (pump.complete) and
the curve above 1% of its peak. Open rows get `score` from the batch GBT of their checkpoint (`batch/model.py`,
`models/gbt_<t>` on HDFS); the serving index `tokens` gets `speed.s<t>` and `latest_score` (`serving/es.py`). A row is emitted when the event-time
watermark (delay 90 s) passes `created_ts + t`; `speed/flush_watermark.py` ends the replay with a `__watermark__`
token so the last tokens are emitted too.

```bash
docker compose -f compose/docker-compose.pilot.yml --profile stream up -d kafka kafka-init
STREAM_RUN=_r1 docker compose -f compose/docker-compose.pilot.yml run --rm -e STREAM_RUN spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 --conf spark.sql.shuffle.partitions=4 \
  speed/stream_pilot.py --minutes 10 &
python ingest/replay_stream.py --src <raw HF folder> --start 2026-08-20T12:00 --end 2026-08-20T14:00 --speed 60 \
  --kafka localhost:9094 --gaps data/pilot/data_gaps.csv
python speed/flush_watermark.py --at 2026-08-20T14:00
docker compose -f compose/docker-compose.pilot.yml run --rm spark-submit speed/compare_batch.py \
  --start 2026-08-20T12:00 --end 2026-08-20T14:00
```

`--packages` downloads the Kafka connector and its dependencies from Maven Central on first use (63 MB, cached
in the `ivy-cache` volume). The replay refuses any range that touches 11 Sep - 7 Oct.

First runs on a laptop (15 Dec 2026), replay x60:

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

Without the HF files on the machine, `speed/synth_raw.py` writes raw-format files for one window from the pilot
input (`data/pilot`, trade files with their HF names and hf_row): rows in hf_row order, placeholders for the
columns the speed layer does not use. It gives replay_stream the same events in the same order for the speed
columns; it is not a copy of the HF files.

Step 1c run (17 Dec 2026), live record format: `ingest/replay_stream.py` x60 over 20 Aug 12:00-14:00 from
`speed/synth_raw.py` files (3,277 creates, 255,824 trades, 59 graduations, sink errors 0), then the end marker.
Speed vs batch (`compare_batch.py --since`, this run only): 30 s 2,910/2,910 equal, 60 s 2,901/2,901, largest score
difference 0; 12 and 26 rows of tokens created in the last 30 / 60 s before 14:00 are cut_at_end (their later
trades are outside the replayed window). Kafka -> ES latency p50 17.7 s, p95 22.9 s (two stateful operators,
the join and the checkpoint aggregation: the watermark reaches the aggregation one micro-batch later than in
step 1b). Peak RAM of all containers 5.6 GiB.

Same window replayed from the original HF files (dataset revision 5e7101aa39db6d16b6f05335d1ec9e0be8d03bc4,
create/trade/graduate files of 10 Aug - 1 Sep, sizes and SHA-256 checked against the dataset listing): 3,277
creates, 274,319 trades, 63 graduations, sink errors 0. The 18,495 trades more than the synthetic input are trades
of tokens outside the pilot table (13,076 with no create in 10-27 Aug, 5,364 of tokens created more than 24 h
before the window, 55 others); the speed layer drops them. Speed vs batch: 30 s 2,910/2,910 equal, 60 s
2,901/2,901, largest score difference 0, cut_at_end 12 / 26. Latency p50 23.3 s, p95 28.6 s. Peak RAM 5.8 GiB.
