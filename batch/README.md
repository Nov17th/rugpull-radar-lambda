# Batch pilot (single machine, minimal RAM)

A small end-to-end run of the batch layer on tokens created 10-31 Aug 2026 (train period only).
Nothing from 11 Sep onwards (locked test period) goes into HDFS or Elasticsearch.

| Step | Code | Output |
|---|---|---|
| Prepare input on the host | `batch/prepare_pilot_input.py` | `data/pilot/` (whole August trade files, filtered creates/graduates, 31 Aug tail) |
| Load raw | `hdfs dfs -put` in `batch/run_pilot.sh` | `/rugpull/raw/{trades,creates,graduates}` |
| Clean | `batch/clean.py` | `/rugpull/clean/trades` (parquet by trade day `dt`), creates, graduates |
| Curated | `batch/curated.py` | `/rugpull/curated/tokens`, one row per token with the label |
| Serve | `batch/index_es.py` | Elasticsearch index `tokens` |
| Check | `batch/compare_ref.py` | per-token agreement with the graph repo's `tokens.parquet` |

Services: `compose/docker-compose.pilot.yml` (HDFS 3.4.1 with 1 namenode and 1 datanode, replication 1;
Spark 4.3.0 with 1 master and 1 worker of 4 cores and 2 GB; Elasticsearch 8.19.8 single node, 1 GB heap,
security off, bound to localhost; Kafka 4.1.0 only with `--profile stream`). Kibana is not part of the pilot.

```bash
python batch/prepare_pilot_input.py --src <graph repo>/data/processed --out data/pilot \
    --ref <graph repo>/data/processed/pilot_l2_s01/tokens.parquet
bash batch/run_pilot.sh
docker compose -f compose/docker-compose.pilot.yml down          # keep the volumes
```

Label in `curated.py`: docs/CONVENTIONS.md with the 0.1 SOL survival floor of the graph repo. Data-gap
exclusions are not applied in the pilot; `exclude_base` covers graduation within 5 s and tokens whose 24 h
window runs past the end of the trade data.

First run on the Acer laptop (Ryzen 5 5600H, 16 GB, 15 Dec 2026): load 139 s, clean 326 s, curated 313 s,
index 46 s, check 16 s; peak container RAM 5.5 GiB. 82.1 M raw trades, 78.0 M after de-duplication,
866,741 tokens. Against the graph repo (710,921 tokens created 10-27 Aug): same tokens, survival 4.943% vs
4.943%, 1 label differs, 72 `drained_1h` differ (ties in trade order within one slot and transaction index),
629 `exclude_base` differ (the reference cut its data at 28 Aug, so its last-day tokens hit the end of data).
