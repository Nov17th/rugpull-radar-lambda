# Batch pilot (single machine, minimal RAM)

A small end-to-end run of the batch layer on the development days (tokens created 10-27 Aug 2026). The runs of
15-16 Dec recorded below used an earlier input with tokens created 10-31 Aug.
Nothing from 11 Sep onwards (locked test period) goes into HDFS or Elasticsearch.

| Step | Code | Output |
|---|---|---|
| Prepare input on the host | `batch/prepare_pilot_input.py` | `data/pilot/` (creates of 10-27 Aug with `c_vsol`, their graduations, the trade files, data gaps) |
| Load raw | `hdfs dfs -put` in `batch/run_pilot.sh` | `/rugpull/raw/{trades,creates,graduates}` |
| Clean | `batch/clean.py` | `/rugpull/clean/trades` (parquet by trade day `dt`), creates, graduates |
| Curated | `batch/curated.py` | `/rugpull/curated/tokens`, one row per token with the label |
| Features | `batch/build_features.py` | `/rugpull/curated/token_history/asof=<end of the trade data>`, one row per token; `/rugpull/curated/features`, one table per checkpoint |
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

Label in `curated.py`: docs/CONVENTIONS.md with the 0.1 SOL survival floor of the graph repo. `exclude_base` covers
graduation within 5 s and tokens whose 24 h window runs past the end of the trade data; `exclude` adds tokens not
priced in SOL and the data-gap rules (`clean/gaps`). The first run below had no data-gap rules yet.

First run on a laptop (Ryzen 5 5600H, 16 GB, 15 Dec 2026): load 139 s, clean 326 s, curated 313 s,
index 46 s, check 16 s; peak container RAM 5.5 GiB. 82.1 M raw trades, 78.0 M after de-duplication,
866,741 tokens. Against the graph repo (710,921 tokens created 10-27 Aug): same tokens, survival 4.943% vs
4.943%, 1 label differs, 72 `drained_1h` differ (ties in trade order within one slot and transaction index),
629 `exclude_base` differ (the reference cut its data at 28 Aug, so its last-day tokens hit the end of data).

## Shared code, tests, model, serving index (16 Dec 2026)

Label, trade order, cleaning and checkpoint features live in `batch/core.py`, used by the batch jobs and by the
speed layer; tests in `tests/` (see `tests/README.md`). `batch/train_score.py` trains one GBT per checkpoint
(train 15-20 Aug, validation 22-23 Aug, open and not excluded tokens) and writes `curated/scores`.

| Step | Time | Result |
|---|---|---|
| clean | 692 s | 82,146,407 -> 77,950,308 trades; every trade keeps src_file/src_row |
| curated | 516 s | 866,741 tokens; exclude_base 9,662, exclude 69,602 (gap rules); survival among kept 4.03% |
| train + batch scores | 285 s | val PR-AUC 0.318 at 30 s (base 6.3%), 0.381 at 60 s (base 7.0%); 6 speed features only |
| index_es | 77 s | serving index `tokens`, 866,741 documents |
| compare_ref | 240 s | 710,921 tokens: 0 differences in label, exclude, exclude_base, drained_1h, last_1h, gaps and counts |

Peak RAM of all containers during the batch steps: 5.7 GiB.

## Token history and features (`batch/features.py`)

`token_history` has one row per token: creator, name and symbol keys, creation, and the outcome facts known at the end
of the trade data (`asof_ts`). A drain is filled in 1 h after creation and other outcomes 24 h after, so a token drained
in the last day already counts; `exclude` of `curated/tokens` would hide it. The table is keyed by token because the
model counts earlier tokens by creator, name and symbol.

`history_features(new_tokens, history)` returns the 14 history features of the model for any set of tokens. The speed
layer can call it on a micro-batch: `build_features.read_history` opens the newest finished table, and the tokens
created since `asof_ts` have to be passed along with the new ones, because the table does not have them yet.

`batch/hourly.py` keeps the table up to date: every hour it labels the tokens of the last 6 days again, from `clean/`
before the stream started and from `raw/stream` after, and writes a new `asof` folder. `batch/hourly.sh` runs it in a
loop (`EVERY=3600`). In a replay the reader passes the event time, `read_history(spark, until=<event time>)`, so it
never opens a table built with later days. Five minutes or more without a trade in the stream count as a trade gap,
also when `pump.gaps` does not list them, as after a restart of the collector with another `--out` folder.

`batch/compare_features.py` compares every column with the graph repo's tables, for tokens created from 15 Aug on.

```bash
$C run --rm spark-submit batch/build_features.py
$C run --rm spark-submit batch/compare_features.py --ref hdfs://namenode:8020/rugpull/curated/wm_features
```

Run of 30 Dec on the development days (one machine, one worker with 4 cores; peak RAM of all containers 4.3 GiB):

| Step | Time | Result |
|---|---|---|
| clean | 500 s | 71,621,617 -> 68,187,273 trades |
| curated | 360 s | 710,921 tokens |
| build_features | 316 s | history and 4 feature tables of 710,921 rows; the history alone 13 s |
| compare_features | 33 s | 514,079 tokens at each checkpoint, 44 columns (all features, label, exclude, open_t): no difference |
| hourly | 50 s | 221,563 tokens of 6 days, 3,844 of them from the stream; same tokens, known labels and exclusion as `curated/tokens` |

The reference of `compare_features` were the graph repo's development tables of 20 Dec. The stream of the hourly run was
a replay of the original files, 18 Aug 12:00-14:00 at x60 (311,985 events), through Kafka and `speed/stream_pilot.py`;
with Kafka and Elasticsearch running, the peak RAM was 6.2 GiB.

## MLlib GBT on the full feature table (`batch/gbt.py`, `batch/train_gbt.py`)

The main MLlib model: one GBT per checkpoint (0, 30, 60, 300 s) on `features_<t>s.parquet`, the feature table of the
graph repo's GBT (every column but the ids, `drained_now` and the `*_ambgood` history columns, plus `real_sol_frac`;
open, non-excluded tokens only;
missing values -> -1, since MLlib trees do not accept NaN; a token with trades and no reserve value stops the job).
`batch/model.py` stays the six-feature model of the speed pilot.

Training follows the graph repo's GBT: early stopping on the last train day (20 Aug, `validationIndicatorCol`), then a
refit on 15-20 Aug with that number of trees; maxDepth {4, 5} x stepSize {0.05, 0.1} x class weight {none, balanced}
chosen on validation PR-AUC (22-23 Aug) with seed 0; seeds 0, 1, 2. Rows are hash-partitioned by mint into a fixed
number of partitions before fitting (as in `batch/model.py`), so the model does not depend on the number of workers.
Each saved model is a PipelineModel (feature preparation, VectorAssembler, GBT): `models/mllib/<run>/<t>s_s<seed>`.
Scores of the validation and development test tokens go to `models/mllib/<run>/preds_<t>s` in the graph repo's
prediction format, so the shared `evaluate.py` of the graph repo scores both GBTs the same way.

```bash
# feature tables of the graph repo into HDFS (copied to data/pilot/wm_features/ first, mounted at /staging)
docker exec namenode hdfs dfs -mkdir -p /rugpull/curated
docker exec namenode hdfs dfs -put -f /staging/wm_features /rugpull/curated/
$C run --rm spark-submit batch/train_gbt.py --tag pilot              # all checkpoints, ~1 h on 4 cores
bash batch/fetch_mllib.sh mllib_gbt_pilot                            # -> experiments/mllib/*.parquet, *.json
# 22 Dec only: score the final test set with the saved models, no retraining
$C run --rm spark-submit batch/train_gbt.py --load mllib_gbt_std --tag final --unlock-test
bash batch/fetch_mllib.sh mllib_gbt_final
```

`FEATURES_DIR` and `MLLIB_DIR` override the input and output paths; without spark-submit the job runs on a local
Spark (`PYTHONPATH=. python batch/train_gbt.py`, file:/// paths allowed). Each checkpoint writes one `BENCH` line
(job `mllib_gbt`: seconds, grid seconds, train rows, executors, cores) for the scaling runs.

### Results (feature tables of 29 Dec)

Run on 30 Dec with a local Spark (10 cores), on the graph repo's `data/processed/dev` and `final` tables: 38
features. Class weight fixed to none (`--weight none`): balanced weights lost on validation at every checkpoint of the
pilot run. The grid chose maxDepth 4 and stepSize 0.05 at every checkpoint. The models were trained once on 15-20 Aug,
then scored the final test set once with `--load mllib_gbt_dev --tag final --unlock-test`, without retraining.
Scored with the graph repo's `src/evaluate.py` against its single-machine GBT (`gbt_baseline`), on the same tokens:
open, non-excluded, mean of seeds 0-2.

| t | final test: survival rate | rule floor | single-machine GBT | MLlib GBT | Δ PR-AUC [95% CI] | dev test: single-machine / MLlib |
|---|---|---|---|---|---|---|
| 0 s | 0.049 | 0.057 | 0.181 | 0.166 | -0.015 [-0.017, -0.013] | 0.235 / 0.226 |
| 30 s | 0.060 | 0.065 | 0.308 | 0.297 | -0.011 [-0.013, -0.009] | 0.387 / 0.375 |
| 60 s | 0.068 | 0.071 | 0.352 | 0.344 | -0.008 [-0.010, -0.006] | 0.438 / 0.430 |
| 300 s | 0.092 | 0.094 | 0.517 | 0.509 | -0.008 [-0.010, -0.006] | 0.607 / 0.604 |

PR-AUC on the final test set (21 Sep - 6 Oct) unless noted. Paired block bootstrap (1-hour blocks, B = 1000): MLlib is
below the single-machine GBT at every checkpoint (Holm p 0.008 at each, also for new creators). Without the tokens of
21-24 Sep the differences are -0.017 / -0.010 / -0.008 / -0.008. The gap comes from the algorithms, not from the
data: MLlib picks split candidates from a sample of about 16 k rows and grows depth-wise trees without L2, and
missing values become -1. At 30 s, seeds 0 and 2 reached the 400-tree ceiling; the ceiling was not raised after
the final test set was scored. MLlib was scored on the final test set on 30 Dec, after the graph repo's models
(22 Dec); none of its settings comes from the final test set. Training took 636-1039 s per checkpoint (grid of
4 settings and 3 seeds).
