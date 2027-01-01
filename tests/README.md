# Tests

Unit tests run in the Spark image with a local Spark (`local[2]`, 768 MB driver), no cluster and no extra package:

```bash
bash tests/run_tests.sh                    # all tests (unittest discovery)
bash tests/run_tests.sh tests.test_order   # one module
```

`test_serving` needs Elasticsearch on the compose network (`docker compose -f compose/docker-compose.pilot.yml up -d
elasticsearch`) and is skipped otherwise; it uses a temporary index and deletes it.

| Module | Checks | Cases that make the check meaningful |
|---|---|---|
| `test_order` | trade order (slot, tx_index NULL last, src_file, src_row) and de-duplication | two trades with the same (slot, tx_index) in different rows; NULL tx_index; one trade in two files with different ts/real_sol; the September tail file that carries other files' positions; an int32 tx_index file |
| `test_labels` | label, drain, late activity, 0.1 SOL floor, grad_24h, exclusion, creator history | drain at exactly 1%; a trade at exactly 3600 s; 4 late trades; late trades of the creator; peak 0.09 SOL; graduation at 5 s; window ending 1 s after the data; gaps of 299 s, 300 s, 59 min, 2 x 30 min and a create gap; one creator with 7 tokens (outside 5 days, excluded, outcome not yet known, same second) |
| `test_features` | token history, the 14 history features, content and behaviour features | 500 random tokens against a plain Python count; ties in one second; ambiguous tokens (drained, then graduated); a drain 2 h and 30 min before the end of the data; new tokens looked up in the table; an unfinished table; names with other Unicode spaces |
| `test_hourly` | hourly history from clean/ and the stream = the same history from complete tables | tokens that trade on both sides of the handover; clean/ holding later days; a Kafka position read twice; a gap across the handover; no data between the two sources; events after asof; the end-of-replay token; old folders removed; 40 minutes missing inside the stream, with and without a `pump.gaps` record; overlapping gaps counted once |
| `test_speed` | checkpoint features, open_t, streaming = static | trades at exactly t and t + 1; a later trade must not change t; graduation at 20, 30 and 45 s; curve at 1%; a trade arriving late within the watermark |
| `test_model` | GBT saved and loaded, stream score = batch score (<= 1e-6) | closed tokens unscored; scores differ between tokens and between checkpoint models; survivors score higher |
| `test_gbt_full` | full-feature MLlib GBT: feature preparation, missing reserve, early stopping and refit, class weights, save and load, final-test lock | NaN and missing reserve -> -1; excluded and closed tokens; drained_now and *_ambgood columns dropped; a token with trades and no reserve; the same rows in other input partitions; a range overlapping the last final-test day; the day before and the day of TEST_UNLOCK |
| `test_stream_events` | speed-layer input from the live record format: join to the create, tie order, non-SOL tokens | ties on (slot, tx_index) in Kafka offset order; trades of a token created before the stream; a graduation at 25 s; a create with v_sol 4.292 (not SOL) and one with 30 SOL; stream = static |
| `test_hf_order_quote` | trade order by HF source row, exclusion of tokens not priced in SOL | rows shuffled inside each file; ties on (slot, tx_index) at the end of hour 1; c_vsol other than 30 SOL; a missing c_vsol column or a null value |
| `test_compact_raw` | raw zone compaction: one file per topic-hour, de-duplication, commit log | three micro-batches of a real file sink; one offset delivered twice; a stray file absent from the commit log; the two newest hours left open by default, the newest only with keep_open=1; a second run and a forced run |
| `test_collect_stream` | live collector: events of the Pump.fun program only, http(s) metadata only, a gap for the time between two runs | a `TradeEvent` of another program before, inside and after the Pump.fun call; log text that looks like an invoke line; a `data:` URI; a first run; no data after the restart; files cut off by a killed run. Skipped without aiohttp and websockets |
| `test_serving` | one document per mint with batch and stream parts | stream write before the batch document; batch rewrite after the stream; a late lower checkpoint |

`tests/mutation_check.py` injects one bug at a time and confirms a test fails; it modifies and restores files
in place, so do not edit while it runs:

```bash
MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W):/app" -w /app --entrypoint bash --network compose_default \
  -e PYTHONPATH=/app:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip -e PYSPARK_PYTHON=python3 \
  apache/spark:4.3.0-python3 -c "python3 tests/mutation_check.py"     # or: ... mutation_check.py 1 5 27
```
