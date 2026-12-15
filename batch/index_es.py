"""Index curated/tokens into Elasticsearch (index `tokens`, document id = mint).

Uses the _bulk REST API from each Spark partition with the standard library only (no connector jar).
Mapping: name and symbol are text with a keyword sub-field, creator/mint keyword, times are dates
(epoch seconds), counts and SOL amounts are numbers.

spark-submit batch/index_es.py [--recreate]
"""
import json
import os
import sys
import time
import urllib.request

from pyspark.sql import SparkSession

ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/rugpull")
ES = os.environ.get("ES_URL", "http://elasticsearch:9200")
INDEX = "tokens"
text_kw = {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}
date_s = {"type": "date", "format": "epoch_second"}
MAPPING = {"settings": {"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "30s"},
           "mappings": {"properties": {
               "mint": {"type": "keyword"}, "creator": {"type": "keyword"}, "tx_signer": {"type": "keyword"},
               "name": text_kw, "symbol": text_kw, "uri": {"type": "keyword", "index": False},
               "mayhem": {"type": "boolean"}, "created_ts": date_s, "graduated_ts": date_s, "outcome_ts": date_s,
               "day": {"type": "date"}, "slot": {"type": "long"}, "tx_index": {"type": "long"},
               "grad_24h": {"type": "boolean"}, "grad_5s": {"type": "boolean"}, "drained_1h": {"type": "boolean"},
               "exclude_base": {"type": "boolean"}, "label": {"type": "byte"},
               **{k: {"type": "integer"} for k in ("n_trades_24h", "n_wallets_24h", "n_late_trades", "n_late_wallets",
                                                    "n_trades_1h")},
               **{k: {"type": "double"} for k in ("max_real_sol_24h", "peak_1h", "last_1h", "buy_sol_24h",
                                                   "sell_sol_24h")}}}}


def req(method, path, body=None, ctype="application/json"):
    data = body if isinstance(body, bytes) or body is None else json.dumps(body).encode()
    r = urllib.request.Request(f"{ES}{path}", data=data, method=method, headers={"Content-Type": ctype})
    with urllib.request.urlopen(r, timeout=120) as f:
        return json.loads(f.read() or b"{}")


def send(rows):
    def flush(buf):
        res = req("POST", f"/{INDEX}/_bulk", "".join(buf).encode(), "application/x-ndjson")
        if res.get("errors"):
            bad = [i for i in res["items"] if "error" in i["index"]][:3]
            raise RuntimeError(f"bulk errors: {bad}")
    buf = []
    for r in rows:
        d = r.asDict()
        d["day"] = d["day"].isoformat()
        buf += [json.dumps({"index": {"_id": d["mint"]}}) + "\n", json.dumps(d) + "\n"]
        if len(buf) >= 10_000:
            flush(buf)
            buf = []
    if buf:
        flush(buf)


if __name__ == "__main__":
    spark = SparkSession.builder.appName("pilot-index-es").getOrCreate()
    t0 = time.time()
    try:
        req("HEAD", f"/{INDEX}")
        exists = True
    except urllib.error.HTTPError:
        exists = False
    if exists and "--recreate" in sys.argv:
        req("DELETE", f"/{INDEX}")
        exists = False
    if not exists:
        req("PUT", f"/{INDEX}", MAPPING)
    df = spark.read.parquet(f"{ROOT}/curated/tokens")
    n = df.count()
    df.repartition(8).foreachPartition(send)
    req("POST", f"/{INDEX}/_refresh")
    cnt = req("GET", f"/{INDEX}/_count")["count"]
    print(f"INDEX {n:,} curated rows -> {INDEX} count {cnt:,} in {time.time() - t0:.0f}s", flush=True)
    spark.stop()
