"""Index curated/tokens into the serving index `tokens` in Elasticsearch (document id = mint).

Batch part of the serving index (serving/es.py): curated fields, label, exclusion and creator history, written as
partial updates (doc_as_upsert) from each Spark partition, so the live scores written by the speed layer stay.
--recreate deletes the index first (also the live scores).

spark-submit batch/index_es.py [--recreate]
"""
import os
import shutil
import sys
import time
import urllib.error

from pyspark.sql import SparkSession

from serving import es

ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/rugpull")
ES = os.environ.get("ES_URL", "http://elasticsearch:9200")
INDEX = "tokens"


def send(rows):
    def docs():
        for r in rows:
            d = r.asDict()
            d["day"] = d["day"].isoformat()
            yield d
    es.bulk(ES, INDEX, es.batch_actions(docs()))


if __name__ == "__main__":
    spark = SparkSession.builder.appName("pilot-index-es").getOrCreate()
    # executors run send() in Python and do not mount the repository: ship the serving package to them
    spark.sparkContext.addPyFile(shutil.make_archive("/tmp/serving_pkg", "zip", os.path.dirname(os.path.dirname(
        os.path.abspath(__file__))), "serving"))
    t0 = time.time()
    try:
        es.req(ES, "HEAD", f"/{INDEX}")
        exists = True
    except urllib.error.HTTPError:
        exists = False
    if exists and "--recreate" in sys.argv:
        es.req(ES, "DELETE", f"/{INDEX}")
        exists = False
    if not exists:
        es.req(ES, "PUT", f"/{INDEX}", dict(es.TOKENS_MAPPING, settings={**es.TOKENS_MAPPING["settings"],
                                                                        "refresh_interval": "30s"}))
    df = spark.read.parquet(f"{ROOT}/curated/tokens")
    n = df.count()
    df.repartition(8).foreachPartition(send)
    es.req(ES, "PUT", f"/{INDEX}/_settings", {"index": {"refresh_interval": "1s"}})
    es.req(ES, "POST", f"/{INDEX}/_refresh")
    cnt = es.req(ES, "GET", f"/{INDEX}/_count")["count"]
    print(f"INDEX {n:,} curated rows -> {INDEX} count {cnt:,} in {time.time() - t0:.0f}s", flush=True)
    spark.stop()
