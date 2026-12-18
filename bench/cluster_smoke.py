"""Cluster check: do tasks run on every worker, and can every executor write and read HDFS?

Run on the main machine once the other machine's worker shows in the master UI (compose/README.md, Spark on two
machines):
  $MS run --rm --service-ports spark-submit bench/cluster_smoke.py
Prints the executors and how many tasks each worker host ran, then writes a 20 M-row table to HDFS from every
executor, reads it back (shuffle included) and checks the counts. A worker missing from the list did not register,
or its executor cannot reach the driver (SPARK_DRIVER_HOST, ports 7078 and 7076). A failed write or read points to
HDFS names (NN_HOST, DN2_HOST) or ports 9866/9867 on the datanode machines.
"""
import os
import socket
import sys
from collections import Counter

from pyspark.sql import SparkSession

from common import bench

ROOT = os.environ.get("HDFS_ROOT", "hdfs://namenode:8020/rugpull")
JOB = "cluster_smoke"
ROWS = 20_000_000


def main() -> None:
    spark = SparkSession.builder.appName(JOB).getOrCreate()
    sc = spark.sparkContext
    run_id = bench.new_run_id(JOB)
    n_exec = max(sc._jsc.sc().getExecutorMemoryStatus().size() - 1, 1)
    n_parts = max(sc.defaultParallelism * 4, 8)
    with bench.timed(JOB, run_id, "tasks") as m:
        per_host = Counter(sc.parallelize(range(n_parts), n_parts).map(lambda _: socket.gethostname()).collect())
        m.update(executors=n_exec, cores=sc.defaultParallelism, tasks_per_host=dict(per_host))
    print(f"executors {n_exec}, cores {sc.defaultParallelism}; tasks per worker host:")
    for h, c in sorted(per_host.items()):
        print(f"  {h:<30} {c}")

    path = f"{ROOT}/bench/cluster_smoke"
    with bench.timed(JOB, run_id, "hdfs_write_read", rows=ROWS) as m:
        spark.range(0, ROWS, numPartitions=n_parts).selectExpr("id", "id % 97 AS k", "rand(1) AS x") \
            .write.mode("overwrite").parquet(path)
        back = spark.read.parquet(path)
        m["rows_read"] = back.count()
        m["groups"] = back.groupBy("k").count().count()   # a shuffle between executors
    ok = m["rows_read"] == ROWS and m["groups"] == 97
    print(f"HDFS write + read {path}: {m['rows_read']:,} rows, {m['groups']} groups -> {'OK' if ok else 'MISMATCH'}")
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
