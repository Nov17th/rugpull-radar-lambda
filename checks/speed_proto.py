"""Speed-layer prototype: score each token at 30 / 60 / 300 s after creation.

A feeder thread writes one hour of real events (create + trade) into a folder, one batch of
60 s of event time per 1 s of wall time (60x speed). Spark Structured Streaming
uses applyInPandasWithState with event-time timers.
Results are checked against batch_truth.parquet (computed with DuckDB).
"""
import os
import shutil
import threading
import time

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.streaming.state import GroupStateTimeout

CPS = [30, 60, 300]
IN, OUT, CK = "/tmp/sp_in", "/tmp/sp_out", "/tmp/sp_ck"
for d in (IN, OUT, CK):
    shutil.rmtree(d, ignore_errors=True)
os.makedirs(IN)

ev = pd.read_parquet("stream_hour.parquet")
ev["ts"] = pd.to_datetime(ev["ts"], utc=True)
start = ev["ts"].min().floor("min")
ev["chunk"] = ((ev["ts"] - start).dt.total_seconds() // 60).astype(int)
avail = {}


def feeder():
    t0 = time.time()
    for k, g in ev.groupby("chunk"):
        while time.time() < t0 + k:          # 60 s of events per 1 s of wall time
            time.sleep(0.05)
        tmp = f"{IN}/.tmp_{k:04d}.parquet"
        g.drop(columns="chunk").to_parquet(tmp, index=False)
        os.rename(tmp, f"{IN}/part_{k:04d}.parquet")
        avail[k] = time.time()


spark = (SparkSession.builder.master("local[2]").appName("speed-proto")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
schema = spark.read.parquet("stream_hour.parquet").schema

OUT_SCHEMA = ("mint string, cp int, t0 timestamp, n long, nb long, buy_sol double, "
              "dev_sold boolean, emit_wall double")
ST_SCHEMA = ("t0 long, creator string, idx int, " +
             ", ".join(f"n{i} long, nb{i} long, bs{i} double, ds{i} boolean" for i in range(3)))


def score(key, pdfs, state):
    mint = key[0]
    if state.exists:
        s = list(state.get)
    else:
        s = [None, None, 0] + [0, 0, 0.0, False] * 3
    rows = []

    def emit_due(wm):
        while s[0] is not None and s[2] < 3 and s[0] + CPS[s[2]] * 1000 <= wm:
            i = s[2]
            b = 3 + 4 * i
            rows.append((mint, CPS[i], pd.Timestamp(s[0], unit="ms", tz="UTC"),
                         s[b], s[b + 1], s[b + 2], s[b + 3], time.time()))
            s[2] += 1

    if not state.hasTimedOut:
        for pdf in pdfs:
            pdf = pdf.assign(_o=(pdf["kind"] != "create").astype(int)).sort_values(["ts", "_o"])
            for r in pdf.itertuples(index=False):
                tms = int(pd.Timestamp(r.ts).value // 1_000_000)
                if r.kind == "create":
                    s[0], s[1] = tms, r.creator
                    continue
                if s[0] is None:
                    continue                     # trade before create: skipped in this prototype
                dt = (tms - s[0]) / 1000
                for i, cp in enumerate(CPS):
                    if i >= s[2] and dt <= cp:
                        b = 3 + 4 * i
                        s[b] += 1
                        if r.buy:
                            s[b + 1] += 1
                            s[b + 2] += float(r.sol)
                        elif r.usr == s[1]:
                            s[b + 3] = True
    wm = state.getCurrentWatermarkMs()
    emit_due(wm)
    if s[0] is None or s[2] >= 3:
        if state.exists:
            state.remove()
    else:
        state.update(tuple(s))
        state.setTimeoutTimestamp(max(s[0] + CPS[s[2]] * 1000, wm + 1))
    if rows:
        yield pd.DataFrame(rows, columns=["mint", "cp", "t0", "n", "nb", "buy_sol",
                                          "dev_sold", "emit_wall"])


src = (spark.readStream.schema(schema).option("maxFilesPerTrigger", 3)
       .parquet(IN).withWatermark("ts", "20 seconds"))
out = src.groupBy("mint").applyInPandasWithState(
    score, OUT_SCHEMA, ST_SCHEMA, "append", GroupStateTimeout.EventTimeTimeout)
q = (out.writeStream.format("parquet").option("path", OUT)
     .option("checkpointLocation", CK).outputMode("append")
     .trigger(processingTime="1 second").start())

th = threading.Thread(target=feeder)
th.start()
th.join()
time.sleep(25)
prog = q.recentProgress
q.stop()

res = spark.read.parquet(OUT).toPandas()
truth = pd.read_parquet("batch_truth.parquet")
m = truth.merge(res, on=["mint", "cp"], how="left", suffixes=("_b", "_s"))
ok = ((m["n_b"] == m["n_s"]) & (m["nb_b"] == m["nb_s"]) &
      ((m["buy_sol_b"] - m["buy_sol_s"]).abs() < 1e-6) & (m["dev_sold_b"] == m["dev_sold_s"]))
print("rows stream:", len(res), "| truth rows:", len(truth), "| missing:", int(m["n_s"].isna().sum()),
      "| exact match:", f"{ok.mean() * 100:.2f}%")
print(m.loc[~ok, ["cp", "n_b", "n_s", "nb_b", "nb_s", "buy_sol_b", "buy_sol_s"]].head(8).to_string())
# latency: from when the batch containing time (t0 + cp) is written until the score is produced
res["k"] = ((pd.to_datetime(res["t0"], utc=True) + pd.to_timedelta(res["cp"], unit="s") - start)
            .dt.total_seconds() // 60).astype(int)
res["lat"] = res["emit_wall"] - res["k"].map(avail)
print("latency (wall seconds, 60x speed): median", round(res["lat"].median(), 1),
      "p95", round(res["lat"].quantile(0.95), 1))
d = [p["durationMs"].get("triggerExecution", 0) for p in prog if p.get("numInputRows", 0) > 0]
r = [p.get("processedRowsPerSecond", 0) for p in prog if p.get("numInputRows", 0) > 0]
print("batches with data:", len(d), "| batch time ms: median", int(pd.Series(d).median()),
      "max", int(max(d)), "| rows/s processed median", int(pd.Series(r).median()))
spark.stop()
