"""Measure metadata fetch throughput for old tokens (no images) to estimate the time to refetch the whole dataset.

python checks/meta_throughput.py --n 1000 --conc 32
"""
import argparse
import asyncio
import sys
import time
from collections import Counter
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingest"))
from meta_fetch import fetch_all  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--n", type=int, default=1000)
ap.add_argument("--conc", type=int, default=32)
a = ap.parse_args()
con = duckdb.connect()
con.sql("SET TimeZone='UTC'")
rows = con.sql(f"""SELECT uri, CASE WHEN block_time < '2026-08-15' THEN '1: 8-14 Aug'
        WHEN block_time < '2026-09-01' THEN '2: 15-31 Aug' WHEN block_time < '2026-09-11' THEN '3: 1-10 Sep'
        ELSE '4: 11 Sep-8 Oct' END period
        FROM read_parquet('sample/**/create/*.parquet') ORDER BY hash(mint || 'tp2') LIMIT {a.n}""").fetchall()
uris = [r[0] for r in rows]
t0 = time.time()
res = asyncio.run(fetch_all(uris, want_json=True, concurrency=a.conc))
dt = time.time() - t0
ok = sum(r["ok"] for r in res)
by, tot = Counter(), Counter()
for (_, period), r in zip(rows, res):
    tot[period] += 1
    by[period] += r["ok"]
print({p: f"{by[p]}/{tot[p]} = {by[p] / tot[p] * 100:.1f}%" for p in sorted(tot)})
print(f"{len(uris)} random URIs | ok {ok} ({ok / len(uris) * 100:.1f}%) | {dt:.0f}s | {len(uris) / dt:.1f} token/s")
print("fetched via:", Counter(r["url"].split("/")[2] for r in res if r["ok"]).most_common(5))
print("errors:", Counter(e.split(":")[-1] for r in res for e in r.get("errors", [])).most_common(6))
