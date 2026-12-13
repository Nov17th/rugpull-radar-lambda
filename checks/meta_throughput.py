"""Measure metadata fetch throughput for old tokens (no images) to estimate the time to refetch the whole dataset.

Run: python3 meta_throughput.py --n 1000 --conc 32
"""
import argparse
import asyncio
import time
from collections import Counter

import duckdb

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingest"))
from meta_fetch import fetch_all  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--n", type=int, default=1000)
ap.add_argument("--conc", type=int, default=32)
a = ap.parse_args()
con = duckdb.connect()
con.sql("SET TimeZone='UTC'")
rows = con.sql(f"""SELECT uri, CASE WHEN block_time<'2026-08-15' THEN '0 warm-up 8-14/8' WHEN block_time<'2026-09-01'
        THEN '1 train 15-31/8' WHEN block_time<'2026-09-11' THEN '2 val 1-10/9' ELSE '3 test 11/9-7/10' END split
        FROM read_parquet('sample/**/create/*.parquet') ORDER BY hash(mint || 'tp2') LIMIT {a.n}""").fetchall()
uris = [r[0] for r in rows]
t0 = time.time()
res = asyncio.run(fetch_all(uris, want_json=True, concurrency=a.conc))
dt = time.time() - t0
ok = sum(r["ok"] for r in res)
by = Counter(); tot = Counter()
for (u, sp), r in zip(rows, res):
    tot[sp] += 1; by[sp] += r["ok"]
print({sp: f"{by[sp]}/{tot[sp]} = {by[sp] / tot[sp] * 100:.1f}%" for sp in sorted(tot)})
print(f"{len(uris)} URI ngau nhien | ok {ok} ({ok / len(uris) * 100:.1f}%) | {dt:.0f}s | {len(uris) / dt:.1f} token/s")
print("fetched via:", Counter(r["url"].split("/")[2] for r in res if r["ok"]).most_common(5))
print("errors:", Counter(e.split(":")[-1] for r in res for e in r.get("errors", [])).most_common(6))
