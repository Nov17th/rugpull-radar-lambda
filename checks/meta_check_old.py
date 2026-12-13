"""Try to fetch metadata for 200 old tokens (2026-08-08 to 2026-10-08) through 3 IPFS gateways, with retries.

Decision thresholds: >= 70% keep content features as planned; 30-70% use them only on tokens with
metadata; < 30% fall back to on-chain name/symbol plus metadata fetched when the token is created.
Run: python3 meta_check_old.py --n 200
"""
import argparse
import asyncio
import json
import re
from collections import Counter

import duckdb

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingest"))
from meta_fetch import fetch_all  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--n", type=int, default=200)
a = ap.parse_args()

con = duckdb.connect()
con.sql("SET TimeZone = 'UTC'")
per = a.n // 3
df = con.sql(f"""
WITH c AS (SELECT DISTINCT ON (mint) mint, uri, block_time, strftime(block_time, '%Y-%m') m
           FROM read_parquet('sample/**/create/*.parquet') ORDER BY mint, block_time)
SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY m ORDER BY hash(mint)) r FROM c)
WHERE r <= {per} + CASE WHEN m = '2026-08' THEN {a.n - 3 * per} ELSE 0 END ORDER BY block_time""").df()
df["host"] = df["uri"].str.extract(r"^https?://([^/]+)/")[0].fillna("?")
df["kind"] = df["host"].where(df["host"].isin(["ipfs.io", "pump.mypinata.cloud", "gateway.pinata.cloud"]), "khac")
df.loc[df["host"].isin(["ipfs.io", "pump.mypinata.cloud", "gateway.pinata.cloud"]), "kind"] = "ipfs"

res = asyncio.run(fetch_all(df["uri"].tolist(), want_json=True))
df["ok"] = [r["ok"] for r in res]
df["secs"] = [r["secs"] for r in res]
df["via"] = [r.get("url", "").split("/")[2] if r["ok"] else "" for r in res]
meta = [r["data"] if r["ok"] and isinstance(r.get("data"), dict) else {} for r in res]
for k in ["description", "image", "twitter", "telegram", "website"]:
    df["has_" + k] = [bool(str(m.get(k) or "").strip()) for m in meta]

img_uris = [m.get("image") for m in meta if m.get("image")]
img_res = asyncio.run(fetch_all(img_uris, want_json=False)) if img_uris else []

print(f"token: {len(df)} | metadata fetched: {df.ok.sum()} ({df.ok.mean() * 100:.1f}%)")
print("by month:", df.groupby(df.block_time.dt.strftime("%Y-%m")).ok.agg(["count", "mean"]).round(3).to_dict("index"))
print("by host type:", df.groupby("kind").ok.agg(["count", "mean"]).round(3).to_dict("index"))
print("host goc (top):", df.groupby("host").ok.agg(["count", "mean"]).sort_values("count", ascending=False).head(8).round(2).to_dict("index"))
print("fetched via:", Counter(df.via[df.ok]).most_common())
print("time (s) median / p90:", df.secs[df.ok].median(), df.secs[df.ok].quantile(0.9))
ok = df[df.ok]
print("among fetched, has field:", {k: round(ok["has_" + k].mean() * 100, 1) for k in ["description", "image", "twitter", "telegram", "website"]})
if img_res:
    print(f"images: {sum(r['ok'] for r in img_res)}/{len(img_res)} fetched ({sum(r['ok'] for r in img_res) / len(img_res) * 100:.1f}%)")
fails = Counter(e.split(":")[-1] for r in res if not r["ok"] for e in r["errors"])
print("common errors:", fails.most_common(6))
df.drop(columns=["r"]).to_csv("meta_check_old.csv", index=False)
