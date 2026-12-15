"""Prepare the pilot input on the host (pilot only, tokens created 10-31 Aug 2026).

Copies whole trade files fetched in August, and writes filtered copies of the inputs that also hold
later days, so nothing from 11 Sep onwards (locked test period) reaches HDFS or Elasticsearch:
  creates_aug.parquet    creates with created_ts in [10 Aug, 1 Sep)
  graduates_aug.parquet  graduations of those tokens within 24 h of creation
  trades/trade_202608*   whole August trade files (copied unchanged)
  trades/trade_tail_*    rows of early-September trade files that belong to 31 Aug tokens (24 h tail), with
                         src_file/src_row = their source file name and 0-based row (batch/core.py with_source)
  data_gaps.csv          stream gaps (graph repo data_gaps.csv) that start before 2 Sep
Every output is checked to hold no timestamp at or after 2 Sep.

python batch/prepare_pilot_input.py --src <graph repo>/data/processed --out data/pilot \
    [--ref <graph repo>/data/processed/pilot_l2_s01/tokens.parquet]
"""
import argparse
import shutil
from datetime import datetime, timezone
from pathlib import Path

import duckdb

ep = lambda d: int(datetime.fromisoformat(d).replace(tzinfo=timezone.utc).timestamp())
START, END, HARD_END = ep("2026-08-10"), ep("2026-09-01"), ep("2026-09-02")
LOCK = ep("2026-09-11")

ap = argparse.ArgumentParser()
ap.add_argument("--src", required=True)
ap.add_argument("--out", default="data/pilot")
ap.add_argument("--ref", help="graph repo tokens.parquet (pilot_l2_s01) for batch/compare_ref.py; 10-27 Aug only")
a = ap.parse_args()
src, out = Path(a.src), Path(a.out)
(out / "trades").mkdir(parents=True, exist_ok=True)
con = duckdb.connect()
con.execute("SET TimeZone='UTC'")

q = lambda p: p.as_posix()
con.execute(f"COPY (SELECT * FROM '{q(src / 'creates.parquet')}' WHERE created_ts >= {START} AND created_ts < {END}) "
            f"TO '{q(out / 'creates_aug.parquet')}' (FORMAT parquet)")
con.execute(f"""COPY (SELECT g.* FROM '{q(src / 'graduates.parquet')}' g JOIN '{q(out / 'creates_aug.parquet')}' c
                     USING (mint) WHERE g.graduated_ts < c.created_ts + 86400 + 1)
                TO '{q(out / 'graduates_aug.parquet')}' (FORMAT parquet)""")
aug = sorted((src / "trades").glob("trade_202608*.parquet"))
for f in aug:
    dst = out / "trades" / f.name
    if not dst.exists() or dst.stat().st_size != f.stat().st_size:
        shutil.copy2(f, dst)
sep = [q(f) for f in sorted((src / "trades").glob("trade_202609*.parquet"))]
tail = out / "trades" / "trade_tail_20260901.parquet"
con.execute(f"""COPY (SELECT t.* EXCLUDE (filename, file_row_number), parse_filename(t.filename, true) AS src_file,
                            t.file_row_number::BIGINT AS src_row
                     FROM read_parquet({sep}, filename=true, file_row_number=true) t
                     SEMI JOIN (SELECT mint FROM '{q(out / 'creates_aug.parquet')}' WHERE created_ts >= {ep('2026-08-31')}) USING (mint)
                     WHERE t.ts < {HARD_END})
                TO '{q(tail)}' (FORMAT parquet)""")

con.execute(f"""COPY (SELECT * FROM read_csv_auto('{q(src / 'data_gaps.csv')}') WHERE gap_start < {HARD_END})
                TO '{q(out / 'data_gaps.csv')}' (HEADER)""")
n, hi = con.execute(f"SELECT count(*), max(gap_end) FROM read_csv_auto('{q(out / 'data_gaps.csv')}')").fetchone()
assert hi < LOCK, ("data_gaps.csv", hi)
print(f"data_gaps.csv: {n} gaps, last ends {datetime.fromtimestamp(hi, timezone.utc):%Y-%m-%d %H:%M} UTC")
for name, col in [("creates_aug.parquet", "created_ts"), ("graduates_aug.parquet", "graduated_ts"),
                  ("trades/*.parquet", "ts")]:
    n, lo, hi = con.execute(f"SELECT count(*), min({col}), max({col}) FROM '{q(out / name)}'").fetchone()
    assert hi < LOCK, (name, hi)
    print(f"{name}: {n:,} rows, {datetime.fromtimestamp(lo, timezone.utc):%Y-%m-%d %H:%M} .. "
          f"{datetime.fromtimestamp(hi, timezone.utc):%Y-%m-%d %H:%M} UTC")
if a.ref:
    con.execute(f"""COPY (SELECT mint, created_ts, label, exclude, exclude_base, grad_24h, grad_5s, drained_1h,
                         n_trades_24h, n_wallets_24h, n_late_trades, n_late_wallets, n_trades_1h, max_real_sol_24h,
                         peak_1h, last_1h, gap1h_min, gaplate_min FROM '{Path(a.ref).as_posix()}'
                         WHERE created_ts >= {START} AND created_ts < {ep('2026-08-28')})
                    TO '{q(out / 'ref_tokens.parquet')}' (FORMAT parquet)""")
print(f"{len(aug)} August trade files copied; tail file {tail.name}")
