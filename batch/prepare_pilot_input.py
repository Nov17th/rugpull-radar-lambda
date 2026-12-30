"""Prepare the pilot input on the host (development days only: tokens created 10-27 Aug 2026).

Inputs come from the graph repo's processed data:
  --src    data/processed with creates.parquet, graduates.parquet, data_gaps.csv and a trade folder whose files
           keep their HF source names and carry hf_row (row in the HF source file, the last key of the trade order)
  --trades name of that trade folder under --src (default trades_t4)
  --quote  parquet with mint, c_vsol = virtual_sol_reserves at creation (lamports), for the quote exclusion
Writes to --out (default data/pilot, ignored by git):
  creates_aug.parquet    creates with created_ts in [10 Aug, 28 Aug) and their c_vsol (every token must have one)
  graduates_aug.parquet  graduations of those tokens before 29 Aug, also those later than 24 h after creation: they
                         do not change the label but count in the creator and name history (batch/features.py)
  trades/<HF name>.parquet  the trade files, unchanged (with hf_row)
  data_gaps.csv          stream gaps that start before 29 Aug
  ref_tokens.parquet     with --ref: the graph repo's label table for the same tokens, for batch/compare_ref.py
Every output is checked to hold no timestamp at or after 11 Sep (final test days never reach HDFS or ES).

python batch/prepare_pilot_input.py --src <graph repo>/data/processed --quote <create_cols.parquet> \
    --out data/pilot [--ref <graph repo>/data/processed/dev/tokens.parquet]
"""
import argparse
import shutil
from datetime import datetime, timezone
from pathlib import Path

import duckdb

ep = lambda d: int(datetime.fromisoformat(d).replace(tzinfo=timezone.utc).timestamp())
START, END, GAPS_END = ep("2026-08-10"), ep("2026-08-28"), ep("2026-08-29")
LOCK = ep("2026-09-11")

ap = argparse.ArgumentParser()
ap.add_argument("--src", required=True)
ap.add_argument("--trades", default="trades_t4")
ap.add_argument("--quote", required=True)
ap.add_argument("--out", default="data/pilot")
ap.add_argument("--ref", help="graph repo label table (tokens.parquet) for batch/compare_ref.py")
a = ap.parse_args()
src, out = Path(a.src), Path(a.out)
q = lambda p: Path(p).as_posix()
if (out / "trades").exists():
    shutil.rmtree(out / "trades")
(out / "trades").mkdir(parents=True)
con = duckdb.connect()
con.execute("SET TimeZone='UTC'")

con.execute(f"""COPY (SELECT c.*, z.c_vsol FROM '{q(src / 'creates.parquet')}' c LEFT JOIN '{q(a.quote)}' z USING (mint)
                     WHERE c.created_ts >= {START} AND c.created_ts < {END})
                TO '{q(out / 'creates_aug.parquet')}' (FORMAT parquet)""")
n_null = con.execute(f"SELECT count(*) FROM '{q(out / 'creates_aug.parquet')}' WHERE c_vsol IS NULL").fetchone()[0]
assert n_null == 0, f"{n_null} tokens without c_vsol in {a.quote}"
con.execute(f"""COPY (SELECT g.* FROM '{q(src / 'graduates.parquet')}' g JOIN '{q(out / 'creates_aug.parquet')}' c
                     USING (mint) WHERE g.graduated_ts < {GAPS_END})
                TO '{q(out / 'graduates_aug.parquet')}' (FORMAT parquet)""")
files = sorted((src / a.trades).glob("trade_*.parquet"))
for f in files:
    shutil.copy2(f, out / "trades" / f.name)
con.execute(f"""COPY (SELECT * FROM read_csv_auto('{q(src / 'data_gaps.csv')}') WHERE gap_start < {GAPS_END})
                TO '{q(out / 'data_gaps.csv')}' (HEADER)""")

for name, col in [("creates_aug.parquet", "created_ts"), ("graduates_aug.parquet", "graduated_ts"),
                  ("trades/*.parquet", "ts"), ("data_gaps.csv", "gap_end")]:
    n, lo, hi = con.execute(f"SELECT count(*), min({col}), max({col}) FROM '{q(out / name)}'").fetchone()
    assert hi < LOCK, (name, hi)
    print(f"{name}: {n:,} rows, {datetime.fromtimestamp(lo, timezone.utc):%Y-%m-%d %H:%M} .. "
          f"{datetime.fromtimestamp(hi, timezone.utc):%Y-%m-%d %H:%M} UTC")
n_hf = con.execute(f"SELECT count(*) FROM '{q(out / 'trades/*.parquet')}' WHERE hf_row IS NULL").fetchone()[0]
assert n_hf == 0, f"{n_hf} trades without hf_row"
print("non-SOL tokens (c_vsol != 30 SOL):",
      con.execute(f"SELECT count(*) FROM '{q(out / 'creates_aug.parquet')}' WHERE c_vsol <> 30000000000").fetchone()[0])
if a.ref:
    con.execute(f"""COPY (SELECT r.mint, r.created_ts, r.label, r.exclude, r.grad_24h, r.grad_5s, r.drained_1h,
                         r.n_trades_24h, r.n_wallets_24h, r.n_late_trades, r.n_late_wallets, r.n_trades_1h,
                         r.max_real_sol_24h, r.peak_1h, r.last_1h, r.gap1h_min, r.gaplate_min,
                         c.c_vsol <> 30000000000 AS quote_excluded,
                         r.exclude OR c.c_vsol <> 30000000000 AS exclude_a1
                         FROM '{q(a.ref)}' r JOIN '{q(out / 'creates_aug.parquet')}' c USING (mint))
                    TO '{q(out / 'ref_tokens.parquet')}' (FORMAT parquet)""")
    print("ref_tokens:", con.execute(f"SELECT count(*), sum(exclude::INT), sum(exclude_a1::INT) "
                                     f"FROM '{q(out / 'ref_tokens.parquet')}'").fetchone())
print(f"{len(files)} trade files copied from {a.trades}")
