"""Write raw-format input for ingest/replay_stream.py from the pilot input, for one replay window, when the
original HF files are not on the machine.

The pilot trade files keep their HF names and hf_row (row in the HF file); rows are written in hf_row order into
files of the same name, so replay_stream's order (ts, kind, slot, tx_index NULLS LAST, src_file, src_row) and its
duplicate key give the same events in the same order as the HF files for the columns the speed layer uses
(mint, ts, slot, tx_index, user, is_buy, sol, real_sol). Columns the pilot input lacks (signatures, token amounts,
token reserves, bonding curve) are filled with placeholders; virtual SOL reserves = 30 + real SOL.

python speed/synth_raw.py --start 2026-08-20T12:00 --end 2026-08-20T14:00 [--src data/pilot --out data/hf_synth]
"""
import argparse
import shutil
from datetime import datetime, timezone
from pathlib import Path

import duckdb

ep = lambda d: int(datetime.fromisoformat(d).replace(tzinfo=timezone.utc).timestamp())
ap = argparse.ArgumentParser()
ap.add_argument("--start", required=True)
ap.add_argument("--end", required=True)
ap.add_argument("--src", default="data/pilot")
ap.add_argument("--out", default="data/hf_synth")
a = ap.parse_args()
t0, t1 = ep(a.start), ep(a.end)
assert t1 < ep("2026-09-11"), "replay windows end before the locked days"
src, out = Path(a.src), Path(a.out)
if out.exists():
    shutil.rmtree(out)
for k in ("create", "trade", "graduate"):
    (out / k).mkdir(parents=True)
q = lambda p: Path(p).as_posix()
con = duckdb.connect()
con.execute("SET TimeZone='UTC'")
con.execute(f"""COPY (SELECT mint, slot, tx_index, 'sig-' || mint AS signature, 'bc-' || mint AS bonding_curve, creator,
                     tx_signer, token_name, symbol, uri, is_mayhem_mode, to_timestamp(created_ts) AS block_time
                     FROM '{q(src / 'creates_aug.parquet')}' WHERE created_ts >= {t0} AND created_ts < {t1}
                     ORDER BY created_ts, slot, tx_index)
                TO '{q(out / 'create' / 'create_synth.parquet')}' (FORMAT parquet)""")
con.execute(f"""COPY (SELECT mint, NULL::BIGINT AS slot, NULL::BIGINT AS tx_index, 'sig-g-' || mint AS signature,
                     'bc-' || mint AS bonding_curve, to_timestamp(graduated_ts) AS block_time
                     FROM '{q(src / 'graduates_aug.parquet')}' WHERE graduated_ts >= {t0} AND graduated_ts < {t1}
                     ORDER BY graduated_ts)
                TO '{q(out / 'graduate' / 'graduate_synth.parquet')}' (FORMAT parquet)""")
n = 0
for f in sorted((src / "trades").glob("trade_*.parquet")):
    lo, hi = con.execute(f"SELECT min(ts), max(ts) FROM '{q(f)}'").fetchone()
    if hi < t0 or lo >= t1:
        continue
    con.execute(f"""COPY (SELECT mint, slot, tx_index, 'sig' AS signature, wallet AS trade_user, is_buy,
                         round(sol * 1e9)::BIGINT AS sol_amount, 0::BIGINT AS token_amount,
                         round((30 + real_sol) * 1e9)::BIGINT AS virtual_sol_reserves, 0::BIGINT AS virtual_token_reserves,
                         round(real_sol * 1e9)::BIGINT AS real_sol_reserves, 0::BIGINT AS real_token_reserves,
                         to_timestamp(ts) AS block_time
                         FROM '{q(f)}' WHERE ts >= {t0} AND ts < {t1} ORDER BY hf_row)
                    TO '{q(out / 'trade' / f.name)}' (FORMAT parquet)""")
    n += 1
print({k: con.execute(f"SELECT count(*) FROM '{q(out / k)}/*.parquet'").fetchone()[0] for k in ("create", "trade", "graduate")},
      f"{n} trade files")
