"""Prepare input for speed_proto.py (run after signal_check.py; reads sig.duckdb).

stream_hour.parquet : real create + trade events of 2026-09-12 06:00-07:06 UTC, sorted by time.
batch_truth.parquet : features at 30/60/300 s computed with DuckDB, used to check the streaming result.
"""
import duckdb

con = duckdb.connect("sig.duckdb")
con.sql("SET TimeZone = 'UTC'")
con.sql("""
COPY (
 SELECT * FROM (
  SELECT 'create' kind, mint, t0 ts, creator AS usr, creator, NULL::BOOLEAN buy, NULL::DOUBLE sol, NULL::DOUBLE rsol
  FROM cr WHERE t0 >= '2026-09-12 06:00:00' AND t0 < '2026-09-12 07:00:00'
  UNION ALL
  SELECT 'trade', t.mint, t.block_time, t.trade_user, NULL, t.ix_name <> 'sell', t.sol_amount / 1e9, t.real_sol_reserves / 1e9
  FROM read_parquet('sample/**/trade/*.parquet') t
  WHERE t.block_time >= '2026-09-12 06:00:00' AND t.block_time < '2026-09-12 07:06:00')
 ORDER BY ts) TO 'stream_hour.parquet' (FORMAT parquet)""")
con.sql("""
COPY (SELECT k.mint, c.cp, count(t.dt) n, count(t.dt) FILTER (WHERE t.buy) nb,
   coalesce(sum(t.sol) FILTER (WHERE t.buy), 0) buy_sol, coalesce(bool_or(NOT t.buy AND t.is_dev), false) dev_sold
 FROM tok k CROSS JOIN (VALUES (30), (60), (300)) c(cp) LEFT JOIN tr t ON t.mint = k.mint AND t.dt <= c.cp
 WHERE k.t0 >= '2026-09-12 06:00:00' AND k.t0 < '2026-09-12 07:00:00' GROUP BY ALL)
TO 'batch_truth.parquet' (FORMAT parquet)""")
print(con.sql("SELECT kind, count(*) FROM 'stream_hour.parquet' GROUP BY 1"))
print(con.sql("SELECT cp, count(*), sum(n) FROM 'batch_truth.parquet' GROUP BY 1 ORDER BY 1"))
