"""Lifecycle of one day of Pump.fun tokens (created 2026-09-11 03:13 to 2026-09-12 03:14 UTC).

Needs the sample/ folder (see checks/README.md). Each token is followed for 24 h after creation.
"""
import duckdb

A0, A1 = "2026-09-11 03:13:10", "2026-09-12 03:14:05"
con = duckdb.connect()
con.sql("SET TimeZone = 'UTC'")
con.sql(f"""
CREATE TABLE cr AS SELECT DISTINCT ON (mint) mint, creator, block_time t0
  FROM read_parquet('sample/**/create/*.parquet')
  WHERE block_time >= '{A0}' AND block_time < '{A1}' ORDER BY mint, block_time;
CREATE TABLE tr AS SELECT block_time, mint, trade_user, ix_name <> 'sell' AS buy,
  sol_amount / 1e9 sol, real_sol_reserves / 1e9 rsol
  FROM read_parquet('sample/**/trade/*.parquet')
  WHERE block_time >= '{A0}' AND block_time < TIMESTAMP '{A1}' + INTERVAL 1 DAY;
CREATE TABLE gr AS SELECT mint, min(block_time) tg FROM read_parquet('sample/**/graduate/*.parquet') GROUP BY mint;
CREATE TABLE x AS SELECT c.mint, c.creator, c.t0, t.block_time, t.trade_user, t.buy, t.sol, t.rsol,
  epoch(t.block_time - c.t0) AS dt FROM cr c JOIN tr t USING (mint) WHERE t.block_time >= c.t0;
CREATE TABLE tok AS SELECT c.mint, c.creator,
  count(x.dt) FILTER (WHERE x.dt <= 300) n5, count(DISTINCT x.trade_user) FILTER (WHERE x.dt <= 300) u5,
  count(x.dt) FILTER (WHERE x.dt <= 3600) n60,
  count(x.dt) FILTER (WHERE x.dt > 3600 AND x.dt <= 86400) n_after1h,
  max(x.rsol) FILTER (WHERE x.dt <= 3600) peak1h,
  arg_max(x.rsol, x.block_time) FILTER (WHERE x.dt <= 3600) end1h,
  bool_or(NOT x.buy AND x.trade_user = c.creator AND x.dt <= 300) dev_sell5,
  bool_or(NOT x.buy AND x.trade_user = c.creator AND x.dt <= 3600) dev_sell60,
  max(x.dt) last_dt,
  (g.tg IS NOT NULL AND epoch(g.tg - c.t0) <= 86400) grad24
FROM cr c LEFT JOIN x USING (mint) LEFT JOIN gr g USING (mint) GROUP BY c.mint, c.creator, c.t0, g.tg;
""")
cols = ["tokens", "pct_no_trade_1h", "pct_le1_trade_5m", "med_trades_5m", "p90_trades_5m",
        "med_traders_5m", "pct_dead_after_1h", "pct_drain99_1h", "pct_rug_label",
        "pct_dev_sell_5m", "pct_dev_sell_1h", "pct_grad_24h", "pct_last_trade_within_5m"]
r = con.sql("""SELECT count(*),
 round(avg((n60 = 0)::INT) * 100, 1), round(avg((n5 <= 1)::INT) * 100, 1),
 median(n5), quantile_cont(n5, 0.9), median(u5),
 round(avg((n_after1h = 0)::INT) * 100, 1),
 round(avg((peak1h > 0 AND end1h <= 0.01 * peak1h)::INT) * 100, 1),
 round(avg(((peak1h > 0 AND end1h <= 0.01 * peak1h) OR n_after1h = 0)::INT) * 100, 1),
 round(avg(coalesce(dev_sell5, false)::INT) * 100, 1), round(avg(coalesce(dev_sell60, false)::INT) * 100, 1),
 round(avg(grad24::INT) * 100, 2), round(avg((last_dt <= 300)::INT) * 100, 1)
FROM tok""").fetchall()[0]
print(dict(zip(cols, r)))
print(con.sql("""SELECT count(DISTINCT creator) creators, max(c) max_tokens_one_creator,
  sum(c) FILTER (WHERE c >= 10) tokens_by_10plus FROM (SELECT creator, count(*) c FROM cr GROUP BY creator)"""))
print(con.sql("""SELECT count(*) trades, count(DISTINCT trade_user) traders, round(sum(sol)) sol_volume
  FROM tr WHERE block_time >= '2026-09-11 03:13:10' AND block_time < '2026-09-13 03:14:40'"""))
