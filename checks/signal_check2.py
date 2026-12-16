"""Second check with the revised label and evaluation.

- Train: tokens created 2026-09-08 to 09-10 (3 UTC days); test: 09-11, 09-12, 09-13, reported per day.
- Creator and duplicate-name features: cumulative counts up to the token's creation time
  (window function; tokens created at the same instant are not counted).
- "Survives" label v4: graduates within 24 h (tokens that graduate within the first 5 s, usually the
  creator buying the whole curve, are dropped from evaluation), OR (not drained in hour 1 AND at least
  N trades from at least W non-creator wallets in hours 1-24; default N=5, W=3).
  Drained = reserves at the end of hour 1 <= 1% of the hour-1 peak.
- Score at 0/30/60/300 s; evaluate on all tokens and on tokens still open at the checkpoint
  (reserves at the checkpoint > 1% of the peak so far, and not graduated before the checkpoint).
- Run: python checks/signal_check2.py [N] [W]
- The MCC threshold is chosen on out-of-fold predictions within the training set (split by day).
"""
import sys

import duckdb
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import average_precision_score, matthews_corrcoef, roc_auc_score

T0, T1, T2 = "2026-09-08", "2026-09-11", "2026-09-14"
# label: activity in hours 1-24 = at least N trades from at least W non-creator wallets
N_MIN = int(sys.argv[1]) if len(sys.argv) > 1 else 5
W_MIN = int(sys.argv[2]) if len(sys.argv) > 2 else 3
con = duckdb.connect("sig2.duckdb")
con.sql("SET TimeZone = 'UTC'")
con.sql(f"""
CREATE TABLE IF NOT EXISTS cr AS SELECT DISTINCT ON (mint) mint, creator, block_time t0, token_name, symbol, uri,
  is_mayhem_mode, token_program FROM read_parquet('sample/**/create/*.parquet') ORDER BY mint, block_time;
CREATE TABLE IF NOT EXISTS gr AS SELECT g.mint, min(g.block_time) tg, any_value(c.creator) creator
  FROM read_parquet('sample/**/graduate/*.parquet') g JOIN cr c USING (mint) GROUP BY g.mint;
CREATE TABLE IF NOT EXISTS hist AS SELECT mint,
  count(*) OVER (PARTITION BY creator ORDER BY t0 RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 1 MICROSECOND PRECEDING) dev_tok_24h,
  count(*) OVER (PARTITION BY creator ORDER BY t0 RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL 1 MICROSECOND PRECEDING) dev_tok_all,
  count(*) OVER (PARTITION BY lower(token_name) ORDER BY t0 RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 1 MICROSECOND PRECEDING) name_copies_24h,
  count(*) OVER (PARTITION BY lower(symbol) ORDER BY t0 RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 1 MICROSECOND PRECEDING) sym_copies_24h
  FROM cr;
CREATE TABLE IF NOT EXISTS tok AS SELECT c.*, h.dev_tok_24h, h.dev_tok_all, h.name_copies_24h, h.sym_copies_24h,
  (SELECT count(*) FROM gr g WHERE g.creator = c.creator AND g.tg < c.t0) dev_grad_all,
  CAST(c.t0 AS DATE) AS dday
  FROM cr c JOIN hist h USING (mint) WHERE c.t0 >= '{T0}' AND c.t0 < '{T2}';
CREATE TABLE IF NOT EXISTS tr AS SELECT t.mint, t.block_time, t.trade_user, t.ix_name <> 'sell' AS buy,
  t.sol_amount / 1e9 sol, t.real_sol_reserves / 1e9 rsol, epoch(t.block_time - k.t0) dt, (t.trade_user = k.creator) is_dev
  FROM read_parquet('sample/**/trade/*.parquet') t JOIN tok k USING (mint)
  WHERE t.block_time >= k.t0 AND t.block_time <= k.t0 + INTERVAL 1 DAY;
CREATE OR REPLACE TABLE lab AS SELECT k.mint,
  max(t.rsol) FILTER (WHERE t.dt <= 3600) peak1h,
  arg_max(t.rsol, t.block_time) FILTER (WHERE t.dt <= 3600) end1h,
  count(t.dt) FILTER (WHERE t.dt > 3600) n_after,
  count(t.dt) FILTER (WHERE t.dt > 3600 AND NOT t.is_dev) n_other,
  count(DISTINCT t.trade_user) FILTER (WHERE t.dt > 3600 AND NOT t.is_dev) w_other,
  any_value(g.tg IS NOT NULL AND epoch(g.tg - k.t0) <= 86400) grad24,
  any_value(g.tg IS NOT NULL AND epoch(g.tg - k.t0) <= 5) instant,
  any_value(epoch(g.tg - k.t0)) gsec
  FROM tok k LEFT JOIN tr t USING (mint) LEFT JOIN gr g ON g.mint = k.mint GROUP BY k.mint;
CREATE OR REPLACE TABLE y AS SELECT mint,
  (coalesce(peak1h, 0) > 0 AND end1h <= 0.01 * peak1h) drained,
  coalesce(n_after, 0) = 0 dead,
  grad24, instant, gsec,
  NOT ((coalesce(peak1h, 0) > 0 AND end1h <= 0.01 * peak1h) OR coalesce(n_after, 0) = 0) surv_v1,
  grad24 OR NOT ((coalesce(peak1h, 0) > 0 AND end1h <= 0.01 * peak1h) OR coalesce(n_after, 0) = 0) surv_v2,
  (grad24 AND NOT instant) OR NOT ((coalesce(peak1h, 0) > 0 AND end1h <= 0.01 * peak1h) OR coalesce(n_after, 0) = 0) surv_v3,
  (grad24 AND NOT instant) OR (NOT (coalesce(peak1h, 0) > 0 AND end1h <= 0.01 * peak1h)
     AND coalesce(n_other, 0) >= {N_MIN} AND coalesce(w_other, 0) >= {W_MIN}) surv
  FROM lab;
""")
print(con.sql("""SELECT dday, count(*) n, round(avg(surv_v1::INT)*100,1) surv_v1, round(avg(surv_v2::INT)*100,1) surv_v2,
  round(avg(surv_v3::INT) FILTER (WHERE NOT instant)*100,1) surv_v3,
  round(avg(surv::INT) FILTER (WHERE NOT instant)*100,1) surv_v4, sum(instant::INT) instant,
  round(avg((grad24 AND NOT instant)::INT)*100,2) grad24_organic
  FROM tok JOIN y USING (mint) GROUP BY dday ORDER BY dday"""))


def feats(c):
    return con.sql(f"""
    SELECT k.mint, k.dday, y.surv, coalesce(y.gsec <= {c}, false) grad_by_c,
      k.dev_tok_24h, k.dev_tok_all, k.dev_grad_all, k.name_copies_24h, k.sym_copies_24h,
      length(k.token_name) name_len, length(k.symbol) sym_len,
      (k.uri LIKE '%ipfs.io%')::INT uri_ipfs, k.is_mayhem_mode::INT mayhem,
      (k.token_program LIKE 'TokenzQd%')::INT t2022, hour(k.t0) hr,
      count(t.dt) n, count(t.dt) FILTER (WHERE t.buy) nb, count(t.dt) FILTER (WHERE NOT t.buy) ns,
      count(DISTINCT t.trade_user) users,
      coalesce(sum(t.sol) FILTER (WHERE t.buy), 0) buy_sol, coalesce(sum(t.sol) FILTER (WHERE NOT t.buy), 0) sell_sol,
      coalesce(sum(t.sol) FILTER (WHERE t.buy AND t.is_dev), 0) dev_buy_sol,
      coalesce(sum(t.sol) FILTER (WHERE NOT t.buy AND t.is_dev), 0) dev_sell_sol,
      coalesce(bool_or(NOT t.buy AND t.is_dev), false)::INT dev_sold,
      coalesce(max(t.rsol), 0) max_rsol, coalesce(arg_max(t.rsol, t.block_time), 0) last_rsol,
      coalesce(min(t.dt) FILTER (WHERE NOT t.is_dev), {c} + 1) first_other_dt
    FROM tok k JOIN y USING (mint) LEFT JOIN tr t ON t.mint = k.mint AND t.dt <= {c}
    WHERE NOT y.instant
    GROUP BY ALL""").df()


def oof_threshold(X, y, days):
    p = np.zeros(len(y))
    for d in np.unique(days):
        m = HistGradientBoostingClassifier(max_iter=300, learning_rate=0.05, random_state=0)
        m.fit(X[days != d], y[days != d])
        p[days == d] = m.predict_proba(X[days == d])[:, 1]
    ths = np.quantile(p, np.linspace(0.5, 0.99, 60))
    return max(ths, key=lambda t: matthews_corrcoef(y, p >= t))


rows = []
for c in [0, 30, 60, 300]:
    df = feats(c)
    df["alive"] = ~((df["max_rsol"] > 0) & (df["last_rsol"] <= 0.01 * df["max_rsol"])) & ~df["grad_by_c"].astype(bool)
    for subset in ["all", "alive"]:
        d = df if subset == "all" else df[df["alive"]]
        X = d.drop(columns=["mint", "dday", "surv", "alive", "grad_by_c"]).astype(float).values
        y = d["surv"].astype(int).values
        day = pd.to_datetime(d["dday"]).dt.strftime("%m-%d").values
        tr = day < T1[5:]
        th = oof_threshold(X[tr], y[tr], day[tr])
        m = HistGradientBoostingClassifier(max_iter=300, learning_rate=0.05, random_state=0).fit(X[tr], y[tr])
        p = m.predict_proba(X)[:, 1]
        rule = (d["dev_sold"].values == 0) & (d["dev_tok_24h"].values < 10)
        for td in sorted(set(day[~tr])):
            s = day == td
            k = max(1, int(0.01 * s.sum()))
            top = np.argsort(-p[s])[:k]
            rows.append(dict(c=c, subset=subset, day=td, n=int(s.sum()), base=y[s].mean(),
                             pr_auc=average_precision_score(y[s], p[s]),
                             pr_auc_rug=average_precision_score(1 - y[s], 1 - p[s]),
                             roc=roc_auc_score(y[s], p[s]), mcc=matthews_corrcoef(y[s], p[s] >= th),
                             prec_top1=y[s][top].mean(), rule_mcc=matthews_corrcoef(y[s], rule[s])))
res = pd.DataFrame(rows)
pd.set_option("display.width", 200)
print(res.round(3).to_string(index=False))
res.to_csv(f"signal_check2_N{N_MIN}_W{W_MIN}.csv", index=False)
agg = res.groupby(["c", "subset"]).agg(n=("n", "sum"), base=("base", "mean"), pr_auc=("pr_auc", "mean"),
                                         mcc=("mcc", "mean"), mcc_min=("mcc", "min"), mcc_max=("mcc", "max"),
                                         prec_top1=("prec_top1", "mean"), rule_mcc=("rule_mcc", "mean"))
print(agg.round(3).to_string())
