"""Is the outcome predictable? Train on day A, test on day B, score at 0/30/60/300 s.

Label y = token survives = NOT (reserves at the end of hour 1 <= 1% of the hour-1 peak
                              OR no trade at all in hours 1-24).
Features use only data before the scoring checkpoint.
"""
import duckdb
import numpy as np
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import average_precision_score, matthews_corrcoef, roc_auc_score

A0, A1, B1 = "2026-09-11 03:13:10", "2026-09-12 03:14:05", "2026-09-13 03:14:40"
con = duckdb.connect("sig.duckdb")
con.sql("SET TimeZone = 'UTC'")
con.sql(f"""
CREATE TABLE IF NOT EXISTS cr AS SELECT DISTINCT ON (mint) mint, creator, block_time t0, token_name, symbol, uri,
  is_mayhem_mode, token_program FROM read_parquet('sample/**/create/*.parquet') ORDER BY mint, block_time;
CREATE TABLE IF NOT EXISTS gr AS SELECT mint, min(block_time) tg FROM read_parquet('sample/**/graduate/*.parquet') GROUP BY mint;
CREATE TABLE IF NOT EXISTS tok AS SELECT * FROM cr WHERE t0 >= '{A0}' AND t0 < '{B1}';
CREATE TABLE IF NOT EXISTS tr AS SELECT t.mint, t.block_time, t.trade_user, t.ix_name<>'sell' AS buy, t.sol_amount/1e9 sol,
  t.real_sol_reserves/1e9 rsol, epoch(t.block_time - k.t0) dt, (t.trade_user = k.creator) is_dev
  FROM read_parquet('sample/**/trade/*.parquet') t JOIN tok k USING (mint)
  WHERE t.block_time >= k.t0 AND t.block_time <= k.t0 + INTERVAL 1 DAY;
-- label
CREATE TABLE IF NOT EXISTS lab AS SELECT k.mint,
  max(rsol) FILTER (WHERE dt<=3600) peak1h,
  arg_max(rsol, block_time) FILTER (WHERE dt<=3600) end1h,
  count(*) FILTER (WHERE dt>3600) n_after
  FROM tok k LEFT JOIN tr USING (mint) GROUP BY k.mint;
CREATE TABLE IF NOT EXISTS y AS SELECT mint,
  NOT ((coalesce(peak1h,0)>0 AND end1h <= 0.01*peak1h) OR coalesce(n_after,0)=0) AS surv FROM lab;
-- creator history (before t0 only)
CREATE TABLE IF NOT EXISTS hist AS SELECT k.mint,
  count(c.mint) FILTER (WHERE c.t0 >= k.t0 - INTERVAL 1 DAY) dev_tok_24h,
  count(c.mint) dev_tok_all,
  count(g.mint) FILTER (WHERE g.tg < k.t0) dev_grad_all
  FROM tok k LEFT JOIN cr c ON c.creator = k.creator AND c.t0 < k.t0
  LEFT JOIN gr g ON g.mint = c.mint GROUP BY k.mint;
CREATE TABLE IF NOT EXISTS copy AS SELECT k.mint,
  count(c.mint) FILTER (WHERE lower(c.token_name)=lower(k.token_name)) name_copies_24h,
  count(c.mint) FILTER (WHERE lower(c.symbol)=lower(k.symbol)) sym_copies_24h
  FROM tok k LEFT JOIN cr c ON c.t0 < k.t0 AND c.t0 >= k.t0 - INTERVAL 1 DAY
   AND (lower(c.token_name)=lower(k.token_name) OR lower(c.symbol)=lower(k.symbol)) GROUP BY k.mint;
""")


def feats(c):
    return con.sql(f"""
    SELECT k.mint, k.t0 >= '{A1}' AS is_test, y.surv,
      h.dev_tok_24h, h.dev_tok_all, h.dev_grad_all, cp.name_copies_24h, cp.sym_copies_24h,
      length(k.token_name) name_len, length(k.symbol) sym_len,
      (k.uri LIKE '%ipfs.io%')::INT uri_ipfs, k.is_mayhem_mode::INT mayhem,
      (k.token_program LIKE 'TokenzQd%')::INT t2022, hour(k.t0) hr,
      count(t.dt) n, count(t.dt) FILTER (WHERE t.buy) nb, count(t.dt) FILTER (WHERE NOT t.buy) ns,
      count(DISTINCT t.trade_user) users,
      coalesce(sum(t.sol) FILTER (WHERE t.buy),0) buy_sol, coalesce(sum(t.sol) FILTER (WHERE NOT t.buy),0) sell_sol,
      coalesce(sum(t.sol) FILTER (WHERE t.buy AND t.is_dev),0) dev_buy_sol,
      coalesce(sum(t.sol) FILTER (WHERE NOT t.buy AND t.is_dev),0) dev_sell_sol,
      coalesce(bool_or(NOT t.buy AND t.is_dev),false)::INT dev_sold,
      coalesce(max(t.rsol),0) max_rsol, coalesce(arg_max(t.rsol, t.block_time),0) last_rsol,
      coalesce(min(t.dt) FILTER (WHERE NOT t.is_dev), {c}+1) first_other_dt
    FROM tok k JOIN y USING (mint) JOIN hist h USING (mint) JOIN copy cp USING (mint)
    LEFT JOIN tr t ON t.mint = k.mint AND t.dt <= {c}
    GROUP BY ALL""").df()


print("tokens A/B, survival rate:")
print(con.sql(f"SELECT t0 >= '{A1}' test, count(*) n, round(avg(surv::INT)*100,1) pct_surv FROM tok JOIN y USING (mint) GROUP BY 1 ORDER BY 1"))
for c in [0, 30, 60, 300]:
    df = feats(c)
    X = df.drop(columns=["mint", "is_test", "surv"]).astype(float).values
    y = df["surv"].astype(int).values
    tr, te = ~df["is_test"].values, df["is_test"].values
    m = HistGradientBoostingClassifier(max_iter=300, learning_rate=0.05, random_state=0).fit(X[tr], y[tr])
    p_tr, p_te = m.predict_proba(X[tr])[:, 1], m.predict_proba(X[te])[:, 1]
    ths = np.quantile(p_tr, np.linspace(0.5, 0.99, 50))
    th = max(ths, key=lambda t: matthews_corrcoef(y[tr], p_tr >= t))
    k = max(1, int(0.01 * te.sum()))
    top = np.argsort(-p_te)[:k]
    # floor rule: survives if the creator has not sold and did not create >= 10 tokens in the past 24 h
    rule = (df["dev_sold"].values == 0) & (df["dev_tok_24h"].values < 10)
    print(f"c={c:>3}s  PR-AUC={average_precision_score(y[te], p_te):.3f} (base rate {y[te].mean():.3f})"
          f"  ROC-AUC={roc_auc_score(y[te], p_te):.3f}  MCC={matthews_corrcoef(y[te], p_te >= th):.3f}"
          f"  prec@top1%={y[te][top].mean():.3f}"
          f"  | rule: MCC={matthews_corrcoef(y[te], rule[te]):.3f} prec={y[te][rule[te]].mean():.3f} cover={rule[te].mean():.3f}")
