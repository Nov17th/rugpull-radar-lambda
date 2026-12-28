"""Mutation check: inject one bug at a time into the code and confirm the tests catch it.

For each mutation: replace one exact snippet (it must occur exactly once), run the given test module, record
whether it failed, and restore the file (also on error). Prints a table "bug -> caught?".
Run in the Spark image: bash tests/run_tests.sh is not used; run
  MSYS_NO_PATHCONV=1 docker run ... python3 tests/mutation_check.py   (see tests/README.md)
"""
import pathlib
import subprocess
import sys

M = [  # (description, file, old, new, test module)
    ("order ties by ts/wallet (old pilot order), not source position", "batch/core.py",
     '"src_file", "src_row")\n', '"ts", "wallet", "real_sol")\n', "tests.test_order"),
    ("tx_index NULL not sorted last", "batch/core.py",
     'F.coalesce("tx_index", F.lit(BIG_TXI)).alias("txi")', 'F.coalesce("tx_index", F.lit(-1)).alias("txi")',
     "tests.test_order"),
    ("duplicate keeps the last copy instead of the first", "batch/core.py",
     'first = F.min(F.struct(', 'first = F.max(F.struct(', "tests.test_order"),
    ("tail file: ignore its stored src_file/src_row", "batch/core.py",
     'if "src_file" in df.columns:', 'if False:', "tests.test_order"),
    ("raw trades read with mergeSchema instead of the explicit schema", "batch/core.py",
     'return with_source(spark.read.schema(RAW_TRADE_DDL).parquet(path))',
     'return with_source(spark.read.option("mergeSchema", "true").parquet(path))', "tests.test_order"),
    ("drain: < 1% instead of <= 1%", "batch/core.py",
     '(F.col("last_1h") <= cfg.DRAIN_FRAC', '(F.col("last_1h") < cfg.DRAIN_FRAC', "tests.test_labels"),
    ("hour 1 = [0, 3600) instead of [0, 3600]", "batch/core.py",
     'between(0, cfg.DRAIN_WINDOW_S)', 'between(0, cfg.DRAIN_WINDOW_S - 1)', "tests.test_labels"),
    ("late trades of the creator counted", "batch/core.py",
     '& (F.col("wallet") != F.col("creator"))', '', "tests.test_labels"),
    ("late wallets > 3 instead of >= 3", "batch/core.py",
     '(F.col("n_late_wallets") >= cfg.LATE_MIN_WALLETS)', '(F.col("n_late_wallets") > cfg.LATE_MIN_WALLETS)',
     "tests.test_labels"),
    ("no 0.1 SOL survival floor", "batch/core.py",
     '& (F.col("max_real_sol_24h") >= cfg.SURV_MIN_SOL)', '', "tests.test_labels"),
    ("grad_5s: < 5 s instead of <= 5 s", "batch/core.py",
     '<= cfg.SELF_GRAD_S', '< cfg.SELF_GRAD_S', "tests.test_labels"),
    ("end of data: window may end 1 s after the data", "batch/core.py",
     '(F.col("created_ts") + cfg.LABEL_HORIZON_S > F.lit(cover_end))',
     '(F.col("created_ts") + cfg.LABEL_HORIZON_S - 1 > F.lit(cover_end))', "tests.test_labels"),
    ("trade gaps from > 5 min instead of >= 5 min", "batch/core.py",
     '(F.col("dur_s") >= cfg.GAP_TRADE_MIN_S)', '(F.col("dur_s") > cfg.GAP_TRADE_MIN_S)', "tests.test_labels"),
    ("hour-1 gap rule dropped", "batch/core.py",
     '| (F.col("gap1h_min") > 0)', '', "tests.test_labels"),
    ("late gap rule > 60 min instead of >= 60", "batch/core.py",
     '(F.col("gaplate_min") >= cfg.GAPLATE_MAX_MIN)', '(F.col("gaplate_min") > cfg.GAPLATE_MAX_MIN)', "tests.test_labels"),
    ("create gaps counted as trade gaps", "batch/core.py",
     '(F.col("kind") == "trade") & (F.col("dur_s")', '(F.col("kind") != "x") & (F.col("dur_s")',
     "tests.test_labels"),
    ("creator history counts tokens of the same second", "batch/core.py",
     '(F.col("p_created") < F.col("created_ts"))', '(F.col("p_created") <= F.col("created_ts"))',
     "tests.test_labels"),
    ("creator history without the 5-day window", "batch/core.py",
     '& (F.col("p_created") >= F.col("created_ts") - cfg.LOOKBACK_S)', '', "tests.test_labels"),
    ("creator history uses outcomes not yet known", "batch/core.py",
     'known = (F.col("p_outcome") < F.col("created_ts")) & ~F.col("p_exclude")', 'known = ~F.col("p_exclude")',
     "tests.test_labels"),
    ("creator history counts excluded tokens", "batch/core.py",
     'known = (F.col("p_outcome") < F.col("created_ts")) & ~F.col("p_exclude")',
     'known = (F.col("p_outcome") < F.col("created_ts"))', "tests.test_labels"),
    ("speed: offset_s < t instead of <= t", "batch/core.py",
     '.filter(F.col("offset_s") <= F.col("checkpoint"))', '.filter(F.col("offset_s") < F.col("checkpoint"))',
     "tests.test_speed"),
    ("speed: graduation ignored in open_t", "batch/core.py",
     '((F.col("n_complete") == 0) & (', '((F.col("n_complete") >= 0) & (', "tests.test_speed"),
    ("speed: graduation after t closes the token", "batch/core.py",
     '.filter(F.col("offset_s") <= F.col("checkpoint"))',
     '.filter((F.col("offset_s") <= F.col("checkpoint")) | (F.col("kind") == "complete"))', "tests.test_speed"),
    ("speed: watermark delay 0 (late trade dropped)", "batch/core.py",
     'x = x.withWatermark("due", watermark)', 'x = x.withWatermark("due", "0 seconds")', "tests.test_speed"),
    ("speed: curve rule dropped from open_t", "batch/core.py",
     '| (F.col("last.v") > cfg.OPEN_MIN_FRAC * F.col("real_sol_max")))', '| F.lit(True))', "tests.test_speed"),
    ("model: one model for every checkpoint", "batch/model.py",
     'jdf = m.transform(part._jdf)', 'jdf = models[min(models)].transform(part._jdf)', "tests.test_model"),
    ("model: closed tokens scored", "batch/model.py",
     'part = df.filter((F.col("checkpoint") == t) & (F.col("open_t") == 1))',
     'part = df.filter(F.col("checkpoint") == t)', "tests.test_model"),
    ("model: score = probability of class 0", "batch/model.py",
     'F.col("p")[1].alias("score")', 'F.col("p")[0].alias("score")', "tests.test_model"),
    ("serving: batch write replaces the document", "serving/es.py",
     'yield json.dumps({"update": {"_id": d["mint"]}})\n        yield json.dumps({"doc": d, "doc_as_upsert": True})',
     'yield json.dumps({"index": {"_id": d["mint"]}})\n        yield json.dumps(d)', "tests.test_serving"),
    ("serving: late lower checkpoint replaces latest score", "serving/es.py",
     'params.cp >= ctx._source.latest_checkpoint', 'true', "tests.test_serving"),
    ("config: survival floor fixed at 0.1 instead of common.config", "batch/core.py",
     '>= cfg.SURV_MIN_SOL))', '>= 0.1))', "tests.test_config"),
    ("config: open_t threshold fixed at 0.01", "batch/core.py",
     '(F.col("last.v") > cfg.OPEN_MIN_FRAC * F.col("real_sol_max"))',
     '(F.col("last.v") > 0.01 * F.col("real_sol_max"))', "tests.test_config"),
    ("config: history window fixed at 5 days", "batch/core.py",
     '>= F.col("created_ts") - cfg.LOOKBACK_S))', '>= F.col("created_ts") - 432000))', "tests.test_config"),
    ("hf_row ignored: row in the file read is the order key", "batch/core.py",
     'row = F.coalesce("hf_row", row)', 'pass', "tests.test_hf_order_quote"),
    ("non-SOL tokens not excluded", "batch/core.py",
     'F.col("exclude_base") | F.col("quote_excluded") |', 'F.col("exclude_base") |', "tests.test_hf_order_quote"),
    ("missing c_vsol column read as SOL", "batch/core.py",
     'raise ValueError("tokens need c_vsol (virtual_sol_reserves at creation) for the quote exclusion")',
     'tok = tok.withColumn("c_vsol", F.lit(cfg.SOL_VIRTUAL_RESERVE_0))', "tests.test_hf_order_quote"),
    ("null c_vsol read as 0 instead of stopping", "batch/core.py",
     'n_null = tok.filter(F.col("c_vsol").isNull()).count()',
     'n_null = 0\n    tok = tok.na.fill(0, ["c_vsol"])', "tests.test_hf_order_quote"),
    ("stream: ties not in Kafka offset order", "speed/events.py",
     'F.col("offset").alias("src_row"))', '(-F.col("offset")).alias("src_row"))', "tests.test_stream_events"),
    ("stream: trades after the last checkpoint kept by the join", "speed/events.py",
     'F.expr(f"INTERVAL {MAX_OFFSET_S} SECONDS")', 'F.expr("INTERVAL 30 SECONDS")', "tests.test_stream_events"),
    ("stream: graduation records read as trades", "speed/events.py",
     'F.when(F.col("topic") == "pump.trade", "trade").otherwise("complete")', 'F.lit("trade")',
     "tests.test_stream_events"),
    ("stream: tokens not priced in SOL kept", "speed/events.py",
     '.where(v_sol.isNull() | (F.round(v_sol * 1e9).cast("long") == SOL_VIRTUAL_RESERVE_0))',
     '', "tests.test_stream_events"),
    ("MLlib: *_ambgood history columns kept as features", "batch/gbt.py",
     ' and not c.endswith(AMB_SUFFIX)', '', "tests.test_gbt_full"),
    ("progress: join state counted as aggregation state", "speed/progress.py",
     '"join_rows": rows(lambda n: "join" in n.lower()),', '"join_rows": 0,', "tests.test_progress"),
    ("progress: only the first state operator counted", "speed/progress.py",
     'ops = p.get("stateOperators") or []', 'ops = (p.get("stateOperators") or [])[:1]', "tests.test_progress"),
    ("progress: watermark drops of one operator only", "speed/progress.py",
     '"late_dropped": sum(o.get("numRowsDroppedByWatermark", 0) for o in ops),',
     '"late_dropped": ops[0].get("numRowsDroppedByWatermark", 0) if ops else 0,', "tests.test_progress"),
    ("progress: listener emits nothing", "speed/progress.py",
     'self.emit(line(json.loads(event.progress.json)))', 'pass', "tests.test_progress"),
    ("train: round-robin repartition (depends on input order) instead of by mint", "batch/model.py",
     'df.repartition(TRAIN_PARTITIONS, "mint").sortWithinPartitions("mint")',
     'df.repartition(TRAIN_PARTITIONS).sortWithinPartitions("mint")', "tests.test_model"),
    ("train: rows not sorted within the fixed partitions", "batch/model.py",
     'df.repartition(TRAIN_PARTITIONS, "mint").sortWithinPartitions("mint")', 'df.repartition(TRAIN_PARTITIONS, "mint")',
     "tests.test_model"),
    ("train: rows without mint accepted", "batch/model.py",
     'if "mint" not in df.columns:', 'if False:', "tests.test_model"),
]
only = sys.argv[1:]
rows = []
for i, (desc, f, old, new, mod) in enumerate(M, 1):
    if only and str(i) not in only:
        continue
    p = pathlib.Path(f)
    src = p.read_text(encoding="utf-8")
    assert src.count(old) == 1, (i, desc, src.count(old))
    try:
        p.write_text(src.replace(old, new), encoding="utf-8")
        r = subprocess.run([sys.executable, "-m", "unittest", mod], capture_output=True, text=True, timeout=900)
        out = r.stderr.strip().splitlines()
        failed = [ln.split("(")[0].split(": ")[1].strip() for ln in out if ln.startswith(("FAIL:", "ERROR:"))]
        caught = r.returncode != 0
        rows.append((i, desc, mod.split(".")[-1], "YES" if caught else "NO", ", ".join(sorted(set(failed)))[:80]))
    finally:
        p.write_text(src, encoding="utf-8")
    print(f"MUT {rows[-1][0]:>2} | {rows[-1][1]} | {rows[-1][2]} | {rows[-1][3]} | {rows[-1][4]}", flush=True)
print(f"MUT caught {sum(r[3] == 'YES' for r in rows)}/{len(rows)}", flush=True)
