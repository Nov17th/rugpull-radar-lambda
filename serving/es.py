"""Serving index `tokens` in Elasticsearch: one document per mint (id = mint) merging the two layers.

- Batch part (batch/index_es.py): curated fields (name, creator, label, exclusion, creator history ...),
  written as partial updates with doc_as_upsert.
- Speed part (speed/stream_pilot.py): speed.s<t> = features and score at checkpoint t, plus latest_checkpoint /
  latest_score / latest_open_t from the highest checkpoint seen, written by a scripted upsert.
Partial updates on both sides: a batch rerun keeps the live scores and a stream write keeps the batch fields,
in any order. Standard library only (urllib + the _bulk API), no connector jar.
"""
import json
import urllib.request

text_kw = {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}
date_s = {"type": "date", "format": "epoch_second"}
SPEED_FIELDS = {"score": {"type": "double"}, "open_t": {"type": "byte"}, "checkpoint": {"type": "short"},
                "n_trades": {"type": "integer"}, "n_wallets": {"type": "integer"}, "buy_sol": {"type": "double"},
                "sell_sol": {"type": "double"}, "real_sol_now": {"type": "double"},
                "real_sol_max": {"type": "double"}, "due_ts": date_s,
                "processed_ms": {"type": "date", "format": "epoch_millis"}}
TOKENS_MAPPING = {
    "settings": {"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "1s"},
    "mappings": {"properties": {
        "mint": {"type": "keyword"}, "creator": {"type": "keyword"}, "tx_signer": {"type": "keyword"},
        "name": text_kw, "symbol": text_kw, "uri": {"type": "keyword", "index": False},
        "mayhem": {"type": "boolean"}, "created_ts": date_s, "graduated_ts": date_s, "outcome_ts": date_s,
        "day": {"type": "date"}, "slot": {"type": "long"}, "tx_index": {"type": "long"},
        "grad_24h": {"type": "boolean"}, "grad_5s": {"type": "boolean"}, "drained_1h": {"type": "boolean"},
        "exclude_base": {"type": "boolean"}, "exclude": {"type": "boolean"}, "quote_excluded": {"type": "boolean"},
        "c_vsol": {"type": "long"}, "label": {"type": "byte"},
        **{k: {"type": "integer"} for k in ("n_trades_24h", "n_wallets_24h", "n_late_trades", "n_late_wallets",
                                             "n_trades_1h", "cr_prev_n", "cr_prev_known", "cr_prev_surv")},
        **{k: {"type": "double"} for k in ("max_real_sol_24h", "peak_1h", "last_1h", "buy_sol_24h", "sell_sol_24h",
                                            "gap1h_min", "gaplate_min")},
        "speed": {"properties": {f"s{t}": {"properties": SPEED_FIELDS} for t in (30, 60)}},
        "latest_checkpoint": {"type": "short"}, "latest_score": {"type": "double"}, "latest_open_t": {"type": "byte"},
    }}}
SPEED_SCRIPT = """
if (ctx._source.speed == null) { ctx._source.speed = new HashMap(); }
ctx._source.speed['s' + params.cp] = params.s;
if (ctx._source.latest_checkpoint == null || params.cp >= ctx._source.latest_checkpoint) {
  ctx._source.latest_checkpoint = params.cp;
  ctx._source.latest_score = params.s.score;
  ctx._source.latest_open_t = params.s.open_t;
}
if (ctx._source.mint == null) { ctx._source.mint = params.mint; }
"""


def req(url, method, path, body=None, ctype="application/json", timeout=120):
    data = body if isinstance(body, bytes) or body is None else json.dumps(body).encode()
    r = urllib.request.Request(f"{url}{path}", data=data, method=method, headers={"Content-Type": ctype})
    with urllib.request.urlopen(r, timeout=timeout) as f:
        return json.loads(f.read() or b"{}")


def batch_actions(docs):
    """Bulk lines for batch documents (dicts with `mint`): partial update, created when missing."""
    for d in docs:
        yield json.dumps({"update": {"_id": d["mint"]}})
        yield json.dumps({"doc": d, "doc_as_upsert": True})


def speed_actions(rows):
    """Bulk lines for speed rows (dicts with mint, checkpoint, score, open_t and the features)."""
    for r in rows:
        s = {k: r.get(k) for k in SPEED_FIELDS}
        yield json.dumps({"update": {"_id": r["mint"], "retry_on_conflict": 3}})
        yield json.dumps({"scripted_upsert": True, "upsert": {},
                          "script": {"source": SPEED_SCRIPT, "lang": "painless",
                                     "params": {"cp": int(r["checkpoint"]), "s": s, "mint": r["mint"]}}})


def bulk(url, index, lines, chunk=10_000):
    """Send bulk lines in chunks; raise on any item error."""
    buf = []

    def flush():
        res = req(url, "POST", f"/{index}/_bulk", ("\n".join(buf) + "\n").encode(), "application/x-ndjson")
        if res.get("errors"):
            bad = [i for i in res["items"] if "error" in next(iter(i.values()))][:3]
            raise RuntimeError(f"bulk errors: {bad}")
    for ln in lines:
        buf.append(ln)
        if len(buf) >= chunk:
            flush()
            buf = []
    if buf:
        flush()
