"""Micro-batch progress of the streaming queries, one line per batch, to measure latency and state size.

Listener prints "PROGRESS {json}" for every micro-batch of every query in the application (summary() fields):
name, batch, ts, rows, rows_per_s (processed), trigger_ms, add_ms, join_rows / agg_rows (rows held by the
stream-stream join and by the aggregation), state_bytes, late_dropped (rows dropped by the watermark), watermark.
parse() reads them back from a driver log.

    spark.streams.addListener(progress.Listener())
"""
import json

from pyspark.sql.streaming import StreamingQueryListener

TAG = "PROGRESS "


def summary(p: dict) -> dict:
    ops = p.get("stateOperators") or []
    dur = p.get("durationMs") or {}
    rows = lambda pred: sum(o.get("numRowsTotal", 0) for o in ops if pred(o.get("operatorName", "")))
    return {"name": p.get("name"), "batch": p.get("batchId"), "ts": p.get("timestamp"),
            "rows": p.get("numInputRows", 0), "rows_per_s": p.get("processedRowsPerSecond"),
            "trigger_ms": dur.get("triggerExecution", 0), "add_ms": dur.get("addBatch", 0),
            "join_rows": rows(lambda n: "join" in n.lower()),
            "agg_rows": rows(lambda n: "join" not in n.lower()),
            "state_bytes": sum(o.get("memoryUsedBytes", 0) for o in ops),
            "late_dropped": sum(o.get("numRowsDroppedByWatermark", 0) for o in ops),
            "watermark": (p.get("eventTime") or {}).get("watermark")}


def line(p: dict) -> str:
    return TAG + json.dumps(summary(p))


def parse(lines) -> list[dict]:
    return [json.loads(x[len(TAG):]) for x in lines if x.startswith(TAG)]


class Listener(StreamingQueryListener):
    def __init__(self, emit=None):
        super().__init__()
        self.emit = emit or (lambda s: print(s, flush=True))

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        self.emit(line(json.loads(event.progress.json)))

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass
