"""Run measurements: one JSON document per measured step (job, step, run_id, ts, seconds, rows, ...).

Every document is printed as a "BENCH {json}" line (read back from a driver log with parse()), appended to
BENCH_FILE when that variable is set, and indexed into Elasticsearch index bench-<job> with id run_id:step when
ES_URL answers, so sending a run twice does not duplicate it. Standard library only (the Spark image has no
extra packages); a missing Elasticsearch never loses the measurement.
"""
import json
import os
import socket
import time
import urllib.request
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

TAG = "BENCH "


def new_run_id(job: str) -> str:
    return f"{job}-{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"


def _to_es(doc: dict) -> None:
    url = os.environ.get("ES_URL")
    if not url:
        return
    index = "bench-" + doc["job"].replace("_", "-")
    req = urllib.request.Request(f"{url}/{index}/_doc/{doc['run_id']}:{doc['step']}", method="PUT",
                                 data=json.dumps(doc).encode(), headers={"Content-Type": "application/json"})
    try:
        urllib.request.urlopen(req, timeout=5).close()
    except Exception as e:
        print(f"[bench] not sent to Elasticsearch ({type(e).__name__}); the BENCH line above keeps it", flush=True)


def record(job: str, run_id: str, step: str, **fields) -> dict:
    doc = {"job": job, "run_id": run_id, "step": step, "host": socket.gethostname(),
           "ts": datetime.now(timezone.utc).isoformat(timespec="seconds"), **fields}
    print(TAG + json.dumps(doc), flush=True)
    if os.environ.get("BENCH_FILE"):
        with open(os.environ["BENCH_FILE"], "a") as f:
            f.write(json.dumps(doc) + "\n")
    _to_es(doc)
    return doc


@contextmanager
def timed(job: str, run_id: str, step: str, **fields):
    """with timed(...) as m: ...; m["rows"] = n  -> records the seconds and the fields set inside the block."""
    extra: dict = {}
    t0 = time.perf_counter()
    yield extra
    record(job, run_id, step, seconds=round(time.perf_counter() - t0, 3), **fields, **extra)


def parse(lines) -> list[dict]:
    return [json.loads(l[l.index(TAG) + len(TAG):]) for l in lines if TAG in l]
