"""Replay producer: sends historical creates, trades and graduations to Kafka in event-time order.

Reads the pilot input on the host (data/pilot, tokens created 10-31 Aug only) for event times in
[--start, --end), plus --tail seconds of trades after --end so tokens created near the end keep their first
minutes. Trades carry src_file/src_row (source file name and 0-based row, batch/core.py with_source); duplicates on
(mint, wallet, slot, tx_index, is_buy, sol) keep the first copy by (src_file, src_row) and a null is_buy is a sell,
as in batch/clean.py. Graduations carry created_ts and offset_s so the speed layer can close tokens.
Messages are JSON keyed by mint, on pump.create / pump.trade / pump.complete, each with `sent_ms` (wall clock when
sent) for latency. --speed 60 plays one hour of data in one minute.
Refuses any time range that touches the locked test period (11 Sep - 7 Oct).

python ingest/replay.py --start 2026-08-20T12:00 --end 2026-08-20T14:00 --speed 60
"""
import argparse
import asyncio
import glob
import json
import os
import time
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from aiokafka import AIOKafkaProducer

ep = lambda d: int(datetime.fromisoformat(d).replace(tzinfo=timezone.utc).timestamp())
LOCK = (ep("2026-09-11"), ep("2026-10-08"))
KEYS = ["mint", "wallet", "slot", "tx_index", "is_buy", "sol"]


def read_trades(path: str, lo: int, hi: int) -> list[dict]:
    """Trades of one file with lo <= ts < hi, with their source position (row groups outside the range skipped)."""
    pf = pq.ParquetFile(path)
    name = os.path.basename(path)[:-len(".parquet")]
    has_src = "src_file" in pf.schema_arrow.names
    ts_i = pf.schema_arrow.get_field_index("ts")
    out, offset = [], 0
    for g in range(pf.metadata.num_row_groups):
        md = pf.metadata.row_group(g)
        st = md.column(ts_i).statistics
        if st is None or not (st.max < lo or st.min >= hi):
            t = pf.read_row_group(g)
            if not has_src:
                t = t.append_column("src_file", pa.array([name] * t.num_rows, pa.string()))
                t = t.append_column("src_row", pa.array(range(offset, offset + t.num_rows), pa.int64()))
            t = t.filter(pc.and_(pc.greater_equal(t["ts"], lo), pc.less(t["ts"], hi)))
            out += t.to_pylist()
        offset += md.num_rows
    return out


def load(data: str, lo: int, hi: int, tail: int) -> list[tuple]:
    cr = pq.read_table(f"{data}/creates_aug.parquet",
                       filters=[("created_ts", ">=", lo), ("created_ts", "<", hi)])
    created = {r["mint"]: r["created_ts"] for r in pq.read_table(
        f"{data}/creates_aug.parquet", columns=["mint", "created_ts"],
        filters=[("created_ts", ">=", lo - 86400), ("created_ts", "<", hi)]).to_pylist()}
    gr = pq.read_table(f"{data}/graduates_aug.parquet",
                       filters=[("graduated_ts", ">=", lo), ("graduated_ts", "<", hi + tail)])
    first = {}
    for f in sorted(glob.glob(f"{data}/trades/*.parquet")):
        for r in read_trades(f, lo, hi + tail):
            r["is_buy"] = bool(r["is_buy"])
            k = tuple(r[c] for c in KEYS)
            if k not in first or (r["src_file"], r["src_row"]) < (first[k]["src_file"], first[k]["src_row"]):
                first[k] = r
    cols = KEYS + ["ts", "offset_s", "real_sol", "src_file", "src_row"]
    ev = []
    for r in cr.to_pylist():
        ev.append((r["created_ts"], 0, r["slot"] or 0, r["tx_index"] or 0, "pump.create", r["mint"],
                   {"mint": r["mint"], "creator": r["creator"], "name": r["token_name"], "symbol": r["symbol"],
                    "created_ts": r["created_ts"], "slot": r["slot"], "tx_index": r["tx_index"],
                    "mayhem": bool(r["is_mayhem_mode"])}))
    for r in first.values():
        ev.append((r["ts"], 1, r["slot"] or 0, r["tx_index"] if r["tx_index"] is not None else 2**31, "pump.trade",
                   r["mint"], {c: r[c] for c in cols}))
    n_grad = 0
    for r in gr.to_pylist():
        c = created.get(r["mint"])
        if c is None:
            continue
        n_grad += 1
        ev.append((r["graduated_ts"], 2, 0, 0, "pump.complete", r["mint"],
                   {"mint": r["mint"], "graduated_ts": r["graduated_ts"], "ts": r["graduated_ts"], "created_ts": c,
                    "offset_s": r["graduated_ts"] - c}))
    ev.sort(key=lambda e: e[:4])
    print(f"loaded {cr.num_rows:,} creates, {len(first):,} trades (de-duplicated), {n_grad:,} graduations",
          flush=True)
    return ev


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--speed", type=float, default=60)
    ap.add_argument("--tail", type=int, default=300, help="seconds of trades after --end")
    ap.add_argument("--data", default="data/pilot")
    ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094"))
    a = ap.parse_args()
    lo, hi = ep(a.start), ep(a.end)
    if hi + a.tail > LOCK[0] and lo < LOCK[1]:
        raise SystemExit("range touches the locked test period (11 Sep - 7 Oct)")
    ev = load(a.data, lo, hi, a.tail)
    prod = AIOKafkaProducer(bootstrap_servers=a.bootstrap, linger_ms=20, acks=1)
    await prod.start()
    t_wall, n, last = time.time(), 0, time.time()
    try:
        for ts, _, _, _, topic, mint, body in ev:
            due = t_wall + (ts - lo) / a.speed
            if (d := due - time.time()) > 0:
                await asyncio.sleep(d)
            body = dict(body, sent_ms=int(time.time() * 1000))
            await prod.send(topic, json.dumps(body).encode(), key=mint.encode())
            n += 1
            if time.time() - last > 10:
                print(f"sent {n:,}/{len(ev):,}, event time {datetime.fromtimestamp(ts, timezone.utc):%H:%M:%S}",
                      flush=True)
                last = time.time()
        # end-of-replay event far after the last token so the speed layer's watermark passes every open group
        end_ts = hi + a.tail + 600
        await prod.send("pump.trade", json.dumps({"mint": "__watermark__", "wallet": "-", "slot": 0, "tx_index": 0,
                                                  "is_buy": True, "sol": 0.0, "ts": end_ts, "offset_s": 0,
                                                  "real_sol": 0.0, "sent_ms": int(time.time() * 1000)}).encode(),
                        key=b"__watermark__")
        await prod.flush()
    finally:
        await prod.stop()
    print(f"REPLAY sent {n:,} messages for event time {a.start} .. {a.end} (+{a.tail}s) at x{a.speed:g} "
          f"in {time.time() - t_wall:.0f}s", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
