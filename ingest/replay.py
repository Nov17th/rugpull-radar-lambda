"""Replay producer: sends historical creates, trades and graduations to Kafka in event-time order.

Reads the pilot input on the host (data/pilot, tokens created 10-31 Aug only) for event times in
[--start, --end), plus --tail seconds of trades after --end so tokens created near the end keep their first
minutes. Trades are de-duplicated on (mint, wallet, slot, tx_index, is_buy, sol) and a null is_buy is a sell,
as in batch/clean.py. Messages are JSON keyed by mint, on pump.create / pump.trade / pump.complete, each with
`sent_ms` (wall clock when sent) for latency. --speed 60 plays one hour of data in one minute.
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


def load(data: str, lo: int, hi: int, tail: int) -> list[tuple]:
    cr = pq.read_table(f"{data}/creates_aug.parquet",
                       filters=[("created_ts", ">=", lo), ("created_ts", "<", hi)])
    gr = pq.read_table(f"{data}/graduates_aug.parquet",
                       filters=[("graduated_ts", ">=", lo), ("graduated_ts", "<", hi + tail)])
    parts = [pq.read_table(f, filters=[("ts", ">=", lo), ("ts", "<", hi + tail)])
             for f in sorted(glob.glob(f"{data}/trades/*.parquet"))]
    tr = pa.concat_tables([p for p in parts if p.num_rows])
    tr = tr.set_column(tr.schema.get_field_index("is_buy"), "is_buy", pc.fill_null(tr["is_buy"], False))
    tr = tr.group_by(KEYS, use_threads=False).aggregate(
        [("ts", "min"), ("offset_s", "min"), ("real_sol", "max")]).rename_columns(
        KEYS + ["ts", "offset_s", "real_sol"])
    ev = []
    for r in cr.to_pylist():
        ev.append((r["created_ts"], 0, r["slot"] or 0, r["tx_index"] or 0, "pump.create", r["mint"],
                   {"mint": r["mint"], "creator": r["creator"], "name": r["token_name"], "symbol": r["symbol"],
                    "created_ts": r["created_ts"], "slot": r["slot"], "tx_index": r["tx_index"],
                    "mayhem": bool(r["is_mayhem_mode"])}))
    for r in tr.to_pylist():
        ev.append((r["ts"], 1, r["slot"] or 0, r["tx_index"] if r["tx_index"] is not None else 2**31, "pump.trade",
                   r["mint"], r))
    for r in gr.to_pylist():
        ev.append((r["graduated_ts"], 2, 0, 0, "pump.complete", r["mint"],
                   {"mint": r["mint"], "graduated_ts": r["graduated_ts"]}))
    ev.sort(key=lambda e: e[:4])
    print(f"loaded {cr.num_rows:,} creates, {tr.num_rows:,} trades (de-duplicated), {gr.num_rows:,} graduations",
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
