"""Send one end-of-replay token (create + trade, mint "__watermark__") after a replay, so the speed layer's
event-time watermark passes the last replayed tokens and their rows are emitted. The speed layer drops it.

python speed/flush_watermark.py --at 2026-08-20T14:00 [--kafka localhost:9094]
"""
import argparse
import asyncio
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from aiokafka import AIOKafkaProducer

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # run as a script from the repository root
from common.config import END_MARKER  # noqa: E402


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--at", required=True, help="end of the replayed window (UTC); the token is created 600 s later")
    ap.add_argument("--kafka", default="localhost:9094")
    a = ap.parse_args()
    ts = int(datetime.fromisoformat(a.at).replace(tzinfo=timezone.utc).timestamp()) + 600
    p = AIOKafkaProducer(bootstrap_servers=a.kafka)
    await p.start()
    try:
        base = {"mint": END_MARKER, "ts": ts, "slot": 0, "tx_index": 0, "seen_at": time.time()}
        await p.send_and_wait("pump.create", json.dumps({**base, "creator": "-"}).encode(), key=END_MARKER.encode())
        await p.send_and_wait("pump.trade", json.dumps({**base, "ts": ts + 1, "user": "-", "is_buy": True, "sol": 0.0,
                                                        "real_sol": 0.0}).encode(), key=END_MARKER.encode())
    finally:
        await p.stop()
    print(f"watermark token sent at event time {ts}")


if __name__ == "__main__":
    asyncio.run(main())
