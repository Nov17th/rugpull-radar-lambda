"""Create three synthetic August-22 events; optionally publish them to Kafka."""
import argparse
import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path

from aiokafka import AIOKafkaProducer

from common.config import KAFKA_BOOTSTRAP, TOPIC_COMPLETE, TOPIC_CREATE, TOPIC_TRADE


async def publish(events, bootstrap):
    async with AIOKafkaProducer(bootstrap_servers=bootstrap) as producer:
        positions = []
        for topic, payload in events:
            result = await producer.send_and_wait(
                topic, json.dumps(payload).encode(), key=payload["mint"].encode())
            positions.append({"topic": result.topic, "partition": result.partition,
                              "offset": result.offset})
        return positions


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out-dir", type=Path, required=True)
    ap.add_argument("--publish", action="store_true", help="Also send the three fake events to Kafka")
    ap.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP)
    args = ap.parse_args()
    path = args.out_dir / "input" / "events.json"
    if path.exists():
        ap.exit(1, f"Preserving {path}; choose a fresh --out-dir.\n")
    clock = datetime(2026, 8, 22, tzinfo=timezone.utc)
    mint = "tv4-synthetic-token"
    events = [
        (TOPIC_CREATE, {"mint": mint, "creator": "synthetic-creator", "slot": 1,
                        "sig": "synthetic-create", "seen_at": clock.timestamp()}),
        (TOPIC_TRADE, {"mint": mint, "user": "synthetic-buyer", "slot": 2,
                       "sig": "synthetic-trade", "ts": clock.timestamp() + 1,
                       "is_buy": True, "sol": 0.1, "real_sol": 0.1}),
        (TOPIC_COMPLETE, {"mint": mint, "slot": 3, "sig": "synthetic-complete",
                          "seen_at": clock.timestamp() + 61}),
    ]
    positions = asyncio.run(publish(events, args.bootstrap)) if args.publish else []
    envelopes = [{"topic": topic, "partition": 0, "offset": i,
                  "kafka_timestamp": clock.isoformat(), "value": json.dumps(payload)}
                 for i, (topic, payload) in enumerate(events)]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(json.dumps(row) for row in envelopes) + "\n")
    manifest = {"synthetic": True, "events": len(events), "mint": mint,
                "published": args.publish, "kafka_positions": positions}
    (args.out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
