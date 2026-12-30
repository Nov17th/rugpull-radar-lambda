"""How late do live events arrive? Used to choose the watermark delay of the speed layer.

Reads the files of ingest/collect_stream.py (<dir>/{create,trade,complete}/<hour>.jsonl) in arrival order (seen_at):
  delay     seen_at - ts, from the block time to the moment the collector saw the event. Block times are whole
            seconds and seen_at is the clock of this machine, so read it as good to about a second.
  lateness  newest ts seen so far - ts, how far an event is behind the event time already reached. Spark can drop
            an event once its lateness is above the watermark delay.
Events whose ts is more than an hour from seen_at are counted and left out.

    python ingest/event_lateness.py data_stream
"""
import json
import sys
from pathlib import Path

LIMITS = (0, 1, 2, 5, 10, 20, 30, 60, 90)   # seconds


def main(folder: str) -> None:
    events, bad = [], 0
    for kind in ("create", "trade", "complete"):
        for path in sorted(Path(folder, kind).glob("*.jsonl")):
            with open(path, encoding="utf-8") as f:
                for line in f:
                    try:
                        r = json.loads(line)
                    except json.JSONDecodeError:     # last line of a run that was cut off
                        continue
                    if abs(r["seen_at"] - (r.get("ts") or 0)) > 3600:
                        bad += 1
                    else:
                        events.append((r["seen_at"], r["ts"]))
    if not events:
        sys.exit(f"no events under {folder}")
    events.sort(key=lambda e: e[0])
    newest, late = 0, []
    for _, ts in events:
        newest = max(newest, ts)
        late.append(newest - ts)
    n = len(events)
    print(f"{n:,} events in {events[-1][0] - events[0][0]:,.0f} s, {bad:,} with an impossible ts left out")
    for name, values in (("delay", sorted(seen - ts for seen, ts in events)), ("lateness", sorted(late))):
        q = "  ".join(f"p{p:g} {values[min(n - 1, int(n * p / 100))]:.1f}" for p in (50, 95, 99, 99.9))
        print(f"{name:9}(s)  {q}  max {values[-1]:.1f}")
    for s in LIMITS:
        k = sum(x > s for x in late)
        print(f"lateness > {s:2} s: {k:,} events ({k / n:.4%})")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "data_stream")
