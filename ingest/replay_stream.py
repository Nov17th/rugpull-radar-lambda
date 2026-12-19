"""Replay the history dataset into the live Kafka topics, in the live record format.

Reads the raw create, trade and graduate files of Slinky21/Pumpfun_v2_dataset for a time window, removes
duplicate rows as in docs/CONVENTIONS.md and sends each event at its on-chain time, scaled by --speed.
See ingest/README.md (Replay).

    python ingest/replay_stream.py --src data/hf --start 2026-08-18T12:00 --end 2026-08-18T14:00 \\
        --speed 60 --kafka localhost:9094
"""
import argparse
import asyncio
import json
import os
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from collect_stream import Sink, put_safe

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.config import REPLAY_DAYS, TEST_UNLOCK  # noqa: E402

CHUNK_S = 900   # seconds of data per query: keeps memory low and the first event quick

# Duplicates of one event share its slot, hence its block_time, so a chunk never splits them.
# Within one second, creates go before trades (a token exists before it is traded), then graduations.
EVENTS = """
WITH
cr AS (
    SELECT mint, slot, tx_index, signature, bonding_curve, creator, tx_signer, token_name, symbol, uri,
           is_mayhem_mode, virtual_sol_reserves, epoch(block_time)::BIGINT AS ts,
           parse_filename(filename, true) AS src_file, file_row_number AS src_row
    FROM read_parquet('{src}/**/create/*.parquet', filename = true, file_row_number = true)
    WHERE block_time >= to_timestamp({start}) AND block_time < to_timestamp({end})
    QUALIFY row_number() OVER (PARTITION BY mint ORDER BY slot, tx_index NULLS LAST, src_file, src_row) = 1),
tr AS (
    SELECT mint, slot, tx_index, signature, trade_user, coalesce(is_buy, false) AS is_buy, sol_amount,
           token_amount, virtual_sol_reserves, virtual_token_reserves, real_sol_reserves, real_token_reserves,
           epoch(block_time)::BIGINT AS ts, parse_filename(filename, true) AS src_file, file_row_number AS src_row
    FROM read_parquet('{src}/**/trade/*.parquet', filename = true, file_row_number = true)
    WHERE block_time >= to_timestamp({start}) AND block_time < to_timestamp({end})
    QUALIFY row_number() OVER (PARTITION BY mint, trade_user, slot, tx_index, coalesce(is_buy, false), sol_amount
                               ORDER BY src_file, src_row) = 1),
gr AS (
    SELECT mint, slot, tx_index, signature, bonding_curve, epoch(block_time)::BIGINT AS ts,
           parse_filename(filename, true) AS src_file, file_row_number AS src_row
    FROM read_parquet('{src}/**/graduate/*.parquet', filename = true, file_row_number = true)
    WHERE block_time >= to_timestamp({start}) AND block_time < to_timestamp({end})
    QUALIFY row_number() OVER (PARTITION BY mint ORDER BY slot, tx_index NULLS LAST, src_file, src_row) = 1),
ev AS (
    SELECT 'create' AS kind, ts, slot, tx_index, src_file, src_row, mint, signature AS sig, tx_signer AS "user",
           creator, bonding_curve, token_name AS name, symbol, uri, is_mayhem_mode AS mayhem,
           NULL::BOOLEAN AS is_buy, NULL::DOUBLE AS sol, NULL::BIGINT AS token_amount,
           virtual_sol_reserves / 1e9 AS v_sol, NULL::BIGINT AS v_tok, NULL::DOUBLE AS real_sol,
           NULL::BIGINT AS real_tok
    FROM cr
    UNION ALL
    SELECT 'trade', ts, slot, tx_index, src_file, src_row, mint, signature, trade_user, NULL, NULL, NULL, NULL,
           NULL, NULL, is_buy, sol_amount / 1e9, token_amount, virtual_sol_reserves / 1e9, virtual_token_reserves,
           real_sol_reserves / 1e9, real_token_reserves
    FROM tr
    UNION ALL
    SELECT 'complete', ts, slot, tx_index, src_file, src_row, mint, signature, NULL, NULL, bonding_curve, NULL,
           NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
    FROM gr)
SELECT * FROM ev
ORDER BY ts, CASE kind WHEN 'create' THEN 1 WHEN 'trade' THEN 2 ELSE 3 END,
         slot, tx_index NULLS LAST, src_file, src_row
"""


def record(r):
    """Build one record in the live collector's format. The dataset has no quote columns, so they are null."""
    base = {"mint": r["mint"], "ts": r["ts"], "quote_mint": None, "sig": r["sig"], "slot": r["slot"],
            "tx_index": r["tx_index"]}
    if r["kind"] == "create":
        base.update(name=r["name"], symbol=r["symbol"], uri=r["uri"], bonding_curve=r["bonding_curve"],
                    user=r["user"], creator=r["creator"], mayhem=r["mayhem"], v_sol=r["v_sol"])
    elif r["kind"] == "trade":
        base.update(user=r["user"], is_buy=r["is_buy"], sol=r["sol"], token_amount=r["token_amount"],
                    v_sol=r["v_sol"], v_tok=r["v_tok"], real_sol=r["real_sol"], real_tok=r["real_tok"],
                    quote_amount=None, real_quote=None)
    else:
        base.update(user=None, bonding_curve=r["bonding_curve"])
    return base


def epoch(s):
    return int(datetime.fromisoformat(s).replace(tzinfo=timezone.utc).timestamp())


def utc(t):
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M")


def check_window(start, end):
    """Before TEST_UNLOCK, replays stay inside REPLAY_DAYS (docs/CONVENTIONS.md, Replays)."""
    if end <= start:
        sys.exit("--end must be after --start")
    unlocked = time.time() >= epoch(TEST_UNLOCK)
    if not unlocked and not (epoch(REPLAY_DAYS[0]) <= start and end <= epoch(REPLAY_DAYS[1])):
        sys.exit(f"before {TEST_UNLOCK} replays must stay inside {REPLAY_DAYS[0]} .. {REPLAY_DAYS[1]} (exclusive)")


def load_gaps(con, path, start, end):
    """Known gaps that overlap the window, as (send time, record), in send order.

    The table (a CSV file, a Parquet file or a folder of Parquet files) has columns kind, gap_start and gap_end,
    in Unix seconds or timestamps. A gap is sent when the data resumes, as the live collector does, or at the
    end of the window.
    """
    if not path:
        return []
    if path.endswith(".csv"):
        reader = f"read_csv_auto('{path}')"
    elif os.path.isdir(path):
        reader = f"read_parquet('{path.rstrip('/')}/**/*.parquet')"
    else:
        reader = f"read_parquet('{path}')"
    types = {r[0]: r[1] for r in con.execute(f"DESCRIBE SELECT kind, gap_start, gap_end FROM {reader}").fetchall()}
    gs, ge = (f"epoch({c})::BIGINT" if "TIMESTAMP" in types[c] else f"{c}::BIGINT" for c in ("gap_start", "gap_end"))
    rows = con.execute(f"SELECT {gs}, {ge}, kind::VARCHAR FROM {reader} "
                       f"WHERE {ge} > {start} AND {gs} < {end} ORDER BY 2, 3").fetchall()
    return [(min(to, end), {"from": fr, "to": to, "rpc": None, "kind": kind}) for fr, to, kind in rows]


async def room(sink):
    """Wait while the Kafka queue is full: a replay may outrun the broker, and nothing should be dropped."""
    while sink.queue is not None and sink.queue.full():
        await asyncio.sleep(0.01)


class Sender:
    """Send records at their event time scaled by speed, count them and print progress."""

    def __init__(self, start, speed, sink, st, report_every):
        self.start, self.speed, self.sink, self.st, self.report_every = start, speed, sink, st, report_every
        self.wall0 = self.last_report = None       # wall0: when the first record went out
        self.sent = 0

    async def send(self, kind, ts, rec):
        st, now = self.st, time.time()
        if self.wall0 is None:
            self.wall0 = self.last_report = now
        if self.speed > 0:
            due = self.wall0 + (ts - self.start) / self.speed
            if due > now:
                await asyncio.sleep(due - now)
            else:
                st["lag_max_s"] = max(st["lag_max_s"], round(now - due, 3))
        await room(self.sink)
        if kind != "gaps":
            rec["seen_at"] = time.time()
        put_safe(self.sink, kind, rec, st)
        st[kind] += 1
        self.sent += 1
        if self.sent % 2000 == 0:                  # when nothing waits, let the Kafka task and Ctrl+C run
            await asyncio.sleep(0)
        if now - self.last_report >= self.report_every:
            self.last_report = now
            at = datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            print(f"[{time.strftime('%H:%M:%S')}] at {at} create={st['create']} trade={st['trade']}"
                  f" complete={st['complete']} gaps={st['gaps']} lag_max={st['lag_max_s']}s"
                  f" sink_err={st['sink_err']}", flush=True)


async def replay(con, src, start, end, gaps, sender):
    """Send the window's events in order, CHUNK_S seconds of data per query, with the known gaps."""
    gaps = list(gaps)
    for c0 in range(start, end, CHUNK_S):
        cur = con.execute(EVENTS.format(src=src, start=c0, end=min(c0 + CHUNK_S, end)))
        cols = [d[0] for d in cur.description]
        while rows := cur.fetchmany(20_000):
            for row in rows:
                r = dict(zip(cols, row))
                while gaps and gaps[0][0] <= r["ts"]:  # a gap goes before the events of the second it ends
                    await sender.send("gaps", *gaps.pop(0))
                await sender.send(r["kind"], r["ts"], record(r))
    for due, rec in gaps:                          # gaps that run to the end of the window
        await sender.send("gaps", due, rec)


async def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--src", required=True, help="folder with the raw files (any depth: */create, */trade, */graduate)")
    ap.add_argument("--start", default="2026-08-18T00:00", help="UTC, inclusive (default 2026-08-18T00:00)")
    ap.add_argument("--end", help="UTC, exclusive (default: one day after --start)")
    ap.add_argument("--speed", type=float, default=1.0, help="times faster than real time; 0 sends without waiting")
    ap.add_argument("--kafka", help="bootstrap servers, e.g. localhost:9094")
    ap.add_argument("--out", help="also write hourly JSONL files here")
    ap.add_argument("--gaps", help="gap table (CSV, Parquet or a Parquet folder) with kind, gap_start, gap_end")
    ap.add_argument("--report-every", type=int, default=60, help="seconds between status lines (default 60)")
    a = ap.parse_args()
    if not a.kafka and not a.out:
        sys.exit("give --kafka, --out or both")
    start = epoch(a.start)
    end = epoch(a.end) if a.end else start + 86_400
    check_window(start, end)
    src = a.src.rstrip("/")
    for kind in ("create", "trade", "graduate"):
        if not any(Path(src).glob(f"**/{kind}/*.parquet")):
            sys.exit(f"no {kind} files under {src} (see ingest/README.md, Replay)")

    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    gaps = load_gaps(con, a.gaps, start, end)

    producer = None
    if a.kafka:
        from aiokafka import AIOKafkaProducer
        producer = AIOKafkaProducer(bootstrap_servers=a.kafka, linger_ms=50, compression_type="gzip")
        await producer.start()
    st = Counter(dict.fromkeys(("create", "trade", "complete", "gaps", "sink_err", "lag_max_s"), 0))
    sink = Sink(a.out, st, producer, max_queue=2_000)   # small queue: a slow Kafka shows in lag_max_s
    sink.start()
    sender = Sender(start, a.speed, sink, st, a.report_every)
    t0 = time.time()
    try:
        await replay(con, src, start, end, gaps, sender)
    finally:                                       # also runs on Ctrl+C
        await sink.close()
        wall0 = sender.wall0 or time.time()
        summary = {"start": utc(start), "end": utc(end), "speed": a.speed, **st,
                   "load_s": round(wall0 - t0, 1), "send_s": round(time.time() - wall0, 1)}
        print(json.dumps(summary), flush=True)
        if a.out:
            os.makedirs(a.out, exist_ok=True)
            with open(os.path.join(a.out, "summary.json"), "w") as f:
                json.dump(summary, f, indent=1)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit("stopped")
