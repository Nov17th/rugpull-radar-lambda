"""Collect the live Pump.fun stream from Solana RPC logs: token creations, trades, graduations and metadata.

Writes hourly JSONL files under --out and, with --kafka, sends each record to its Kafka topic.
Record fields and gap rules are described in ingest/README.md.

    python ingest/collect_stream.py --out data_stream --kafka localhost:9094
"""
import argparse
import asyncio
import base64
import binascii
import glob
import hashlib
import json
import os
import re
import struct
import time
from collections import Counter

import aiohttp
import websockets

from meta_fetch import fetch_one

PUMP = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
ALPH = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
RETRY_AFTER = [0, 60, 300, 1800]          # seconds after the token is first seen


def disc(n):
    return hashlib.sha256(f"event:{n}".encode()).digest()[:8]


D_CREATE, D_TRADE, D_COMPLETE = disc("CreateEvent"), disc("TradeEvent"), disc("CompleteEvent")


def pk(b):
    n = int.from_bytes(b, "big")
    s = ""
    while n:
        n, r = divmod(n, 58)
        s = ALPH[r] + s
    return "1" * (len(b) - len(b.lstrip(b"\0"))) + s


def borsh_str(p, o):
    n = struct.unpack_from("<I", p, o)[0]
    return p[o + 4:o + 4 + n].decode("utf-8", "replace"), o + 4 + n


def parse_create(p):
    """CreateEvent: name, symbol, uri, then mint, bonding_curve, user (signer), creator, timestamp, virtual token
    and SOL reserves, real token reserves, total supply, token_program, is_mayhem_mode, is_cashback_enabled,
    quote_mint, ..."""
    name, o = borsh_str(p, 0)
    sym, o = borsh_str(p, o)
    uri, o = borsh_str(p, o)
    d = {"name": name, "symbol": sym, "uri": uri, "mint": pk(p[o:o + 32]),
         "bonding_curve": pk(p[o + 32:o + 64]), "user": pk(p[o + 64:o + 96]), "creator": pk(p[o + 96:o + 128])}
    if len(p) >= o + 136:
        d["ts"] = struct.unpack_from("<q", p, o + 128)[0]
    if len(p) >= o + 152:
        d["v_sol"] = struct.unpack_from("<Q", p, o + 144)[0] / 1e9   # virtual SOL reserves at creation
    if len(p) >= o + 234:
        d["mayhem"] = bool(p[o + 200])               # is_mayhem_mode on chain
        d["quote_mint"] = pk(p[o + 202:o + 234])
    return d


def trade_quote(p):
    """Quote fields of TradeEvent, after ix_name and the shareholders list; None if the event is shorter."""
    if len(p) < 254:
        return None
    _, o = borsh_str(p, 250)                       # ix_name
    o += 1 + 32                                    # mayhem_mode, cashback and buyback fees
    if len(p) < o + 4:
        return None
    o += 4 + 34 * struct.unpack_from("<I", p, o)[0]   # shareholders: (pubkey, u16) each
    if len(p) < o + 56:
        return None
    amount, _, real = struct.unpack_from("<QQQ", p, o + 32)
    return pk(p[o:o + 32]), amount, real


def parse_trade(p):
    """TradeEvent: mint, sol_amount, token_amount, is_buy, user, timestamp, the four curve reserves, ...,
    quote_mint, quote_amount, virtual and real quote reserves."""
    d = {"mint": pk(p[0:32]), "sol": struct.unpack_from("<Q", p, 32)[0] / 1e9,
         "token_amount": struct.unpack_from("<Q", p, 40)[0], "is_buy": bool(p[48]),
         "user": pk(p[49:81]), "ts": struct.unpack_from("<q", p, 81)[0]}
    if len(p) >= 121:
        vsol, vtok, rsol, rtok = struct.unpack_from("<QQQQ", p, 89)
        d.update(v_sol=vsol / 1e9, v_tok=vtok, real_sol=rsol / 1e9, real_tok=rtok)
    q = trade_quote(p)
    if q:
        d.update(quote_mint=q[0], quote_amount=q[1], real_quote=q[2])
    return d


def parse_complete(p):
    """CompleteEvent: user, mint, bonding_curve, timestamp, quote_mint."""
    d = {"mint": pk(p[32:64]), "user": pk(p[0:32]), "bonding_curve": pk(p[64:96])}
    if len(p) >= 104:
        d["ts"] = struct.unpack_from("<q", p, 96)[0]
    if len(p) >= 136:
        d["quote_mint"] = pk(p[104:136])
    return d


PARSERS = {D_CREATE: ("create", parse_create), D_TRADE: ("trade", parse_trade),
           D_COMPLETE: ("complete", parse_complete)}

INVOKE_RE = re.compile(r"Program (\w{32,44}) invoke \[(\d+)\]$")
EXIT_RE = re.compile(r"Program \w{32,44} (success$|failed)")


def pump_events(logs):
    """Yield (discriminator, payload) of the events that the Pump.fun program itself wrote.

    A transaction can call other programs too. An event discriminator is only a hash of the event name, so another
    program with a "TradeEvent" passes the PARSERS check, but its fields are laid out differently and decode to
    nonsense (sol, ts). The invoke and exit lines tell which program is running when a line is written."""
    stack = []
    for line in logs:
        if m := INVOKE_RE.match(line):
            stack[int(m[2]) - 1:] = [m[1]]
        elif EXIT_RE.match(line):
            del stack[-1:]
        elif line.startswith("Program data: ") and stack and stack[-1] == PUMP:
            try:
                raw = base64.b64decode(line[14:])
            except (binascii.Error, ValueError):
                continue
            if raw[:8] in PARSERS:
                yield raw[:8], raw[8:]


class Sink:
    """Write hourly JSONL files (unless out is None) and, with a Kafka producer, queue each record for Kafka.

    The file is the master copy and is written first. Kafka is fed by a separate task (send_loop), so a slow
    or stopped broker never blocks the stream; records Kafka does not get are counted in sink_err."""

    def __init__(self, out, st, producer=None, max_queue=100_000):
        self.out, self.st, self.producer, self.files = out, st, producer, {}
        self.queue = asyncio.Queue(max_queue) if producer else None
        self.sender, self.pending = None, set()     # pending: Kafka sends not yet confirmed

    def start(self):
        if self.producer:
            self.sender = asyncio.create_task(self.send_loop())

    def _fh(self, kind):
        hour = time.strftime("%Y%m%d_%H", time.gmtime())
        key = (kind, hour)
        if key not in self.files:
            for k in [k for k in self.files if k[0] == kind]:
                self.files.pop(k).close()
            os.makedirs(os.path.join(self.out, kind), exist_ok=True)
            path = os.path.join(self.out, kind, f"{hour}.jsonl")
            self.files[key] = open(path, "a", encoding="utf-8", buffering=1 << 16)
        return self.files[key]

    def put(self, kind, rec):
        line = json.dumps(rec, ensure_ascii=False)
        if self.out:
            self._fh(kind).write(line + "\n")
        if self.queue is not None:
            try:
                self.queue.put_nowait((kind, line.encode(), rec.get("mint", "").encode()))
            except asyncio.QueueFull:
                sink_error(self.st, kind, RuntimeError("Kafka queue full"))

    async def send_loop(self):
        """Move queued records to Kafka; a delivery error is counted, never raised."""
        while True:
            kind, value, key = await self.queue.get()
            try:
                fut = await self.producer.send(f"pump.{kind}", value, key=key)
                self.pending.add(fut)
                fut.add_done_callback(lambda f, kind=kind: self._done(f, kind))
            except asyncio.CancelledError:
                sink_error(self.st, kind, RuntimeError("stopped before Kafka took the record"))
                raise
            except Exception as e:
                sink_error(self.st, kind, e)
            finally:
                self.queue.task_done()

    def _done(self, fut, kind):
        # read the result even when it is no longer needed, so asyncio does not log it as unhandled
        err = RuntimeError("send cancelled") if fut.cancelled() else fut.exception()
        if fut not in self.pending:
            return                                   # already counted by close()
        self.pending.discard(fut)
        if err is not None:
            sink_error(self.st, kind, err)

    async def close(self, wait=30, stop_wait=10):
        """Flush files; give Kafka at most `wait` seconds to take what is queued, then stop the producer."""
        self.flush()
        if self.producer is None:
            return
        try:
            await asyncio.wait_for(self.queue.join(), wait)
        except asyncio.TimeoutError:
            pass
        if self.sender:
            self.sender.cancel()
            await asyncio.gather(self.sender, return_exceptions=True)
        left = self.queue.qsize()
        if left:
            self.st["sink_err"] += left
            where = "they are only in the files" if self.out else "they are lost"
            print(f"[{time.strftime('%H:%M:%S')}] Kafka did not take {left} queued record(s); {where}", flush=True)
        try:
            await asyncio.wait_for(self.producer.stop(), stop_wait)
        except asyncio.TimeoutError:
            print(f"[{time.strftime('%H:%M:%S')}] Kafka producer did not stop within {stop_wait} s", flush=True)
        if self.pending:                             # sent but never confirmed
            self.st["sink_err"] += len(self.pending)
            self.pending.clear()

    def flush(self):
        for f in self.files.values():
            f.flush()


def sink_error(st, kind, e):
    st["sink_err"] += 1
    if st["sink_err"] == 1:
        print(f"[{time.strftime('%H:%M:%S')}] cannot send {kind} record: {type(e).__name__} {e}"[:200], flush=True)


def put_safe(sink, kind, rec, st):
    """Write one record; an error is counted and reported once, and does not stop the stream."""
    try:
        sink.put(kind, rec)
    except Exception as e:
        sink_error(st, kind, e)


def last_seen(out):
    """seen_at of the last trade that an earlier run wrote under `out`, or None.

    Only the end of the newest files is read. A line cut off when the earlier run was killed is skipped."""
    for path in sorted(glob.glob(os.path.join(out, "trade", "*.jsonl")), reverse=True):
        with open(path, "rb") as f:
            f.seek(max(0, os.path.getsize(path) - (1 << 16)))
            lines = f.read().splitlines()
        for line in reversed(lines):
            try:
                return float(json.loads(line)["seen_at"])
            except (ValueError, KeyError, TypeError):
                continue
    return None


async def rpc_reader(urls, stop, sink, meta_q, st, stopped_at=None):
    """Read the stream until `stop`. stopped_at: when an earlier run last had data; the time since then is a gap too."""
    sub = {"jsonrpc": "2.0", "id": 1, "method": "logsSubscribe",
           "params": [{"mentions": [PUMP]}, {"commitment": "confirmed"}]}
    i, fails = 0, 0
    last_data, gap_from, gap_rpc = None, stopped_at, None
    while time.time() < stop:
        url = urls[i % len(urls)]
        try:
            async with websockets.connect(url, max_size=None, ping_interval=20, ping_timeout=20) as ws:
                await ws.send(json.dumps(sub))
                while time.time() < stop:
                    try:
                        msg = await asyncio.wait_for(ws.recv(), timeout=min(30, max(0.1, stop - time.time())))
                    except asyncio.TimeoutError:
                        if time.time() >= stop:
                            break                  # run time is over, not a disconnect
                        raise ConnectionError("no data for 30 s")
                    res = json.loads(msg).get("params", {}).get("result", {})
                    v, slot = res.get("value"), res.get("context", {}).get("slot")
                    if not v:
                        continue                   # subscription reply, not a notification
                    now = time.time()
                    if gap_from is not None:       # first notification after a reconnect or a restart closes the gap
                        put_safe(sink, "gaps", {"from": gap_from, "to": now, "rpc": gap_rpc}, st)
                        if last_data is not None:  # gap_s counts the gaps of this run only
                            st["gap_s"] += now - gap_from
                        gap_from = None
                    last_data, fails = now, 0
                    st["tx"] += 1
                    if v.get("err"):
                        continue
                    sig = v.get("signature")
                    logs = v.get("logs") or []
                    st["log_truncated"] += logs.count("Log truncated")
                    for head, p in pump_events(logs):
                        kind, parse = PARSERS[head]
                        try:
                            rec = parse(p)
                        except Exception:
                            st["parse_err"] += 1
                            continue
                        rec.update(sig=sig, slot=slot, seen_at=now)
                        put_safe(sink, kind, rec, st)
                        st[kind] += 1
                        if kind == "create":
                            meta_q.put_nowait((now, 0, rec))
        except Exception as e:
            st["reconnect"] += 1
            fails += 1
            if last_data is not None and gap_from is None:
                gap_from, gap_rpc = last_data, url
            print(f"[{time.strftime('%H:%M:%S')}] disconnected from {url}: {type(e).__name__} {e}"[:200], flush=True)
            i += 1
            await asyncio.sleep(max(0.0, min(2 * fails, 15, stop - time.time())))
    if gap_from is not None:                      # still disconnected when the run ended
        end = min(time.time(), stop)
        put_safe(sink, "gaps", {"from": gap_from, "to": end, "rpc": gap_rpc}, st)
        if last_data is not None:
            st["gap_s"] += end - gap_from


async def meta_worker(stream_stop, deadline, sink, meta_q, st, session, check_image):
    pending = []                                   # (due_time, attempt, rec)
    while time.time() < deadline:
        while not meta_q.empty():
            pending.append(meta_q.get_nowait())
        now = time.time()
        if now >= stream_stop and not pending:
            break                                  # stream stopped and no retries left
        due = [x for x in pending if x[0] <= now]
        if not due:
            await asyncio.sleep(0.5)
            continue
        pending = [x for x in pending if x[0] > now]

        async def one(item):
            _, k, rec = item
            r = await fetch_one(session, rec["uri"], want_json=True, tries=1)
            if r["ok"]:
                data = r["data"] if isinstance(r["data"], dict) else {"_raw": str(r["data"])[:2000]}
                out = {"mint": rec["mint"], "uri": rec["uri"], "ok": True, "attempt": k + 1,
                       "via": r["url"].split("/")[2], "delay_s": round(time.time() - rec["seen_at"], 1),
                       "fetched_at": time.time(), "meta": data}
                image = data.get("image")
                if check_image and isinstance(image, str) and image:
                    ir = await fetch_one(session, image, want_json=False, tries=1)
                    out["image_ok"] = ir["ok"]
                put_safe(sink, "meta", out, st)
                st["meta_ok"] += 1
                st["meta_ok_try"][k + 1] += 1
            elif k + 1 < len(RETRY_AFTER):
                pending.append((rec["seen_at"] + RETRY_AFTER[k + 1], k + 1, rec))
            else:
                put_safe(sink, "meta", {"mint": rec["mint"], "uri": rec["uri"], "ok": False,
                                        "errors": r.get("errors"), "fetched_at": time.time()}, st)
                st["meta_fail"] += 1

        sem = asyncio.Semaphore(16)

        async def guarded(it):
            async with sem:
                await one(it)
        await asyncio.gather(*[guarded(x) for x in due])
        st["meta_pending"] = len(pending)
    st["meta_unfinished"] = len(pending) + meta_q.qsize()


async def reporter(stop, st, sink, every, grace):
    t0 = time.time()
    while time.time() < stop:
        await asyncio.sleep(max(0.0, min(every, stop - time.time())))
        sink.flush()
        dt = time.time() - t0
        print(f"[{time.strftime('%H:%M:%S')}] {dt:.0f}s tx/s={st['tx'] / dt:.0f} trade/s={st['trade'] / dt:.1f} "
              f"create={st['create']} complete={st['complete']} meta_ok={st['meta_ok']} meta_fail={st['meta_fail']} "
              f"meta_pending={st.get('meta_pending', 0)} meta_ok_by_try={dict(st['meta_ok_try'])} "
              f"reconnects={st['reconnect']} gap_s={st['gap_s']:.0f} sink_err={st['sink_err']}", flush=True)
    if st.get("meta_pending", 0) and grace > 0:
        print(f"[{time.strftime('%H:%M:%S')}] stream stopped; retrying metadata for {st['meta_pending']} token(s) "
              f"for up to {f'{grace // 60} min' if grace >= 60 else f'{grace} s'}. "
              "Press Ctrl+C to stop now: events already sent are kept.", flush=True)


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rpc", action="append",
                    help="wss URL, can be given several times (default: $SOLANA_RPC_WSS or the public RPC)")
    ap.add_argument("--out", default="data_stream")
    ap.add_argument("--seconds", type=int, default=10 ** 9)
    ap.add_argument("--kafka", help="bootstrap servers, e.g. localhost:9094")
    ap.add_argument("--check-image", action="store_true")
    ap.add_argument("--report-every", type=int, default=60)
    ap.add_argument("--meta-grace", type=int, default=max(RETRY_AFTER) + 60,
                    help="after the stream stops, keep retrying pending metadata for at most this many seconds "
                         "(0 = stop at once)")
    a = ap.parse_args()
    urls = a.rpc or [os.environ.get("SOLANA_RPC_WSS") or "wss://api.mainnet-beta.solana.com"]
    stopped_at = last_seen(a.out)
    if stopped_at is not None:
        at = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(stopped_at))
        print(f"an earlier run wrote to {a.out} until {at} UTC; the time since then is recorded as a gap", flush=True)
    producer = None
    if a.kafka:
        from aiokafka import AIOKafkaProducer
        producer = AIOKafkaProducer(bootstrap_servers=a.kafka, linger_ms=50, compression_type="gzip")
        await producer.start()
    st = Counter(dict.fromkeys(("tx", "create", "trade", "complete", "reconnect", "gap_s", "log_truncated",
                                "parse_err", "sink_err", "meta_ok", "meta_fail"), 0))
    st["meta_ok_try"] = Counter()
    sink = Sink(a.out, st, producer)
    sink.start()
    stop = time.time() + a.seconds
    meta_q = asyncio.Queue()
    try:
        async with aiohttp.ClientSession() as session:
            await asyncio.gather(rpc_reader(urls, stop, sink, meta_q, st, stopped_at),
                                 meta_worker(stop, stop + a.meta_grace, sink, meta_q, st, session, a.check_image),
                                 reporter(stop, st, sink, a.report_every, a.meta_grace))
    finally:                                       # also runs on Ctrl+C
        await sink.close()
        os.makedirs(a.out, exist_ok=True)
        with open(os.path.join(a.out, "summary.json"), "w") as f:
            json.dump({k: (dict(v) if isinstance(v, Counter) else v) for k, v in st.items()}, f, indent=1)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("stopped by user; files flushed and summary.json written")
