"""Collect the live Pump.fun stream: token-creation events, buy/sell trades, and metadata fetched as soon as a token is created.

Source: Solana RPC logsSubscribe (public RPC by default; pass --rpc several times to fail over).
Writes hourly JSONL files under --out (create/, trade/, complete/, meta/, gaps/). With --kafka it also
sends events to the topics pump.create, pump.trade, pump.complete, pump.meta and pump.gaps
(requires: pip install aiokafka).

Metadata: fetched as soon as a token is seen; on failure retried after 1, 5 and 30 minutes through
3 IPFS gateways (see meta_fetch.py). ipfs.io stopped serving content directly in 2026-12, so ipfs.io
URIs are rewritten to another gateway.

Run during a work session (a few hours at a time):
    pip install websockets aiohttp
    nohup python3 collect_stream.py --out data_stream > collect.log 2>&1 &
Quick 5-minute test: python3 collect_stream.py --out test_out --seconds 300
"""
import argparse
import asyncio
import base64
import hashlib
import json
import os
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
    name, o = borsh_str(p, 0)
    sym, o = borsh_str(p, o)
    uri, o = borsh_str(p, o)
    return {"name": name, "symbol": sym, "uri": uri, "mint": pk(p[o:o + 32]),
            "bonding_curve": pk(p[o + 32:o + 64]), "creator": pk(p[o + 64:o + 96])}


def parse_trade(p):
    d = {"mint": pk(p[0:32]), "sol": struct.unpack_from("<Q", p, 32)[0] / 1e9,
         "token_amount": struct.unpack_from("<Q", p, 40)[0], "is_buy": bool(p[48]),
         "user": pk(p[49:81]), "ts": struct.unpack_from("<q", p, 81)[0]}
    if len(p) >= 121:
        vsol, vtok, rsol, rtok = struct.unpack_from("<QQQQ", p, 89)
        d.update(v_sol=vsol / 1e9, v_tok=vtok, real_sol=rsol / 1e9, real_tok=rtok)
    return d


class Sink:
    """Write hourly JSONL; optionally send to Kafka."""

    def __init__(self, out, producer=None):
        self.out, self.producer, self.files = out, producer, {}

    def _fh(self, kind):
        hour = time.strftime("%Y%m%d_%H", time.gmtime())
        key = (kind, hour)
        if key not in self.files:
            for k in [k for k in self.files if k[0] == kind]:
                self.files.pop(k).close()
            os.makedirs(os.path.join(self.out, kind), exist_ok=True)
            self.files[key] = open(os.path.join(self.out, kind, f"{hour}.jsonl"), "a", buffering=1 << 16)
        return self.files[key]

    async def put(self, kind, rec):
        line = json.dumps(rec, ensure_ascii=False)
        self._fh(kind).write(line + "\n")
        if self.producer:
            await self.producer.send(f"pump.{kind}", line.encode(), key=rec.get("mint", "").encode())

    def flush(self):
        for f in self.files.values():
            f.flush()


async def rpc_reader(urls, stop, sink, meta_q, st):
    sub = {"jsonrpc": "2.0", "id": 1, "method": "logsSubscribe",
           "params": [{"mentions": [PUMP]}, {"commitment": "confirmed"}]}
    i, last_msg = 0, None
    while time.time() < stop:
        url = urls[i % len(urls)]
        try:
            async with websockets.connect(url, max_size=None, ping_interval=20, ping_timeout=20) as ws:
                await ws.send(json.dumps(sub))
                if last_msg:
                    await sink.put("gaps", {"from": last_msg, "to": time.time(), "rpc": url})
                while time.time() < stop:
                    try:
                        msg = await asyncio.wait_for(ws.recv(), timeout=30)
                    except asyncio.TimeoutError:
                        raise ConnectionError("no data for 30 s")
                    last_msg = time.time()
                    res = json.loads(msg).get("params", {}).get("result", {})
                    v, slot = res.get("value"), res.get("context", {}).get("slot")
                    if not v:
                        continue
                    st["tx"] += 1
                    if v.get("err"):
                        continue
                    sig = v.get("signature")
                    for line in v.get("logs", []):
                        if not line.startswith("Program data: "):
                            continue
                        try:
                            raw = base64.b64decode(line[14:])
                            head, p = raw[:8], raw[8:]
                            if head == D_TRADE:
                                rec = parse_trade(p)
                                rec.update(sig=sig, slot=slot)
                                await sink.put("trade", rec)
                                st["trade"] += 1
                            elif head == D_CREATE:
                                rec = parse_create(p)
                                rec.update(sig=sig, slot=slot, seen_at=time.time())
                                await sink.put("create", rec)
                                st["create"] += 1
                                meta_q.put_nowait((rec["seen_at"], 0, rec))
                            elif head == D_COMPLETE:
                                await sink.put("complete", {"mint": pk(p[32:64]), "sig": sig, "slot": slot,
                                                            "seen_at": time.time()})
                                st["complete"] += 1
                        except Exception:
                            st["parse_err"] += 1
        except Exception as e:
            st["reconnect"] += 1
            print(f"[{time.strftime('%H:%M:%S')}] disconnected from {url}: {type(e).__name__} {e}"[:200], flush=True)
            i += 1
            await asyncio.sleep(min(2 * st["reconnect"], 15))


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
                out = {"mint": rec["mint"], "uri": rec["uri"], "ok": True, "attempt": k + 1, "via": r["url"].split("/")[2],
                       "delay_s": round(time.time() - rec["seen_at"], 1), "fetched_at": time.time(), "meta": data}
                if check_image and data.get("image"):
                    ir = await fetch_one(session, data["image"], want_json=False, tries=1)
                    out["image_ok"] = ir["ok"]
                await sink.put("meta", out)
                st["meta_ok"] += 1
                st["meta_ok_try"][k + 1] += 1
            elif k + 1 < len(RETRY_AFTER):
                pending.append((rec["seen_at"] + RETRY_AFTER[k + 1], k + 1, rec))
            else:
                await sink.put("meta", {"mint": rec["mint"], "uri": rec["uri"], "ok": False,
                                        "errors": r.get("errors"), "fetched_at": time.time()})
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
              f"reconnects={st['reconnect']}", flush=True)
    if st.get("meta_pending", 0) and grace > 0:
        print(f"[{time.strftime('%H:%M:%S')}] stream stopped; retrying metadata for {st['meta_pending']} token(s) "
              f"for up to {f'{grace // 60} min' if grace >= 60 else f'{grace} s'}. "
              "Press Ctrl+C to stop now: events already sent are kept.", flush=True)


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rpc", action="append", help="wss URL; can be given several times")
    ap.add_argument("--out", default="data_stream")
    ap.add_argument("--seconds", type=int, default=10 ** 9)
    ap.add_argument("--kafka", help="bootstrap servers, e.g. localhost:9094")
    ap.add_argument("--check-image", action="store_true")
    ap.add_argument("--report-every", type=int, default=60)
    ap.add_argument("--meta-grace", type=int, default=max(RETRY_AFTER) + 60,
                    help="after the stream stops, keep retrying pending metadata for at most this many seconds "
                         "(0 = stop at once)")
    a = ap.parse_args()
    urls = a.rpc or ["wss://api.mainnet-beta.solana.com"]
    producer = None
    if a.kafka:
        from aiokafka import AIOKafkaProducer
        producer = AIOKafkaProducer(bootstrap_servers=a.kafka, linger_ms=50, compression_type="gzip")
        await producer.start()
    sink = Sink(a.out, producer)
    st = Counter()
    st["meta_ok_try"] = Counter()
    stop = time.time() + a.seconds
    meta_q = asyncio.Queue()
    try:
        async with aiohttp.ClientSession() as session:
            await asyncio.gather(rpc_reader(urls, stop, sink, meta_q, st),
                                 meta_worker(stop, stop + a.meta_grace, sink, meta_q, st, session, a.check_image),
                                 reporter(stop, st, sink, a.report_every, a.meta_grace))
    finally:                                       # also runs on Ctrl+C
        sink.flush()
        if producer:
            await producer.stop()
        os.makedirs(a.out, exist_ok=True)
        json.dump({k: (dict(v) if isinstance(v, Counter) else v) for k, v in st.items()},
                  open(os.path.join(a.out, "summary.json"), "w"), indent=1)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("stopped by user; files flushed and summary.json written")
