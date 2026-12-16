"""Longer probe: count new tokens from PumpPortal and from RPC logs, and try fetching metadata.

Writes results to probe2.json.

python checks/stream_probe2.py --seconds 600
"""
import argparse
import asyncio
import base64
import hashlib
import json
import struct
import time
import urllib.request
from collections import Counter

import websockets

PUMP = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
ALPH = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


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


def parse_create(raw):
    p = raw[8:]
    name, o = borsh_str(p, 0)
    sym, o = borsh_str(p, o)
    uri, o = borsh_str(p, o)
    mint = pk(p[o:o + 32])
    creator = pk(p[o + 96:o + 128])    # o + 64 is the signer, which can differ from the creator
    return {"name": name, "symbol": sym, "uri": uri, "mint": mint, "creator": creator}


async def portal(stop, st):
    async with websockets.connect("wss://pumpportal.fun/api/data", max_size=None) as ws:
        await ws.send(json.dumps({"method": "subscribeNewToken"}))
        while time.time() < stop:
            try:
                d = json.loads(await asyncio.wait_for(ws.recv(), timeout=5))
            except asyncio.TimeoutError:
                continue
            if "mint" in d:
                st["portal_mints"].add(d["mint"])
                st["portal_pool"][d.get("pool")] += 1


async def rpc(url, stop, st):
    sub = {"jsonrpc": "2.0", "id": 1, "method": "logsSubscribe",
           "params": [{"mentions": [PUMP]}, {"commitment": "confirmed"}]}
    while time.time() < stop:
        try:
            async with websockets.connect(url, max_size=None, ping_interval=20) as ws:
                await ws.send(json.dumps(sub))
                while time.time() < stop:
                    try:
                        msg = await asyncio.wait_for(ws.recv(), timeout=5)
                    except asyncio.TimeoutError:
                        continue
                    st["bytes"] += len(msg)
                    v = json.loads(msg).get("params", {}).get("result", {}).get("value")
                    if not v:
                        continue
                    st["tx"] += 1
                    if v.get("err"):
                        st["failed"] += 1
                        continue
                    for line in v.get("logs", []):
                        if not line.startswith("Program data: "):
                            continue
                        try:
                            raw = base64.b64decode(line[14:], validate=False)
                        except Exception:
                            st["bad_b64"] = st.get("bad_b64", 0) + 1
                            continue
                        if raw[:8] == D_TRADE:
                            st["trades"] += 1
                            st["traders"].add(pk(raw[8 + 49:8 + 81]))
                        elif raw[:8] == D_CREATE:
                            try:
                                c = parse_create(raw)
                            except Exception:
                                st["create_parse_err"] += 1
                                continue
                            st["rpc_mints"].add(c["mint"])
                            st["creators"].add(c["creator"])
                            if len(st["creates"]) < 40:
                                st["creates"].append(c)
                        elif raw[:8] == D_COMPLETE:
                            st["complete"] += 1
        except Exception as e:  # reconnect after a disconnect
            st["reconnects"].append(f"{time.time():.0f} {type(e).__name__}: {e}"[:200])
            await asyncio.sleep(2)


def fetch_meta(uri):
    try:
        req = urllib.request.Request(uri, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=10) as r:
            return json.loads(r.read().decode("utf-8", "replace"))
    except Exception as e:
        return {"_error": type(e).__name__}


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=int, default=600)
    ap.add_argument("--rpc", default="wss://api.mainnet-beta.solana.com")
    a = ap.parse_args()
    st = {"portal_mints": set(), "portal_pool": Counter(), "rpc_mints": set(),
          "creators": set(), "creates": [], "tx": 0, "failed": 0, "bytes": 0,
          "trades": 0, "traders": set(), "complete": 0, "create_parse_err": 0,
          "reconnects": []}
    t0 = time.time()
    stop = t0 + a.seconds
    res = await asyncio.gather(portal(stop, st), rpc(a.rpc, stop, st), return_exceptions=True)
    dur = time.time() - t0
    metas = [fetch_meta(c["uri"]) for c in st["creates"][:25]]
    keys = Counter(k for m in metas for k in m.keys())
    hosts = Counter(c["uri"].split("/")[2] if "//" in c["uri"] else c["uri"][:20]
                    for c in st["creates"])
    social = Counter()
    for m in metas:
        for k in ("twitter", "telegram", "website", "description", "image"):
            if m.get(k):
                social[k] += 1
    pm, rm = st["portal_mints"], st["rpc_mints"]
    out = {
        "duration_s": round(dur),
        "errors": [repr(r) for r in res if isinstance(r, Exception)],
        "portal_new": len(pm), "portal_pool": dict(st["portal_pool"]),
        "rpc_create_mints": len(rm), "both": len(pm & rm),
        "only_portal": len(pm - rm), "only_rpc": len(rm - pm),
        "creators": len(st["creators"]),
        "tx": st["tx"], "tx_failed": st["failed"], "tx_per_s": round(st["tx"] / dur, 1),
        "raw_MB_per_day": round(st["bytes"] / dur * 86400 / 1e6),
        "trades": st["trades"], "trades_per_s": round(st["trades"] / dur, 1),
        "distinct_traders": len(st["traders"]), "complete_events": st["complete"],
        "create_parse_err": st["create_parse_err"], "reconnects": st["reconnects"],
        "uri_hosts": dict(hosts.most_common(8)), "meta_keys": dict(keys),
        "meta_fields_present_of_25": dict(social),
        "meta_errors": sum(1 for m in metas if "_error" in m),
        "sample_meta": metas[:2], "sample_create": st["creates"][:2],
    }
    json.dump(out, open("probe2.json", "w"), ensure_ascii=False, indent=1, default=str)
    print(json.dumps({k: v for k, v in out.items() if k not in ("sample_meta",)},
                     ensure_ascii=False, default=str)[:3000])


asyncio.run(main())
