"""Run a long logsSubscribe stream and measure disconnects and gaps.

python checks/rpc_gap_probe.py --seconds 1200 --rpc wss://api.mainnet-beta.solana.com
"""
import argparse
import asyncio
import base64
import hashlib
import json
import time

import websockets

PUMP = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
D_TRADE = hashlib.sha256(b"event:TradeEvent").digest()[:8]
D_CREATE = hashlib.sha256(b"event:CreateEvent").digest()[:8]


async def run(url, seconds):
    sub = {"jsonrpc": "2.0", "id": 1, "method": "logsSubscribe",
           "params": [{"mentions": [PUMP]}, {"commitment": "confirmed"}]}
    t0 = time.time()
    stop = t0 + seconds
    st = {"tx": 0, "trades": 0, "creates": 0, "disconnects": [], "connected_s": 0.0}
    last_msg = None
    last_slot = None
    while time.time() < stop:
        conn_start = time.time()
        try:
            async with websockets.connect(url, max_size=None, ping_interval=20,
                                          open_timeout=20) as ws:
                await ws.send(json.dumps(sub))
                first = True
                while time.time() < stop:
                    try:
                        msg = await asyncio.wait_for(ws.recv(), timeout=10)
                    except asyncio.TimeoutError:
                        continue
                    now = time.time()
                    d = json.loads(msg)
                    res = d.get("params", {}).get("result", {})
                    v = res.get("value")
                    if not v:
                        continue
                    slot = res.get("context", {}).get("slot")
                    if first and last_msg is not None:
                        st["disconnects"][-1].update(
                            gap_s=round(now - last_msg, 1),
                            slot_gap=(slot - last_slot) if (slot and last_slot) else None)
                    first = False
                    last_msg, last_slot = now, slot or last_slot
                    st["tx"] += 1
                    if v.get("err"):
                        continue
                    for line in v.get("logs", []):
                        if line.startswith("Program data: "):
                            try:
                                raw = base64.b64decode(line[14:])
                            except Exception:
                                continue
                            if raw[:8] == D_TRADE:
                                st["trades"] += 1
                            elif raw[:8] == D_CREATE:
                                st["creates"] += 1
        except Exception as e:
            st["disconnects"].append({"at_s": round(time.time() - t0),
                                      "after_s": round(time.time() - conn_start),
                                      "err": f"{type(e).__name__}: {e}"[:120]})
            await asyncio.sleep(1)
        finally:
            st["connected_s"] += time.time() - conn_start
    dur = time.time() - t0
    gaps = [x.get("gap_s", 0) for x in st["disconnects"]]
    tr_rate = st["trades"] / dur
    out = {"duration_s": round(dur), "tx": st["tx"], "trades": st["trades"],
           "creates": st["creates"], "trades_per_s": round(tr_rate, 1),
           "disconnects": len(st["disconnects"]),
           "median_conn_s": sorted(x["after_s"] for x in st["disconnects"])[len(gaps) // 2] if gaps else None,
           "total_gap_s": round(sum(gaps), 1),
           "est_trades_lost": round(sum(gaps) * tr_rate),
           "est_loss_pct": round(100 * sum(gaps) / dur, 2),
           "detail": st["disconnects"][:30]}
    json.dump(out, open("rpc_gap.json", "w"), indent=1)
    print(json.dumps({k: v for k, v in out.items() if k != "detail"}))


ap = argparse.ArgumentParser()
ap.add_argument("--seconds", type=int, default=1200)
ap.add_argument("--rpc", default="wss://api.mainnet-beta.solana.com")
a = ap.parse_args()
asyncio.run(run(a.rpc, a.seconds))
