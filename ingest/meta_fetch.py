"""Fetch Pump.fun token metadata through several IPFS gateways, with retries.

Used by ingest/collect_stream.py (fetch_one) and by checks/meta_check_old.py and checks/meta_throughput.py
(fetch_all).

On 2026-12-10, ipfs.io, dweb.link, w3s.link and nftstorage.link returned 429 ("switching to a service
worker gateway only"), so URIs pointing to ipfs.io are rewritten to another gateway.
"""
import asyncio
import json
import re
import time

import aiohttp

GATEWAYS = ["https://pump.mypinata.cloud/ipfs/", "https://ipfs.filebase.io/ipfs/", "https://4everland.io/ipfs/"]
CID_RE = re.compile(r"/ipfs/([A-Za-z0-9]{46,})")
DEAD_HOSTS = ("ipfs.io", "dweb.link", "w3s.link", "nftstorage.link", "cloudflare-ipfs.com", "cf-ipfs.com")
UA = {"User-Agent": "Mozilla/5.0 (rugpull-research)"}


def candidates(uri):
    """URLs to try, in order."""
    out = []
    m = CID_RE.search(uri or "")
    host = re.sub(r"^https?://([^/]+)/.*$", r"\1", uri or "")
    # Anyone can write anything in uri: data: URIs and plain text are not fetched.
    if uri and uri.startswith(("http://", "https://")) and not host.endswith(DEAD_HOSTS):
        out.append(uri)                       # custom host (j7tracker, uxento...) or a gateway that still works
    if m:
        out += [g + m.group(1) for g in GATEWAYS if not uri.startswith(g)]
    return out


async def get(session, url, want_json, timeout=15):
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=timeout), headers=UA,
                               allow_redirects=True) as r:
            if r.status != 200:
                return None, f"http {r.status}"
            if want_json:
                txt = await r.text(errors="replace")
                return json.loads(txt), None
            await r.content.read(2048)        # only need to know the image is still reachable
            return {"content_type": r.headers.get("Content-Type", "")}, None
    except Exception as e:
        return None, type(e).__name__


async def fetch_one(session, uri, want_json=True, tries=2):
    errors = []
    t0 = time.time()
    for url in candidates(uri):
        for k in range(tries):
            data, err = await get(session, url, want_json)
            if data is not None:
                return {"ok": True, "url": url, "data": data, "secs": round(time.time() - t0, 2),
                        "attempts": len(errors) + 1}
            errors.append(f"{url.split('/')[2]}:{err}")
            if k + 1 < tries:
                await asyncio.sleep(1.5 * (k + 1))
    return {"ok": False, "errors": errors[-6:], "secs": round(time.time() - t0, 2), "attempts": len(errors)}


async def fetch_all(uris, want_json=True, concurrency=12):
    sem = asyncio.Semaphore(concurrency)
    async with aiohttp.ClientSession() as session:
        async def run(u):
            async with sem:
                return await fetch_one(session, u, want_json)
        return await asyncio.gather(*[run(u) for u in uris])
