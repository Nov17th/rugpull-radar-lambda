"""Count rows, size and time span of each table of Slinky21/Pumpfun_v2_dataset from Parquet footers only.

python checks/dataset_inventory.py create,trade,graduate
"""
import collections
import json
import sys
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import pyarrow.parquet as pq
from huggingface_hub import HfFileSystem

REPO = "datasets/Slinky21/Pumpfun_v2_dataset"
API = "https://huggingface.co/api/datasets/Slinky21/Pumpfun_v2_dataset?blobs=true"

fs = HfFileSystem()
listing = json.load(urllib.request.urlopen(API, timeout=60))
files = [(s["rfilename"], s.get("size") or 0) for s in listing["siblings"] if s["rfilename"].endswith(".parquet")]
kinds = (sys.argv[1] if len(sys.argv) > 1 else "swap,trade,txmeta,create,graduate,program,transfer").split(",")
selected = [(f, size) for f, size in files if f.split("/")[-2] in kinds]


def info(item):
    """Table, file, size, rows and block_time range from the row-group statistics of one file."""
    f, size = item
    kind = f.split("/")[-2]
    try:
        with fs.open(f"{REPO}/{f}", "rb") as fh:
            pf = pq.ParquetFile(fh)
            meta = pf.metadata
            idx = pf.schema_arrow.get_field_index("block_time")
            lo = hi = None
            for i in range(meta.num_row_groups):
                stats = meta.row_group(i).column(idx).statistics
                if stats and stats.has_min_max:
                    lo = stats.min if lo is None else min(lo, stats.min)
                    hi = stats.max if hi is None else max(hi, stats.max)
            return kind, f, size, meta.num_rows, str(lo)[:19], str(hi)[:19]
    except Exception as e:
        return kind, f, size, -1, str(e)[:60], ""


with ThreadPoolExecutor(16) as ex:
    res = list(ex.map(info, selected))
with open(f"footers_{'_'.join(kinds)}.json", "w") as out:
    json.dump(res, out)

agg = collections.defaultdict(lambda: [0, 0, None, None, set()])
for kind, f, size, n, lo, hi in res:
    a = agg[kind]
    a[0] += max(n, 0)
    a[1] += size
    if n >= 0 and lo and lo != "None":
        a[2] = lo if a[2] is None else min(a[2], lo)
        a[3] = hi if a[3] is None else max(a[3], hi)
        a[4].update((lo[:10], hi[:10]))
for kind, (rows, size, lo, hi, days) in agg.items():
    print(f"{kind}: rows={rows:,} size={size / 1e9:.1f} GB range={lo} -> {hi} distinct_days_touched={len(days)}")
print("errors:", [r for r in res if r[3] < 0][:3])
