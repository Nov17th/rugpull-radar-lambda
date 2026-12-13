"""Count rows, size and time span of each table in Slinky21/Pumpfun_v2_dataset from Parquet footers (no file download).

python3 dataset_inventory.py trade,create,graduate
"""
import json,urllib.request,collections,re,sys
from concurrent.futures import ThreadPoolExecutor
import pyarrow.parquet as pq
from huggingface_hub import HfFileSystem
fs=HfFileSystem()
repo="datasets/Slinky21/Pumpfun_v2_dataset"
d=json.load(urllib.request.urlopen("https://huggingface.co/api/datasets/Slinky21/Pumpfun_v2_dataset?blobs=true",timeout=60))
files=[(s['rfilename'],s.get('size') or 0) for s in d['siblings'] if s['rfilename'].endswith('.parquet')]
kinds=(sys.argv[1] if len(sys.argv)>1 else "swap,trade,txmeta,create,graduate,program,transfer").split(",")
sel=[(f,s) for f,s in files if f.split('/')[-2] in kinds]
def info(fs_):
    f,s=fs_
    try:
        with fs.open(f"{repo}/{f}","rb") as fh:
            pf=pq.ParquetFile(fh); m=pf.metadata
            # min/max block_time from row-group stats
            idx=pf.schema_arrow.get_field_index('block_time')
            mn=mx=None
            for i in range(m.num_row_groups):
                st=m.row_group(i).column(idx).statistics
                if st and st.has_min_max:
                    mn=st.min if mn is None else min(mn,st.min); mx=st.max if mx is None else max(mx,st.max)
            return f.split('/')[-2],f,s,m.num_rows,str(mn)[:19],str(mx)[:19]
    except Exception as e:
        return f.split('/')[-2],f,s,-1,str(e)[:60],''
with ThreadPoolExecutor(16) as ex: res=list(ex.map(info,sel))
json.dump(res,open(f"footers_{'_'.join(kinds)}.json","w"))
agg=collections.defaultdict(lambda:[0,0,None,None,set()])
for k,f,s,n,mn,mx in res:
    a=agg[k]; a[0]+=max(n,0); a[1]+=s
    if n>=0 and mn and mn!='None':
        a[2]=mn if a[2] is None else min(a[2],mn); a[3]=mx if a[3] is None else max(a[3],mx)
        a[4].add(mn[:10]); a[4].add(mx[:10])
for k,a in agg.items():
    print(f"{k}: rows={a[0]:,} size={a[1]/1e9:.1f} GB range={a[2]} -> {a[3]} distinct_days_touched={len(a[4])}")
print("errors:",[r for r in res if r[3]<0][:3])
