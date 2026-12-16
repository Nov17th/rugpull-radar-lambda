# Feasibility checks

Single-machine scripts (DuckDB, pandas, scikit-learn) run on 2026-12-10, before the project started, to check the data, the predictive signal and the speed-layer design. They are kept for reference. The system itself is written in Spark in the other folders.

| Script | What it checks |
| --- | --- |
| `dataset_inventory.py` | Row counts, sizes and time span of each table, read from Parquet footers |
| `token_stats.py` | Lifecycle of one day of tokens |
| `signal_check.py` | First model check at 0, 30, 60 and 300 s (train on one day, test on the next) |
| `signal_check2.py` | Second check with an early version of the label in `docs/CONVENTIONS.md` (before the survival floor and gap rules), open-token evaluation, three test days |
| `make_stream_hour.py` | Prepares one hour of events and the matching batch features for `speed_proto.py` |
| `speed_proto.py` | Speed-layer prototype with `applyInPandasWithState`, compared row by row with the batch result |
| `stream_probe2.py` | New tokens seen by PumpPortal versus RPC logs; metadata fetch |
| `rpc_gap_probe.py` | Disconnects and gaps of a long `logsSubscribe` connection |
| `meta_check_old.py` | Share of old tokens whose metadata can still be fetched |
| `meta_throughput.py` | Metadata fetch throughput |

## Running

Log in with your Hugging Face token (`hf auth login`), then download the sample (about 4.4 GB) into the repository root. Run the scripts from the repository root; the `sample/` folder and all outputs they write there are git-ignored.

```bash
hf download Slinky21/Pumpfun_v2_dataset --repo-type dataset --local-dir sample \
    --include "*/create/*" --include "*/graduate/*" \
    --include "*/trade/trade_2026090[8-9]*" --include "*/trade/trade_2026091[0-5]*"

python checks/token_stats.py
python checks/signal_check.py
python checks/signal_check2.py          # optional arguments: N W (default 5 3)
python checks/make_stream_hour.py
python checks/speed_proto.py
```

The stream and metadata scripts need outbound access to Solana RPC, PumpPortal and IPFS gateways.
