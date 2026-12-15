# ingest

- `collect_stream.py`: live producer. Subscribes to Solana RPC logs for the Pump.fun program, decodes `CreateEvent` and `TradeEvent`, fetches token metadata, writes hourly JSONL files and, with `--kafka`, sends events to Kafka.
- `meta_fetch.py`: fetches token metadata through several IPFS gateways with retries.

```bash
pip install websockets aiohttp aiokafka

# 5-minute test, files only
python ingest/collect_stream.py --out data_stream --seconds 300

# also send to Kafka (start it first, see compose/README.md)
python ingest/collect_stream.py --out data_stream --kafka localhost:9094
```

Main options: `--rpc` (WebSocket URL, repeat to add fallbacks), `--seconds` (run time), `--kafka` (bootstrap servers), `--report-every` (seconds between status lines), `--meta-grace` (after the stream stops, keep retrying pending metadata for at most this many seconds; default 31 minutes, `0` stops at once; the collector exits early when nothing is pending).

Press Ctrl+C at any time to stop: files are flushed and `summary.json` is written.

Output: hourly JSONL files in `create/`, `trade/`, `complete/`, `meta/` and `gaps/`, plus `summary.json`. With `--kafka`, each kind also goes to its topic: `pump.create`, `pump.trade`, `pump.complete` (graduation), `pump.meta`, `pump.gaps` (disconnections). Messages are keyed by token address. The producer reconnects on its own and records every gap.
