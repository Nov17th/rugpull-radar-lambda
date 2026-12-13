# ingest

- `collect_stream.py`: live producer. Subscribes to Solana RPC logs for the Pump.fun program, decodes `CreateEvent` and `TradeEvent`, fetches token metadata, writes hourly JSONL files and, with `--kafka`, sends events to Kafka.
- `meta_fetch.py`: fetches token metadata through several IPFS gateways with retries.

```bash
pip install websockets aiohttp aiokafka

# 5-minute test, files only
python ingest/collect_stream.py --out data_stream --seconds 300

# also send to Kafka topics pump.create, pump.trade, pump.meta
python ingest/collect_stream.py --out data_stream --kafka localhost:9092
```

Main options: `--rpc` (WebSocket URL, repeat to add fallbacks), `--seconds` (run time), `--kafka` (bootstrap servers), `--report-every` (seconds between status lines), `--meta-grace` (seconds to keep retrying metadata after the stream stops).

Output: `create/`, `trade/` and `meta/` folders of hourly JSONL files, `gaps.jsonl` for disconnections, and `summary.json`. The producer reconnects on its own and records every gap.
