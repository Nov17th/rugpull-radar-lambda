# ingest

- `collect_stream.py`: live producer. Subscribes to Solana RPC logs for the Pump.fun program, decodes `CreateEvent`, `TradeEvent` and `CompleteEvent`, fetches token metadata, writes hourly JSONL files and, with `--kafka`, sends each record to Kafka.
- `meta_fetch.py`: fetches token metadata through several IPFS gateways with retries.

```bash
# 5-minute test, files only
python ingest/collect_stream.py --out test_out --seconds 300

# also send to Kafka (start it first, see compose/README.md)
python ingest/collect_stream.py --out data_stream --kafka localhost:9094
```

Main options: `--rpc` (WebSocket URL, repeat to add fallbacks; default `$SOLANA_RPC_WSS` or the public RPC), `--seconds` (run time), `--kafka` (bootstrap servers), `--report-every` (seconds between status lines), `--meta-grace` (after the stream stops, keep retrying pending metadata for at most this many seconds; default 31 minutes, `0` stops at once; the collector exits early when nothing is pending).

Press Ctrl+C at any time to stop: files are flushed and `summary.json` is written.

Output: hourly JSONL files in `create/`, `trade/`, `complete/`, `meta/` and `gaps/`, plus `summary.json`. With `--kafka`, each kind also goes to its topic: `pump.create`, `pump.trade`, `pump.complete` (graduation), `pump.meta`, `pump.gaps` (disconnections). Messages are keyed by token address.

## Records

`ts` is the on-chain timestamp of the Pump.fun event (Unix seconds). `seen_at` is when the collector received it, usually a few seconds later on the public RPC, so event time is always `ts`.

| Kind | Fields |
|---|---|
| create | `mint`, `name`, `symbol`, `uri`, `bonding_curve`, `user` (wallet that signed), `creator`, `ts`, `mayhem` (`is_mayhem_mode` on chain), `quote_mint`, `sig`, `slot`, `seen_at` |
| trade | `mint`, `user`, `is_buy`, `sol`, `token_amount`, `v_sol`, `v_tok`, `real_sol`, `real_tok`, `ts`, `quote_mint`, `quote_amount`, `real_quote`, `sig`, `slot`, `seen_at` |
| complete | `mint`, `user`, `bonding_curve`, `ts`, `quote_mint`, `sig`, `slot`, `seen_at` |
| meta | `mint`, `uri`, `ok`, `meta` (the JSON document), `attempt`, `via`, `delay_s`, `fetched_at`; `image_ok` with `--check-image`; `errors` when every attempt failed |
| gaps | `from`, `to` (Unix seconds), `rpc` |

`user` and `creator` of a create differ when a token is launched for another wallet.

A token is priced in SOL when its `quote_mint` is `11111111111111111111111111111111` (the all-zero key). Some tokens are priced in another token, such as USDC or PUMP. Their trades have `sol`, `v_sol` and `real_sol` equal to 0; the amounts are in `quote_amount` and `real_quote`, in the base units of `quote_mint`.

Metadata is fetched when a token is first seen and retried after 1, 5 and 30 minutes.

## Gaps and errors

The collector reconnects on its own. A gap runs from the last notification before a disconnect to the first one after reconnecting, or to the end of the run. Events in a gap are lost: the RPC subscription does not replay them.

Each record is written to its file first. Kafka is fed from a queue by a separate task, so a slow or stopped broker holds up neither the stream nor the files. At the end of a run the collector waits at most 30 s for the queue and 10 s for the producer to stop.

`summary.json` counts transactions, events per kind, reconnects, total gap seconds (`gap_s`), truncated transaction logs (`log_truncated`), parse errors (`parse_err`) and records that did not reach Kafka (`sink_err`).
