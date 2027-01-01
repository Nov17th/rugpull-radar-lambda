# ingest

- `collect_stream.py`: live producer. Subscribes to Solana RPC logs for the Pump.fun program, decodes `CreateEvent`, `TradeEvent` and `CompleteEvent`, fetches token metadata, writes hourly JSONL files and, with `--kafka`, sends each record to Kafka.
- `meta_fetch.py`: fetches token metadata through several IPFS gateways with retries.
- `replay_stream.py`: replays a window of the history dataset into the same Kafka topics, in the same record format, so the speed layer can be run on past days (see [Replay](#replay)).

```bash
# 5-minute test, files only
python ingest/collect_stream.py --out test_out --seconds 300

# also send to Kafka (start it first, see compose/README.md)
python ingest/collect_stream.py --out data_stream --kafka localhost:9094
```

Main options: `--rpc` (WebSocket URL, repeat to add fallbacks; default `$SOLANA_RPC_WSS` or the public RPC), `--seconds` (run time), `--kafka` (bootstrap servers), `--report-every` (seconds between status lines), `--meta-grace` (after the stream stops, keep retrying pending metadata for at most this many seconds; default 31 minutes, `0` stops at once; the collector exits early when nothing is pending).

Press Ctrl+C at any time to stop: files are flushed and `summary.json` is written.

Output: hourly JSONL files in `create/`, `trade/`, `complete/`, `meta/` and `gaps/`, plus `summary.json`. With `--kafka`, each kind also goes to its topic: `pump.create`, `pump.trade`, `pump.complete` (graduation), `pump.meta`, `pump.gaps` (time without data). Messages are keyed by token address.

## Records

`ts` is the on-chain timestamp of the Pump.fun event (Unix seconds). `seen_at` is when the collector received it, usually a few seconds later on the public RPC, so event time is always `ts`.

| Kind | Fields |
|---|---|
| create | `mint`, `name`, `symbol`, `uri`, `bonding_curve`, `user` (wallet that signed), `creator`, `ts`, `mayhem` (`is_mayhem_mode` on chain), `v_sol` (virtual SOL reserves at creation), `quote_mint`, `sig`, `slot`, `seen_at` |
| trade | `mint`, `user`, `is_buy`, `sol`, `token_amount`, `v_sol`, `v_tok`, `real_sol`, `real_tok`, `ts`, `quote_mint`, `quote_amount`, `real_quote`, `sig`, `slot`, `seen_at` |
| complete | `mint`, `user`, `bonding_curve`, `ts`, `quote_mint`, `sig`, `slot`, `seen_at` |
| meta | `mint`, `uri`, `ok`, `meta` (the JSON document), `attempt`, `via`, `delay_s`, `fetched_at`; `image_ok` with `--check-image`; `errors` when every attempt failed |
| gaps | `from`, `to` (Unix seconds), `rpc` (null for the time between two runs) |

`user` and `creator` of a create differ when a token is launched for another wallet.

A token is priced in SOL when its `quote_mint` is `11111111111111111111111111111111` (the all-zero key). Some tokens are priced in another token, such as USDC or PUMP. Their trades have `sol`, `v_sol` and `real_sol` equal to 0; the amounts are in `quote_amount` and `real_quote`, in the base units of `quote_mint`.

The history dataset has no `quote_mint`, so the batch layer keeps a token only when its virtual SOL reserves at creation are 30 SOL (`docs/CONVENTIONS.md`, Quote currency). Create records carry that value as `v_sol`, so the speed layer can apply the same rule.

Metadata is fetched when a token is first seen and retried after 1, 5 and 30 minutes.

## Gaps and errors

The collector reconnects on its own. A gap runs from the last notification before a disconnect to the first one after reconnecting, or to the end of the run. Events in a gap are lost: the RPC subscription does not replay them.

The time between two runs is a gap too. At the start the collector reads the last trade of the earlier run from the files under `--out`, and sends the gap with the first notification. Keep the same `--out` folder when you restart it: with a new folder it does not know about the earlier run.

Each record is written to its file first. Kafka is fed from a queue by a separate task, so a slow or stopped broker holds up neither the stream nor the files. At the end of a run the collector waits at most 30 s for the queue and 10 s for the producer to stop.

`summary.json` counts transactions, events per kind, reconnects, total gap seconds of this run (`gap_s`), truncated transaction logs (`log_truncated`), parse errors (`parse_err`) and records that did not reach Kafka (`sink_err`).

Only events written by the Pump.fun program itself are kept. Other programs called in the same transaction can write events with the same names but other fields.

`python ingest/event_lateness.py data_stream` prints how late the collected events arrived. Use it to choose the watermark delay of the speed layer.

## Replay

`replay_stream.py` reads the raw `create`, `trade` and `graduate` files of the history dataset, removes duplicate rows as in `docs/CONVENTIONS.md` (Cleaning) and sends each event at its on-chain time, scaled by `--speed`.

Before 22 Dec a replay must stay inside the development days, 15-27 Aug (`docs/CONVENTIONS.md`, Replays); the script refuses other windows. 25-26 Aug have trade gaps (`docs/DATA_GAPS.md`), so pick another day or pass `--gaps`.

### Getting the files

Each file ends at the time in its name and starts where the previous one ends (two files of 16 Aug overlap; the replay removes the duplicates). Day D therefore needs the files named D and the first file named D+1; for the development days that file is named before 10:00, which `T0*` below matches. One day is about 1 GB. Log in first (`hf auth login`): anonymous downloads are throttled.

```bash
D=20260818; N=20260819     # the day to replay and the day after
hf download Slinky21/Pumpfun_v2_dataset --repo-type dataset --local-dir data/hf \
    --include "*/create/*_${D}T*" --include "*/trade/*_${D}T*" --include "*/graduate/*_${D}T*" \
    --include "*/create/*_${N}T0*" --include "*/trade/*_${N}T0*" --include "*/graduate/*_${N}T0*"
```

Add `--dry-run` to list the files without downloading them. `--src` can be any folder with `create/`, `trade/` and `graduate/` folders at any depth; files of other days are skipped by time.

### Running

```bash
# one hour at 60x (about a minute), files only, to check the setup
python ingest/replay_stream.py --src data/hf --start 2026-08-18T12:00 --end 2026-08-18T13:00 --speed 60 --out test_out

# the whole day at 24x (about an hour) into Kafka (start it first, see compose/README.md)
python ingest/replay_stream.py --src data/hf --start 2026-08-18T00:00 --speed 24 --kafka localhost:9094
```

Main options: `--start` (UTC, inclusive) and `--end` (UTC, exclusive; default one day after `--start`), `--speed` (1 is real time; 0 sends as fast as Kafka takes the records), `--kafka` and `--out` (at least one), `--gaps` (see below), `--report-every` (seconds between status lines).

Data is read 15 minutes at a time, so a whole day needs about 300 MB of memory. When Kafka is slower than the replay, sending waits instead of dropping records. Press Ctrl+C to stop: what was sent is flushed and the summary is printed (and written to `summary.json` with `--out`). Besides the counts per kind and `sink_err`, the summary has `lag_max_s`, the largest delay behind the schedule set by `--speed`: about 0.2 s from reading each 15-minute part, more when Kafka cannot keep up.

### Records

Nothing is sent to `pump.meta`, since the dataset has no metadata documents. The other records have the fields of the live collector (see [Records](#records)), except that:

- the dataset has no quote columns, so `quote_mint`, `quote_amount` and `real_quote` are null; trades of tokens priced in another token still have `sol`, `v_sol` and `real_sol` equal to 0, as in the live stream;
- `tx_index`, the position of the transaction in its block, is added;
- `name`, `symbol` and `uri` are null where the dataset has none (about 0.06% of creates), while the live stream always has a string;
- a graduation comes from the dataset's migration row, which follows the token's last trade on the curve by 1 s at the median (at most 86 s on 15, 18, 22 and 27 Aug); the live stream sends it with that trade. Its `user` is null: the row holds the wallet that ran the migration, not the buyer;
- `seen_at` is the send time, and JSONL files are named by the hour they were written, not by the hour of the events.

Within one second, creates are sent first, then trades in trade order (`docs/CONVENTIONS.md`), then graduations.

### Known gaps

A replay cannot see the gaps in the dataset, so it reads them from a gap table: `--gaps` takes a CSV file, a Parquet file or a folder of Parquet files (such as the batch layer's table, `GAPS` in `common/config.py`, copied out of HDFS) with columns `kind` (`create`, `trade` or `graduate`), `gap_start` and `gap_end` (Unix seconds or timestamps). Each gap that overlaps the window goes to `pump.gaps` once, when the data resumes (at `gap_end`, before that second's events) or at the end of the window, as `{"from", "to", "rpc": null, "kind"}`.
