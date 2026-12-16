# Rugpull Radar Lambda

Within the first seconds to five minutes after a new memecoin token is created on Pump.fun
(Solana), the radar scores whether the token will survive its first 24 hours or be rugged.
Scores are produced at four checkpoints: creation, 30 s, 1 min and 5 min.

The system follows a Lambda architecture. The batch layer keeps 60 days of on-chain history
and computes labels, creator and buyer reputation, features and the model. The speed layer
scores live tokens from the Solana transaction stream using those tables.

| Layer | Role | Tools |
|---|---|---|
| Ingestion | Live producer from Solana RPC, replay producer from history, metadata from IPFS | Python, Kafka (KRaft) |
| Batch | Raw, clean and curated zones; labels, reputation, features, training | HDFS, Spark SQL, Spark MLlib |
| Speed | Per-token state with event-time timers, scoring at each checkpoint | Spark Structured Streaming |
| Serving | Token scores, creator profiles, batch views, system metrics | Elasticsearch |
| Dashboard | Data overview, live token radar, model and system views | Kibana |

## Data

[Slinky21/Pumpfun_v2_dataset](https://huggingface.co/datasets/Slinky21/Pumpfun_v2_dataset), CC-BY-4.0.
*Data provided by Slinky21, Pumpfun Solana Dataset (2026).*
Tables used: `create`, `trade`, `graduate`. Live data comes from the Solana public RPC
(`logsSubscribe` on the Pump.fun program) and token metadata from IPFS gateways.
Data is never committed to this repository.

## Setup

Requires Python 3.12, Java 17 (PySpark 4) and Docker. On Windows, use Docker Desktop with WSL2
and keep the repository inside the WSL file system. Conda installs Python and Java together:

```bash
conda create -n rugpull python=3.12 openjdk=17
conda activate rugpull
pip install -r requirements.txt
docker compose -f compose/docker-compose.yml up -d
```

See `compose/README.md` for services and ports. The defaults work on one machine. Settings that
differ between machines are environment variables listed in `.env.example`; to change them, copy it
to `.env`, edit it and load it in each terminal with `set -a; . ./.env; set +a`.

## Layout

| Path | Content |
|---|---|
| `common/config.py` | Checkpoints, label definition, data gaps, splits, topics and storage paths |
| `ingest/` | Live stream producer and metadata fetcher; replay producer; Kafka to HDFS |
| `batch/` | Spark batch jobs: cleaning, labels, reputation, features, batch views, training |
| `speed/` | Structured Streaming scoring job |
| `compose/` | Docker Compose files and service configuration |
| `dashboards/` | Kibana saved objects (`.ndjson`) |
| `bench/` | Scaling and latency experiments |
| `checks/` | Feasibility checks run before the project started (single machine) |
| `docs/CONVENTIONS.md` | Shared definitions (labels, checkpoints, splits, metrics) |
| `docs/DATA_GAPS.md` | Data gaps in the history and how they are handled |

The table shows the planned layout; each folder is added when it is first needed.

## Contributing

Merge into main only after the change has been reviewed and tested. Do not commit data, credentials or
generated outputs. Change shared definitions in `docs/CONVENTIONS.md` and `common/config.py` together.
