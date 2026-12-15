# Rugpull Radar Lambda

**Real-time Rug-Pull Detection for New Memecoin Tokens on Solana**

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

Requires Python 3.12, Java 17+ (PySpark 4) and Docker. On Windows, use Docker Desktop with WSL2
and keep the repository inside the WSL file system.

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env             # fill in your own values
docker compose -f compose/docker-compose.yml up -d
```

See `compose/README.md` for services and ports.

## Layout

| Path | Content |
|---|---|
| `common/config.py` | Checkpoints, label definition, splits, topics and storage paths |
| `ingest/` | Live stream producer and metadata fetcher; replay producer; Kafka to HDFS |
| `batch/` | Spark batch jobs: cleaning, labels, reputation, features, batch views, training |
| `speed/` | Structured Streaming scoring job |
| `compose/` | Docker Compose files and service configuration |
| `dashboards/` | Kibana saved objects (`.ndjson`) |
| `bench/` | Scaling and latency experiments |
| `checks/` | Feasibility checks run before the project started (single machine) |
| `docs/CONVENTIONS.md` | Shared definitions (labels, checkpoints, splits, metrics) |

Folders without files yet are added by the first pull request that needs them.

## TV4 Speed-Layer Foundation

The G1 framework consumes the three scoring-event topics and writes normalized
development observations with checkpoints and stable IDs. File-envelope mode
supports local tests without Kafka. This is not yet the checkpoint-scoring job.
See [speed/README.md](speed/README.md) for the contract, smoke commands and tests.
Recorded checks are in [docs/SPEED_FOUNDATION.md](docs/SPEED_FOUNDATION.md), and
the December 15 team messages/report note are in
[docs/handoffs/2026-12-15_tv4_storage.md](docs/handoffs/2026-12-15_tv4_storage.md).

## Contributing

Work on a branch, open a pull request, and merge after one other member has reviewed it.
Do not commit data, credentials or generated outputs. Change shared definitions only by
pull request, updating `docs/CONVENTIONS.md` and `common/config.py` together.
