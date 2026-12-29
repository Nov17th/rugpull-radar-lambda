# Rugpull Radar Lambda

The radar scores how likely a new memecoin token on Pump.fun (Solana) is to survive its first 24 hours.
Each token is scored at four checkpoints: at its creation and 30 s, 1 min and 5 min later. A low score
means high risk but does not prove fraud, because the label does not separate rug pulls from tokens that
simply lose their buyers.

The system follows a Lambda architecture. The batch layer keeps 60 days of on-chain history and computes
labels, creator and buyer reputation, features and the models. The speed layer uses these tables and
models to score new tokens from the Solana transaction stream.

| Layer | Role | Tools |
|---|---|---|
| Ingestion | Live producer from Solana RPC, replay producer from history, metadata from IPFS | Python, Kafka (KRaft) |
| Batch | Raw, clean and curated zones; labels, reputation, features, training | HDFS, Spark SQL, Spark MLlib |
| Speed | State per token with event-time timers, scoring at each checkpoint | Spark Structured Streaming |
| Serving | One document per token with batch fields and live scores; batch views, system metrics | Elasticsearch |
| Dashboard | Data overview, live tokens, model and system views | Kibana |

## Data

[Slinky21/Pumpfun_v2_dataset](https://huggingface.co/datasets/Slinky21/Pumpfun_v2_dataset), CC-BY-4.0.
*Data provided by Slinky21, Pumpfun Solana Dataset (2026).*
The project uses the tables `create`, `trade` and `graduate`. Live data comes from the Solana public RPC
(`logsSubscribe` on the Pump.fun program), and token metadata from IPFS gateways.

## Setup

The project needs Python 3.12, Java 17 (for PySpark 4) and Docker. On Windows, use Docker Desktop with WSL2
and keep the repository inside the WSL file system. Conda installs Python and Java together:

```bash
conda create -n rugpull python=3.12 openjdk=17
conda activate rugpull
pip install -r requirements.txt
docker compose -f compose/docker-compose.yml up -d
```

The last command starts Kafka only. `compose/README.md` describes the stacks with HDFS, Spark and Elasticsearch.
The defaults work on one machine. To change a host or a path, copy `.env.example` to `.env`, edit it and load
it in each terminal with `set -a; . ./.env; set +a`.

## Layout

| Path | Content |
|---|---|
| `common/` | Shared settings (`config.py`), run measurements, lock on the final test set |
| `ingest/` | Live stream producer, metadata fetcher, replay producer |
| `batch/` | Spark batch jobs: cleaning, labels, reputation, features, batch views, training |
| `speed/` | Structured Streaming jobs: Kafka to HDFS, scoring |
| `serving/` | Elasticsearch index definitions and writers |
| `dashboards/` | Kibana dashboards |
| `compose/` | Docker Compose files and service configuration |
| `bench/` | Cluster and failure tests |
| `tests/` | Unit tests |
| `checks/` | Feasibility checks run before the project started |
| `docs/CONVENTIONS.md` | Shared definitions: labels, checkpoints, splits, metrics |
| `docs/DATA_GAPS.md` | Gaps in the history data and how they are handled |

## Contributing

Merge into main only after the change has been reviewed and tested. Do not commit data, credentials or
generated outputs.
