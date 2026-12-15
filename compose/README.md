# compose

Single-machine stack with Docker Compose.

```bash
docker compose -f compose/docker-compose.yml up -d     # start
docker compose -f compose/docker-compose.yml ps        # status
docker compose -f compose/docker-compose.yml down      # stop
```

| Service | Address from containers | Address from the host | Notes |
|---|---|---|---|
| `kafka` | `kafka:9092` | `localhost:9094` | KRaft, single broker, 6 h retention, auto topic creation off |
| `kafka-init` | | | One-shot job that creates the topics, then exits |

Topics (keyed by token address): `pump.create`, `pump.trade`, `pump.complete`, `pump.meta` (6 partitions each) and `pump.gaps` (1 partition).
To list them: `docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list`.
To read a few messages: `docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic pump.trade --max-messages 5 --property print.key=true`.

When another machine must reach Kafka, set `KAFKA_EXTERNAL_HOST` to this machine's IP before `up`.

## Pilot stack (`docker-compose.pilot.yml`)

Minimal single-machine stack for the pilot: HDFS 3.4.1 (namenode, datanode, replication 1), Spark 4.3.0
(master, one worker with 4 cores and 2 GB), Elasticsearch 8.19.8 (single node, 1 GB heap, security off,
localhost only), Kafka 4.1.0 with `--profile stream` (heap 256-512 MB), and a one-off `spark-submit` driver.
Every container has a memory limit. Web UIs: HDFS `localhost:9870`, Spark `localhost:8080`, Elasticsearch
`localhost:9200`. See `batch/README.md` and `speed/README.md`.
