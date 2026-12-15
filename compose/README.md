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
