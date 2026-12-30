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

## Scale-out overlay (`docker-compose.scale.yml`)

Used on top of the pilot file (`-f docker-compose.pilot.yml -f docker-compose.scale.yml`); the pilot file alone is
unchanged. Two datanodes with replication 2 (a stopped datanode is declared dead after about a minute), two Spark
workers of 2 cores and 1800 MB each (one executor of 1400 MB per worker), Kafka topics with 3 partitions on their own
volume (`kafka-data-scale`), Elasticsearch one node as before. `batch/run_pilot.sh` takes the stack from `C` and
`UP`; `ES_LATE=1` starts Elasticsearch only for the index step. The stream driver takes `RAW_RUN` for a new raw
output path and checkpoint (new topics) and prints one `PROGRESS` line per micro-batch (`speed/progress.py`).

Results on a laptop with 16 GB RAM (Docker VM 12 GB), development data only (tokens created 10-27 Aug):

| Batch step (s), run 1 / run 2 | 1 worker, 2 cores | 2 workers, 4 cores |
|---|---|---|
| load raw into HDFS | 121 | 121 |
| clean | 454 / 537* | 291 / 439 |
| curated | 325 / 309 | 238 / 295 |
| train + batch scores | 183 | 158 |
| index | 62 | 54 |
| compare with the label table | 318 | 230 |
| peak RAM, all containers | 5.9 GiB | 7.8 GiB (Elasticsearch started late) |

Run 2 repeated clean and curated only; * ran alongside the unit tests. Step times vary by up to half between runs
on this machine (other programs, disk), so the 2-worker gain on clean and curated is anywhere from a few percent to about a third,
not a fixed figure; repeat a step several times before quoting a speed-up.

Labels equal the minimal stack's run (label, exclude, grad_24h: 0 differences; every curated token column equal).
The GBT is trained on rows hash-partitioned by mint into a fixed number of partitions (`batch/model.py`), so the
1- and 2-worker models agree: 30 s scores equal to 1e-15, 60 s scores differ on 11 of 1.24 M rows. Leaf values differ in the last bit from tree 1 on (the sums
gathered from the executors are added in another order); in tree 28 of 60 this flips one near-tied split (buy_sol
<= 98.66 against sell_sol <= 84.17), which moves those 11 tokens to another leaf.

Stream (2 workers, `speed/stream_pilot.py`, replay of the original HF files; x60: 16 Aug 12:00-18:00 UTC, unlimited: 16 Aug 18:00-17 Aug 00:00, fault test:
17 Aug 00:00-06:00). These days are inside the model's training days (15-20 Aug): the speed = batch counts check
that both layers compute the same features and scores, they are not a measure of model quality.

| Run | events | rate sent | latency p50 / p95 / p99 (s) | speed = batch |
|---|---|---|---|---|
| x60 | 857 k | 2.4 k/s | 9.4 / 12.2 / 14.3 | 8512/8512, 8515/8515 rows, score diff 0 |
| unlimited | 1.01 M | 8.5 k/s (one producer) | 10.1 / 13.9 / 15.6 | 8847/8847, 8855/8855, score diff 0 |

Micro-batches of the speed query take 3-4 s whatever their size (about 2.4 k events/s at x60, 8 k events/s when
unlimited), so latency is set by two to three micro-batches (join, then aggregation behind the watermark), not by
state: the join holds 9-50 k rows (under 50 MB) and drops nothing. Unjoinable trades are a few percent of the join
input, so filtering them early was not tried. The sustained rate is at least 8 k events/s; one replay process
could not send faster.

Fault test (x60 run): datanode2 and spark-worker2 stopped two minutes in, started again two minutes later. One
speed micro-batch took 100 s (HDFS writes waiting for the dead datanode, lost executor re-run), the next one caught up
372 k rows in 7 s; latency p95 was 107 s during the fault window and back to 10.6 s after it. Speed still equalled
batch on every row (6137/6137 and 6146/6146), the master gave the application a new executor when the worker came
back, and `hdfs fsck /` reported healthy with no under-replicated block. The same stop during the batch curated step
lost one task; the step took 291 s (238 and 295 s without a fault, so no slowdown can be read from it) and the
curated tokens were equal.

Disk: Spark shuffle files grow the Docker data disk (`docker_data.vhdx`) to its peak use and it does not shrink by
itself (a sparse flag on the file did not return space); compact it with Docker and WSL stopped after heavy runs.

## HDFS on two machines (`docker-compose.multihost.yml`, `docker-compose.datanode-remote.yml`)

The namenode machine runs the pilot, scale and multihost files together, without its local `datanode2`; the other
machine runs only `docker-compose.datanode-remote.yml` (one datanode). Both read `compose/.env` (not committed;
copy `compose/.env.example`): `NN_HOST`/`NN_IP` for the namenode machine and `DN2_HOST`/`DN2_IP` for the other one.
The names are aliases mapped to the LAN addresses in every container that talks to HDFS (`extra_hosts`); datanodes
register under them (`dfs.datanode.hostname`) and clients reach datanodes by name
(`dfs.client.use.datanode.hostname`, also passed to Spark), so container addresses stay on their machine. Open on
the namenode machine: 8020, 9870, 9866, 9864, 9867; on the datanode machine: 9866, 9864, 9867. Both machines need
the same image (`apache/hadoop:3.4.1`).

Checked on the namenode machine alone: the datanode registers as `NN_HOST`, a 64 MB file written and read back
through that name has the same checksum, and Spark reads and writes HDFS through it. Files keep replication 2, so
when the second datanode joins, the namenode copies every under-replicated block to it over the LAN; lower the
replication of existing data first (`hdfs dfs -setrep -R 1 /rugpull`) unless that copy is wanted.

### Test on two machines (30 Dec 2026)

Two laptops on one Wi-Fi network, one datanode on each, the only namenode on the first one, replication 2, 64 MB
blocks. Random files, compared byte by byte after every read. Each time was measured once.

| Step | Result |
|---|---|
| Write 256 MB, both machines up | 10.7 s; every block has a copy on both machines |
| Read it, both up | 25.4 s |
| Read it, datanode of the first machine stopped | 28.3 s, all bytes from the second machine |
| Read it, second machine stopped | 46.2 s |
| Write 64 MB, second machine stopped | works, with one copy; 23 s, of which 21 s waiting for a connection to the stopped machine |
| Second machine declared dead | 81 s after it stopped (recheck interval 30 s) |
| Second machine back: live again | 9 to 11 s |
| ... the 256 MB file has two copies again | 11 s: its blocks were still on that disk |
| ... the file written while it was down gets its second copy | 18 s with an empty queue and faster copying (below); with the defaults not within 10 min |

- With the default settings the namenode copied 0.67 blocks per second, and about 12,600 small old blocks were waiting
  before the new file. With work.multiplier 50, max-streams 50 and max-streams-hard-limit 100 (changed on the running
  namenode with `hdfs dfsadmin -reconfig`) it copied 16.6 per second. Many small files make recovery slow.
- This shows that files with two copies survive the loss of one datanode. It does not cover the loss of the machine
  with the namenode, and most of `/rugpull` (9.5 GB) had replication 1 and was on the first machine only.
- The image logs to stdout, so `hdfs dfs -cat` in a pipe returns log lines between the data while a datanode is down.
  `bench/datanode_failure.sh` sends the logs to stderr; `hdfs dfs -get` is not affected.

## Three machines (`docker-compose.datanode3-remote.yml`): not run yet

**Status: written but never run. Only the syntax of the compose files and of the script has been checked.** With two
machines and replication 2, the blocks of a stopped machine have nowhere to go until it comes back. A third datanode
gives the namenode a place to copy them to at once.

The third machine can be on another network, joined over a VPN such as Tailscale:

1. Every machine joins the same VPN with its own user. Sharing single machines between accounts is not enough: a shared
   machine cannot open connections, and datanodes connect to the namenode and to each other.
2. Each machine has its own `compose/.env`: the same three names, and the addresses under which that machine reaches the
   others. The third machine uses the VPN addresses of the other two; the other two add `DN3_HOST` and `DN3_IP`.
3. Ports to open: the ones of the two-machine setup, also for the VPN, and 9966, 9964 and 9967 on the third machine.
   They are not 9866, 9864 and 9867 because the namenode sees all remote datanodes under one address (Docker rewrites
   it) and tells them apart by the data port.
4. Recreate the namenode side with the pilot, scale and multihost files, and `datanode2` with its own file, so that they
   know the new name. The volumes stay. Then start the third datanode:

```bash
docker compose -f compose/docker-compose.datanode3-remote.yml up -d     # third machine
docker exec namenode hdfs dfsadmin -report                              # expect 3 live datanodes
VICTIM=datanode bash bench/datanode_failure.sh                          # namenode machine: stops its own datanode
```

The machines hold every block they receive, so check their disks first. Blocks that miss a copy are sent as soon as the
new datanode joins; `NN_REPL_MULTIPLIER=50` in `compose/.env` speeds this up (HDFS copies few blocks per round, which is
slow for many small files). HDFS has no authentication here: stop it after the test.

## Datanode failure test (`docker-compose.failtest.yml`, `bench/datanode_failure.sh`)

The failtest file adds a spare `datanode3` to the scale stack. With two datanodes and replication 2, a stopped
datanode leaves one replica of every block and nowhere to put the second, so re-replication cannot be measured;
with three, the namenode copies the lost replicas to the spare once the stopped node is declared dead.

```bash
F="docker compose -f compose/docker-compose.pilot.yml -f compose/docker-compose.scale.yml -f compose/docker-compose.failtest.yml"
$F up -d namenode datanode datanode2 datanode3
bash bench/datanode_failure.sh /rugpull/clean/trades/dt=2026-08-16    # or no argument: a generated 1 GB file
```

Steps, one `BENCH` line each (also in `bench/results.jsonl` and the Elasticsearch index `bench-datanode-failure`):
`baseline` (read every byte, md5, time), `read_fail` (the same read with `datanode2` stopped 3 s in; the md5 must
match), `dead` (time until the namenode declares it dead), `rereplicate` (time until `fsck` reports no
under-replicated block; recorded as skipped without the spare), `rejoin` (restarted: time until it is live and no
block is under- or over-replicated). `VICTIM=datanode` stops the other one.

## Spark on two machines (`docker-compose.multihost-spark.yml`, `docker-compose.worker-remote.yml`)

Extends the two-machine HDFS above with a Spark worker on the other machine, so batch jobs can be timed on one and
two machines. The main machine runs master, driver and one worker (`spark-worker`, 2 cores); the other machine runs
`spark-worker-b` (2 cores) next to its datanode. Spark has no separate advertised address for masters, workers and
executors, so every Spark process gets its own name in `compose/.env` (`SPARK_MASTER_HOST`, `SPARK_DRIVER_HOST`,
`WORKER_A_HOST`, `WORKER_B_HOST`): the container's hostname, so the name resolves to the container itself there, and
mapped to its machine's LAN address in every other container (`extra_hosts`). Ports are fixed and published with the
same numbers: master 7077 and 8080; driver 7078, 7076 (block manager) and 4040; each worker 7090, 7079 (executor
block manager) and 8081. Open them, with the HDFS ports, in the firewall of each machine.

```bash
# main machine (NN_IP)
MS="docker compose -f compose/docker-compose.pilot.yml -f compose/docker-compose.scale.yml -f compose/docker-compose.multihost.yml -f compose/docker-compose.multihost-spark.yml"
$MS up -d namenode datanode spark-master spark-worker elasticsearch
# other machine (DN2_IP), same compose/.env
docker compose -f compose/docker-compose.datanode-remote.yml -f compose/docker-compose.worker-remote.yml up -d
# main machine: both workers in the master UI (http://NN_IP:8080), then
$MS run --rm --service-ports spark-submit bench/cluster_smoke.py
```

`bench/cluster_smoke.py` prints the tasks run per worker host and writes and reads a 20 M-row table on HDFS with a
shuffle between executors. For a one-machine baseline with the same files, stop `spark-worker-b` on the other
machine; for the scale overlay's two local workers, use the scale stack without the multihost files (the ports of
`spark-worker2` would clash with `spark-worker`).

### Test on two machines (30 Dec 2026)

The two laptops of the HDFS test, one worker with 2 cores and 1800 MB on each, one run of each job:

| Job | Result |
|---|---|
| `bench/cluster_smoke.py` | 2 executors, tasks on both machines (4 and 12); 20 M rows written to HDFS, read back and grouped in 13 s |
| `batch/curated.py`, development days | 343 s; 219 tasks on the first machine, 460 on the second; no task or executor lost |

`curated/tokens` of this run equals the one-machine run: the same 710,921 tokens and no difference in any of the other
35 columns. The one-machine run took 352 s. This is one run each over Wi-Fi with 4 cores in total both times, so it says
nothing about speed-up. A worker lost during a job has not been tested across machines.
