# Kafka Workload Simulator

Reproduce consumer lag on a local Kafka cluster. Run several traffic profiles and real consumer groups in one process, then inspect the offsets, schemas and failed records with your own tools.

![Consumer lag measured on Redpanda. The invoice-service group falls 38 records behind during the burst, then catches up.](assets/consumer-lag.png)

In the [demo](demo.json), checkout sends **80 invoice requests in 42 seconds**, then 60 over the next 126 seconds. The `invoice-service` group processes at most one per second. The graph shows one run, sampled every three seconds across three partitions. The cycle repeats.

## Run the demo

```sh
git clone https://github.com/conduktor/kafka-workload-simulator.git
cd kafka-workload-simulator
docker compose up -d --wait
docker compose exec redpanda rpk group describe invoice-service
```

Compose starts Redpanda with Schema Registry and one simulator. Run the last command again during the burst and after it subsides. Use `docker compose down -v` to remove the demo and its data.

## Replay a failed request

One in five invoice requests has a string where the processor expects a positive integer. The dead-letter topic keeps the original bytes and key. Headers record the error and the source topic, partition and offset.

```sh
docker compose exec redpanda rpk topic consume invoices.dlq -o start -n 1
```

Keep the key, change `"amount_cents": "1799"` to `"amount_cents": 1799` and produce the corrected JSON to `invoices.requested`. Look for that key in `invoices.issued`. The processor commits the input offset after Kafka acknowledges the result or the dead-letter record. A crash between those steps can produce duplicates.

You can also trace an order from `orders.created` through a declined payment and its retry to `shipments.dispatched`. Compare three Avro writer schemas on `payments.transactions`, inspect keyed tombstones on `inventory.stock`, or find the hot partition on `merchants.sales`, where one key gets 80% of the records.

## Change the workload offline

```sh
image=conduktor/kafka-workload-simulator:0.1.0-rc.1
docker run --rm "$image" describe
docker run --rm "$image" example > workload.json
jq '.processors[0].max_per_second = 3' workload.json > faster.json
docker run --rm -i "$image" plan - < faster.json
```

At three requests per second the processor can keep up with the burst. Run the edited workload on the Compose broker with the original simulator stopped so the two runs don't share a group.

```sh
docker compose stop simulator
docker compose run --rm -T simulator run - < faster.json
```

Each `streams` entry is a [Kafka Data Generator scenario](https://github.com/conduktor/kafka-data-generator). Combine ramps, steps, bursts, sine waves, Gaussian peaks and pauses. Each processor reads a non-compacted JSON stream, validates required fields and routes the result to an output or a dead-letter topic.

For another test cluster, set `KAFKA_BOOTSTRAP_SERVERS` and, for Avro, `KAFKA_SCHEMA_REGISTRY_URL`. The simulator uses the generator's [TLS, SASL and registry settings](https://github.com/conduktor/kafka-data-generator#connect-to-kafka). By default, topics must exist and Avro schemas are registered automatically. Use dedicated topics and group IDs. The simulator reads from the earliest available offset for new groups and resumes from committed offsets on restart.

## Contribute

A small workload that reproduces a specific Kafka behavior makes a useful test case. Run `cargo test --locked` for offline checks. For the broker test, run `docker build -t kafka-workload-simulator:local .` and `./smoke.sh` with Docker Compose, jq and GNU timeout.

[GitHub](https://github.com/conduktor/kafka-workload-simulator) · [Docker Hub](https://hub.docker.com/r/conduktor/kafka-workload-simulator) · [Apache 2.0](https://www.apache.org/licenses/LICENSE-2.0)
