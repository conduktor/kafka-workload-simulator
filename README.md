# Kafka Workload Simulator

Reproduce consumer lag on a local Kafka cluster. Run several traffic profiles and real consumer groups in one process, then inspect the offsets, schemas and failed records with your own tools.

![Consumer lag measured on Redpanda. The invoice-service group falls 38 records behind during the burst, then catches up.](assets/consumer-lag.png)

In this Redpanda run, `invoice-service` fell 38 records behind and caught up after 114 seconds. The graph shows the total lag across three partitions, sampled every three seconds.

## Run a consumer group experiment

Run one of the six bundled scenarios with Docker Compose and `jq`. For continuous traffic, [run the demo](#run-the-demo).

```sh
git clone https://github.com/conduktor/kafka-workload-simulator.git
cd kafka-workload-simulator
docker compose up -d --wait redpanda
docker compose run --rm -T simulator run pause-recovery > report.json
jq '.groups[] | {group, peak_lag, recovery_ms, final_lag, dlq}' report.json
```

The consumer pauses for six seconds while the producer sends ten records per second. The run checks that lag reaches at least 45 records, falls back to zero and sends nothing to the DLQ. A failed check still writes the JSON report and exits nonzero.

Try another name in place of `pause-recovery` on a fresh test cluster. Reusing topics and groups resumes from their committed offsets.

- `hot-partition` sends 80% of records to one key. Three consumers have enough combined capacity, yet a single partition falls behind.
- `rebalance` removes one of three members for six seconds, then brings it back. Inspect assignment counts in `groups[].members`.
- `slow-consumer` cuts the processing limit from 30 to 2 records/s for eight seconds.
- `independent-consumers` runs two groups at different speeds on the same input.
- `zero-lag-rejections` checks that 40 of 50 records reach the output and 10 reach the DLQ, even though the committed lag is zero.

Export a scenario with `example rebalance` and validate edits with `plan -`. The processor selects members by zero-based index. Omit `instance` to affect the whole group. The rate limit applies to each member.

```json
{
  "instances": 3,
  "max_per_second": 20,
  "incidents": [
    {"type": "restart", "instance": 1, "at_ms": 8000, "duration_ms": 6000}
  ]
}
```

Use `run demo --duration 60s --drain 15s` to bound a continuous workload. The simulator waits for the last producer ACK before allowing up to 15 seconds for the groups to catch up. Lag comes from committed offsets and partition watermarks. The peak is sampled roughly every 400 ms. `recovery_ms` measures time from that peak to the first observed zero, or stays null if no recovery was observed.

`describe` lists the assertion metrics. Bounds are inclusive. Output and DLQ counts include every acknowledged write, including duplicates after a failed commit.

```json
{
  "assertions": [
    {"group": "dispatch", "metric": "peak_lag", "min": 1},
    {"group": "dispatch", "metric": "final_lag", "max": 0},
    {"group": "dispatch", "metric": "dlq", "max": 0}
  ]
}
```

## Inside `workload.json`

The [default workload](demo.json) runs three `streams` in parallel. Checkout links four topics by `order_id`. Inventory ramps the write rate up and down and sends a tombstone for each retired SKU. Merchant sales follow a sine wave.

Each stream uses the [Kafka Data Generator](https://github.com/conduktor/kafka-data-generator) Rust library from Conduktor for scheduling, key correlation and JSON, Avro or Protobuf encoding. The simulator runs the consumer groups defined in `processors`.

The checkout schedule, `streams[0].stages`, sets the total rate in records per second across orders, payments, shipments and invoice requests.

```json
[
  {"shape": "constant", "seconds": 42, "rate": 8},
  {"shape": "constant", "seconds": 126, "rate": 2}
]
```

Only approved payments trigger invoice requests. That gives `invoice-service` 80 requests in 42 seconds, then 60 in the next 126. Its limit in `processors[0]` is one request per second.

```json
{
  "group": "invoice-service",
  "input": "invoices.requested",
  "output": "invoices.issued",
  "dlq": "invoices.dlq",
  "max_per_second": 1,
  "require": { "order_id": "string", "amount_cents": "positive_integer", "currency": "string" },
  "value": {
    "order_id": "{{source.order_id}}",
    "invoice_id": "inv-{{source.order_id}}",
    "amount_cents": "{{source.amount_cents}}",
    "currency": "{{source.currency}}"
  }
}
```

Change `max_per_second` from `1` to `3` to let the consumer keep up with the burst. The `positive_integer` rule sends requests with a string amount to `invoices.dlq`.

<details>
<summary>View the complete default workload.json</summary>

```json
{
  "streams": [
    {
      "source": {
        "type": "templates",
        "values": [
          { "order_id": "order-{{run}}-{{cycle}}01", "email": "alice@example.test", "amount_cents": 1799, "invoice_amount": "1799", "currency": "EUR", "attempt": 1, "status": "DECLINED" },
          { "order_id": "order-{{run}}-{{cycle}}01", "email": "alice@example.test", "amount_cents": 1799, "invoice_amount": "1799", "currency": "EUR", "attempt": 2, "status": "APPROVED" },
          { "order_id": "order-{{run}}-{{cycle}}02", "email": "ben@example.test", "amount_cents": 4299, "invoice_amount": 4299, "currency": "USD", "attempt": 1, "status": "APPROVED" },
          { "order_id": "order-{{run}}-{{cycle}}03", "email": "chris@example.test", "amount_cents": 9660, "invoice_amount": 9660, "currency": "GBP", "attempt": 1, "status": "APPROVED" },
          { "order_id": "order-{{run}}-{{cycle}}04", "email": "dani@example.test", "amount_cents": 1299, "invoice_amount": 1299, "currency": "USD", "attempt": 1, "status": "APPROVED" },
          { "order_id": "order-{{run}}-{{cycle}}05", "email": "eli@example.test", "amount_cents": 5980, "invoice_amount": 5980, "currency": "EUR", "attempt": 1, "status": "APPROVED" }
        ]
      },
      "outputs": [
        {
          "topic": "orders.created",
          "key": "order_id",
          "encoding": { "type": "json" },
          "when": { "attempt": 1 },
          "value": {
            "order_id": "{{source.order_id}}",
            "amount_cents": "{{source.amount_cents}}",
            "currency": "{{source.currency}}",
            "email": "{{source.email}}"
          }
        },
        {
          "topic": "payments.transactions",
          "key": "order_id",
          "encoding": {
            "type": "avro",
            "schema": {
              "type": "record", "namespace": "io.conduktor.demo", "name": "PaymentAttempt",
              "fields": [
                { "name": "order_id", "type": "string" },
                { "name": "email", "type": "string" },
                { "name": "amount_cents", "type": "int" },
                { "name": "currency", "type": "string" },
                { "name": "attempt", "type": "int" },
                { "name": "status", "type": "string" }
              ]
            },
            "revisions": [
              {
                "type": "record", "namespace": "io.conduktor.demo", "name": "PaymentAttempt",
                "fields": [
                  { "name": "order_id", "type": "string" },
                  { "name": "email", "type": "string" },
                  { "name": "amount_cents", "type": "long" },
                  { "name": "currency", "type": "string" },
                  { "name": "attempt", "type": "int" },
                  { "name": "status", "type": "string" }
                ]
              },
              {
                "type": "record", "namespace": "io.conduktor.demo", "name": "PaymentAttempt",
                "fields": [
                  { "name": "order_id", "type": "string" },
                  { "name": "email", "type": "string" },
                  { "name": "amount_cents", "type": "long" },
                  { "name": "currency", "type": "string" },
                  { "name": "attempt", "type": "int" },
                  { "name": "status", "type": "string" },
                  { "name": "payment_method", "type": "string", "default": "card" }
                ]
              }
            ]
          },
          "value": {
            "order_id": "{{source.order_id}}",
            "email": "{{source.email}}",
            "amount_cents": "{{source.amount_cents}}",
            "currency": "{{source.currency}}",
            "attempt": "{{source.attempt}}",
            "status": "{{source.status}}"
          }
        },
        {
          "topic": "shipments.dispatched",
          "key": "order_id",
          "encoding": { "type": "json" },
          "when": { "status": "APPROVED" },
          "value": {
            "order_id": "{{source.order_id}}",
            "shipment_id": "shipment-{{source.order_id}}",
            "payment_attempt": "{{source.attempt}}"
          }
        },
        {
          "topic": "invoices.requested",
          "key": "order_id",
          "encoding": { "type": "json" },
          "when": { "status": "APPROVED" },
          "value": {
            "order_id": "{{source.order_id}}",
            "amount_cents": "{{source.invoice_amount}}",
            "currency": "{{source.currency}}"
          }
        }
      ],
      "stages": [
        { "shape": "constant", "seconds": 42, "rate": 8 },
        { "shape": "constant", "seconds": 126, "rate": 2 }
      ]
    },
    {
      "topic": "inventory.stock",
      "key": "sku",
      "compact": true,
      "tombstone_when": { "retired": true },
      "encoding": { "type": "json" },
      "source": {
        "type": "templates",
        "values": [
          { "sku": "sku-{{cycle}}", "quantity": 12, "retired": false },
          { "sku": "sku-{{cycle}}", "quantity": 5, "retired": false },
          { "sku": "sku-{{cycle}}", "quantity": 0, "retired": true }
        ]
      },
      "stages": [
        { "shape": "linear", "seconds": 30, "from": 1, "to": 3 },
        { "shape": "linear", "seconds": 30, "from": 3, "to": 1 }
      ]
    },
    {
      "topic": "merchants.sales",
      "key": "merchant_id",
      "encoding": { "type": "json" },
      "source": {
        "type": "templates",
        "values": [
          { "merchant_id": "merchant-hub", "amount_cents": 2199 },
          { "merchant_id": "merchant-hub", "amount_cents": 5400 },
          { "merchant_id": "merchant-{{cycle}}", "amount_cents": 795 },
          { "merchant_id": "merchant-hub", "amount_cents": 990 },
          { "merchant_id": "merchant-hub", "amount_cents": 6540 }
        ]
      },
      "stages": [
        { "shape": "sine", "seconds": 60, "base": 1, "peak": 9, "period_ms": 30000 }
      ]
    }
  ],
  "processors": [
    {
      "group": "invoice-service",
      "input": "invoices.requested",
      "output": "invoices.issued",
      "dlq": "invoices.dlq",
      "max_per_second": 1,
      "require": { "order_id": "string", "amount_cents": "positive_integer", "currency": "string" },
      "value": {
        "order_id": "{{source.order_id}}",
        "invoice_id": "inv-{{source.order_id}}",
        "amount_cents": "{{source.amount_cents}}",
        "currency": "{{source.currency}}"
      }
    }
  ]
}
```

</details>

Export the same JSON from the image and validate it offline.

```sh
image=conduktor/kafka-workload-simulator:0.2.0
docker run --rm "$image" example > workload.json
docker run --rm -i "$image" plan - < workload.json
```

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

## Run a faster consumer

From the Compose directory, use `jq` to raise the limit. Stop the original simulator before starting the new one so they don't share a consumer group.

```sh
docker compose run --rm --no-deps -T simulator example > workload.json
jq '.processors[0].max_per_second = 3' workload.json > faster.json
docker compose run --rm --no-deps -T simulator plan - < faster.json
docker compose stop simulator
docker compose run --rm -T simulator run - < faster.json
```

For other load profiles, combine ramps, steps, bursts, sine waves, Gaussian peaks and pauses. Use `describe` for a machine-readable list of commands and connection settings.

For another test cluster, set `KAFKA_BOOTSTRAP_SERVERS` and, for Avro, `KAFKA_SCHEMA_REGISTRY_URL`. The simulator uses the generator's [TLS, SASL and registry settings](https://github.com/conduktor/kafka-data-generator#connect-to-kafka). By default, topics must exist and Avro schemas are registered automatically. Use dedicated topics and group IDs. The simulator reads from the earliest available offset for new groups and resumes from committed offsets on restart.

## Contribute

A small workload that reproduces a specific Kafka behavior makes a useful test case. Run `cargo test --locked` for offline checks. For the broker test, run `docker build -t kafka-workload-simulator:local .` and `./smoke.sh` with Docker Compose, jq and GNU timeout.

[GitHub](https://github.com/conduktor/kafka-workload-simulator) · [Docker Hub](https://hub.docker.com/r/conduktor/kafka-workload-simulator) · [Apache 2.0](https://www.apache.org/licenses/LICENSE-2.0)
