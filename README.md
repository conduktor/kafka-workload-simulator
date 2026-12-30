# Kafka Workload Simulator

Run Kafka producers and consumer groups in one process. Use JSON to schedule traffic bursts, send most writes to one key or restart a consumer mid-run.

[Open the playground](https://www.conduktor.io/tools/kafka-workload-simulator#playground) to compare consumer lag across six recorded workloads.

[![pause-recovery. Pause one consumer for six seconds and watch lag return to zero.](assets/workloads/pause-recovery.svg)](https://github.com/conduktor/kafka-workload-simulator/blob/main/scenarios/pause-recovery.json)
[![hot-partition. With a hot key, one partition falls 240 records behind while the other two keep up.](assets/workloads/hot-partition.svg)](https://github.com/conduktor/kafka-workload-simulator/blob/main/scenarios/hot-partition.json)
[![rebalance. Restart one of three consumers and observe the group rebalance.](assets/workloads/rebalance.svg)](https://github.com/conduktor/kafka-workload-simulator/blob/main/scenarios/rebalance.json)
[![independent-consumers. Two groups read the same 100 records at different rates.](assets/workloads/independent-consumers.svg)](https://github.com/conduktor/kafka-workload-simulator/blob/main/scenarios/independent-consumers.json)
[![slow-consumer. Lower the processing limit from 30 to 2 records/s for eight seconds.](assets/workloads/slow-consumer.svg)](https://github.com/conduktor/kafka-workload-simulator/blob/main/scenarios/slow-consumer.json)
[![zero-lag-rejections. 40 records reach the output, 10 reach the DLQ and final lag is zero.](assets/workloads/zero-lag-rejections.svg)](https://github.com/conduktor/kafka-workload-simulator/blob/main/scenarios/zero-lag-rejections.json)

Click a chart for its JSON. These runs used Redpanda with three partitions per topic.

- **Produce** correlated JSON, Avro or Protobuf records across topics. Combine [rate profiles](https://github.com/conduktor/kafka-data-generator) with uniform, Zipf or hot-key distributions.
- **Consume** JSON in independent groups. Pause, throttle or restart one member. Send results to an output topic and invalid records to a dead-letter queue (DLQ).
- **Check** partition lag, assignments and DLQ counts in CI. A bounded run prints a JSON report and exits nonzero if an assertion fails.

## Run a consumer group experiment

Run one of the six bundled scenarios with Docker Compose and `jq`. For continuous traffic, [run the demo](#run-the-demo).

```sh
git clone https://github.com/conduktor/kafka-workload-simulator.git
cd kafka-workload-simulator
docker compose up -d --wait redpanda
docker compose run --rm -T simulator run pause-recovery > report.json
jq '.groups[] | {group, peak_lag, recovery_ms, final_lag, dlq}' report.json
```

In `pause-recovery`, the producer keeps sending ten records per second while the consumer pauses for six seconds. The assertions check that lag peaks at 45 records or more, the group catches up and the DLQ stays empty.

Pass any scenario name to `example`, `plan` or `run`. Use a fresh test cluster for repeatable results. Existing groups resume from their committed offsets.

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

The [default workload](demo.json) runs four streams in parallel. Checkout links four topics by `order_id`. Inventory ramps the write rate up and down and sends a tombstone for each retired SKU.

Two consumer groups read `merchants.sales`. Both can process 15 records/s. `sales-audit` has one consumer, while `sales-analytics` has three capped at 5 records/s each. One key gets 80% of sales, so one analytics consumer falls behind during each peak.

In `delivery.events`, filter by `tracking_id` and compare offsets with `time_ms`. Two identical `IN_TRANSIT` records arrive after `DELIVERED`.

The simulator uses the [Kafka Data Generator](https://github.com/conduktor/kafka-data-generator) Rust library to schedule and encode each stream. Define consumer groups in `processors`.

![Consumer lag measured on Redpanda. The invoice-service group falls 38 records behind during the burst, then catches up.](assets/consumer-lag.png)

In this Redpanda run, `invoice-service` fell 38 records behind and caught up after 114 seconds. The graph shows the total lag across three partitions, sampled every three seconds.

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
        { "shape": "constant", "seconds": 10, "rate": 8 },
        { "shape": "sine", "seconds": 75, "base": 1, "peak": 9, "period_ms": 75000 }
      ]
    },
    {
      "topic": "delivery.events",
      "key": "tracking_id",
      "encoding": { "type": "json" },
      "source": {
        "type": "lifecycle",
        "steps": [
          {
            "value": { "tracking_id": "parcel-{{run}}-{{entity}}", "status": "PICKED_UP", "time_ms": "{{event_ms}}" }
          },
          {
            "after_ms": 500,
            "delay_ms": 2300,
            "duplicates": 1,
            "value": { "tracking_id": "parcel-{{run}}-{{entity}}", "status": "IN_TRANSIT", "time_ms": "{{event_ms}}" }
          },
          {
            "after_ms": 1500,
            "value": { "tracking_id": "parcel-{{run}}-{{entity}}", "status": "DELIVERED", "time_ms": "{{event_ms}}" }
          }
        ]
      },
      "stages": [
        { "shape": "constant", "seconds": 60, "rate": 1 }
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
    },
    {
      "group": "sales-audit",
      "input": "merchants.sales",
      "instances": 1,
      "output": "sales.audited",
      "dlq": "sales.audited.dlq",
      "max_per_second": 15,
      "require": { "merchant_id": "string", "amount_cents": "positive_integer" },
      "value": { "merchant_id": "{{source.merchant_id}}", "amount_cents": "{{source.amount_cents}}" }
    },
    {
      "group": "sales-analytics",
      "input": "merchants.sales",
      "instances": 3,
      "output": "sales.indexed",
      "dlq": "sales.indexed.dlq",
      "max_per_second": 5,
      "require": { "merchant_id": "string", "amount_cents": "positive_integer" },
      "value": { "merchant_id": "{{source.merchant_id}}", "amount_cents": "{{source.amount_cents}}" }
    }
  ]
}
```

</details>

The `0.2.0` image includes the earlier three-stream demo. Export and validate that version offline.

```sh
image=conduktor/kafka-workload-simulator:0.2.0
docker run --rm "$image" example > workload.json
docker run --rm -i "$image" plan - < workload.json
```

## Run the demo

Pass the checkout's `demo.json` on stdin to run all four streams with one simulator.

```sh
git clone https://github.com/conduktor/kafka-workload-simulator.git
cd kafka-workload-simulator
docker compose up -d --wait redpanda
docker compose run --rm -T simulator run - < demo.json
```

In another terminal in the same directory, compare lag by partition during a peak and after it subsides.

```sh
docker compose exec redpanda rpk group describe sales-audit sales-analytics invoice-service
```

Stop the simulator with Ctrl+C. Use `docker compose down -v` to remove the broker and its data.

## Replay a failed request

One in five invoice requests has a string where the processor expects a positive integer. The dead-letter topic keeps the original bytes and key. Headers record the error and the source topic, partition and offset.

```sh
docker compose exec redpanda rpk topic consume invoices.dlq -o start -n 1
```

Keep the key, change `"amount_cents": "1799"` to `"amount_cents": 1799` and produce the corrected JSON to `invoices.requested`. Look for that key in `invoices.issued`. The processor commits the input offset after Kafka acknowledges the result or the dead-letter record. A crash between those steps can produce duplicates.

You can also trace an order from `orders.created` through a declined payment and its retry to `shipments.dispatched`. Compare three Avro writer schemas on `payments.transactions` or inspect keyed tombstones on `inventory.stock`.

## Run a faster consumer

From the Compose directory, use `jq` to raise the limit. Stop the original simulator before starting the new one so they don't share a consumer group.

```sh
jq '.processors[0].max_per_second = 3' demo.json > faster.json
docker compose run --rm --no-deps -T simulator plan - < faster.json
docker compose run --rm -T simulator run - < faster.json
```

For other load profiles, combine ramps, steps, bursts, sine waves, Gaussian peaks and pauses. Use `describe` for a machine-readable list of commands and connection settings.

For another test cluster, set `KAFKA_BOOTSTRAP_SERVERS` and, for Avro, `KAFKA_SCHEMA_REGISTRY_URL`. The simulator uses the generator's [TLS, SASL and registry settings](https://github.com/conduktor/kafka-data-generator#connect-to-kafka). By default, topics must exist and Avro schemas are registered automatically. Use dedicated topics and group IDs. The simulator reads from the earliest available offset for new groups and resumes from committed offsets on restart.

## Contribute

A small workload that reproduces a specific Kafka behavior makes a useful test case. Run `cargo test --locked` for offline checks. For the broker test, run `docker build -t kafka-workload-simulator:local .` and `./smoke.sh` with Docker Compose, jq and GNU timeout.

[GitHub](https://github.com/conduktor/kafka-workload-simulator) · [Docker Hub](https://hub.docker.com/r/conduktor/kafka-workload-simulator) · [Apache 2.0](https://www.apache.org/licenses/LICENSE-2.0)
