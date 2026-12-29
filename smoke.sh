#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export SIMULATOR_IMAGE="${SIMULATOR_IMAGE:-kafka-workload-simulator:local}"
stack=(docker compose -p "simulator-test-$$" -f compose.yaml)
broker=("${stack[@]}" exec -T redpanda)
trap '"${stack[@]}" down -v' EXIT
trap '"${stack[@]}" logs --tail 30 simulator' ERR

docker run --rm --pull never "$SIMULATOR_IMAGE" example |
  docker run --rm --pull never -i "$SIMULATOR_IMAGE" plan - |
  jq -e '.streams[0].topics[1].writer_schemas == 3 and .processors[0].group == "invoice-service"'

"${stack[@]}" up --no-build --wait --wait-timeout 90 -d simulator
# Wait for provisioning before a reader can accidentally auto-create a topic.
"${broker[@]}" curl -fs --retry 20 --retry-delay 1 --retry-all-errors \
  http://localhost:8081/subjects/payments.transactions-value/versions/3 | jq -e '.version == 3'
consume() {
  local topic=$1 count=$2
  shift 2
  timeout 35 "${broker[@]}" rpk topic consume "$topic" -o start -n "$count" "$@"
}
# A failed invoice stays editable, with its source coordinates in Kafka headers.
failed=$(consume invoices.dlq 1)
jq -e '(.value | fromjson | .amount_cents | type) == "string" and
  (.headers | from_entries | (.error | contains("amount_cents")) and
    .["source-topic"] == "invoices.requested" and has("source-partition") and has("source-offset"))' <<< "$failed"
key=$(jq -r '.key' <<< "$failed")
jq -c '.value | fromjson | .amount_cents |= tonumber' <<< "$failed" |
  "${broker[@]}" rpk topic produce invoices.requested -k "$key"

consume inventory.stock 9 | jq -se 'any(has("value") | not)'
"${broker[@]}" rpk topic describe inventory.stock -c | grep -E '^cleanup.policy +compact,delete'
consume payments.transactions 24 --use-schema-registry=value -f '%v\n' |
  jq -se 'any(.payment_method == "card") and any(has("payment_method") | not)'
"${broker[@]}" rpk group describe invoice-service --format json |
  jq -e '.[0].members == 1 and any(.[0].partitions[]; .current_offset > 0)'

# Poll for a correlated result even if it is queued behind the initial burst.
check_invoice() {
  for _ in {1..45}; do
    if "${broker[@]}" rpk topic consume invoices.issued -o :end |
      jq -se --arg key "$key" 'any(.key == $key and (.value | fromjson | .invoice_id == ("inv-" + $key)))' >/dev/null; then
      return 0
    fi
    sleep 1
  done
  echo "No issued invoice for $key" >&2
  return 1
}
check_invoice

# A hard exit leaves a stale group member and stalls the replacement until session timeout.
"${stack[@]}" restart -t 5 simulator
timeout 20 "${broker[@]}" rpk topic consume invoices.issued -o end -n 2 | jq -se 'length == 2'
"${broker[@]}" rpk group describe invoice-service --format json |
  jq -e '.[0].members == 1 and .[0].state == "Stable"'
timeout 30 "${broker[@]}" rpk topic consume payments.transactions -o end -n 1 --use-schema-registry=value
"${broker[@]}" curl -fsS http://localhost:8081/subjects/payments.transactions-value/versions |
  jq -e '. == [1,2,3]'
