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
# Reconstruct one parcel by Kafka offset, independently of cross-partition fetch order.
consume delivery.events 24 | jq -se 'group_by(.key) | any(.[];
  sort_by(.offset) | map(.value | fromjson) |
  map(.status) == ["PICKED_UP", "DELIVERED", "IN_TRANSIT", "IN_TRANSIT"]
  and .[2] == .[3] and .[2].time_ms < .[1].time_ms)'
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
timeout 30 "${broker[@]}" rpk topic consume payments.transactions -o end -n 1 --use-schema-registry=value
"${broker[@]}" curl -fsS http://localhost:8081/subjects/payments.transactions-value/versions |
  jq -e '. == [1,2,3]'
for topic in sales.audited sales.indexed; do
  timeout 20 "${broker[@]}" rpk topic consume "$topic" -o end -n 1 |
    jq -e '.key == (.value | fromjson | .merchant_id)'
done
# A member can forward a sale before it commits, or before the other members join.
check_groups() {
  local groups
  for _ in {1..20}; do
    groups=$("${broker[@]}" rpk group describe invoice-service sales-audit sales-analytics --format json)
    if jq -e 'any(.[]; .group_name == "invoice-service" and .members == 1)
      and any(.[]; .group_name == "sales-audit" and .members == 1)
      and any(.[]; .group_name == "sales-analytics" and .members == 3)
      and all(.[]; .state == "Stable" and any(.partitions[]; .current_offset > 0))' \
      <<< "$groups" >/dev/null; then
      return 0
    fi
    sleep 1
  done
  echo "Consumer groups did not stabilize after restart: $groups" >&2
  return 1
}
check_groups

# Exercise real group membership and committed offsets in a single simulator container.
simulator=("${stack[@]}" run --rm --no-deps -T simulator)
for scenario in independent-consumers zero-lag-rejections hot-partition pause-recovery rebalance slow-consumer; do
  report=$(timeout 75 "${simulator[@]}" run "$scenario")
  jq -e '.passed and (.assertions | length > 0) and all(.assertions[]; .passed)
    and all(.groups[]; (.partitions | length) == 3)' <<< "$report"
  case "$scenario" in
    rebalance)
      jq -e '.groups[0].members[1] | .restarts == 1 and .assignments >= 2' <<< "$report" ;;
    pause-recovery)
      jq -e '.groups[0] | .recovery_ms > 0 and .members[0].assignments == 1' <<< "$report" ;;
    hot-partition)
      jq -e '[.groups[0].partitions[].final_lag | select(. > 40)] | length == 1' <<< "$report" ;;
    zero-lag-rejections)
      consume parcels.rejected 10 | jq -se 'length == 10 and all(.[]; (.value | fromjson).weight_g == "820")'
      "${broker[@]}" rpk group describe shipping-rates --format json |
        jq -e 'all(.[0].partitions[]; .current_offset == .log_end_offset)' ;;
  esac
done

# A failed assertion must still emit one parseable report while exiting nonzero.
if report=$(jq '.assertions = [{"group":"shipping-rates","metric":"dlq","max":0}]' scenarios/zero-lag-rejections.json |
  timeout 40 "${simulator[@]}" run - --duration 3s --drain 10s); then
  echo "Expected DLQ assertion to fail" >&2
  exit 1
fi
jq -e '.passed == false and .assertions[0].actual > 0 and .assertions[0].passed == false' <<< "$report"
