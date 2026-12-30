use super::*;
use serde_json::Value;

fn demo() -> Value {
    serde_json::from_str(DEMO).unwrap()
}

#[test]
fn invoice_backlog_grows_then_drains_in_one_cycle() -> Result<()> {
    let workload = Workload::parse(DEMO)?;
    let checkout = &workload.streams[0];
    let processor = &workload.processors[0];
    let input = checkout.output_index(&processor.input)?;
    let records = checkout
        .records(Limit::Default, 42)
        .collect::<Result<Vec<_>>>()?;
    let requests: Vec<_> = records.iter().filter(|r| r.output == input).collect();
    let capacity = serde_json::to_value(processor)?["max_per_second"]
        .as_u64()
        .unwrap();
    let peak = requests
        .iter()
        .filter(|r| r.at.as_millis() <= 42000)
        .count();
    assert_eq!(peak, 80);
    assert!(peak as u64 > 42 * capacity);
    assert_eq!(requests.len(), 140);
    assert!((requests.len() as u64) < 168 * capacity);
    assert_eq!(
        requests
            .iter()
            .filter(|r| r.value["amount_cents"].is_string())
            .count(),
        28
    );
    let key = &requests[0].key;
    for topic in [
        "orders.created",
        "payments.transactions",
        "shipments.dispatched",
    ] {
        let output = checkout.output_index(topic)?;
        assert!(records.iter().any(|r| r.output == output && &r.key == key));
    }
    Ok(())
}

#[test]
fn sales_burst_overloads_one_member_despite_equal_group_capacity() -> Result<()> {
    let workload = Workload::load(DEMO, Some(30_000), None)?;
    let sales = &workload.streams[2];
    for (group, members, rate) in [("sales-audit", 1, 15), ("sales-analytics", 3, 5)] {
        let p = workload
            .processors
            .iter()
            .find(|p| p.group == group)
            .expect(group);
        assert_eq!(p.input, "merchants.sales");
        assert_eq!(p.instances, members);
        assert_eq!(serde_json::to_value(p)?["max_per_second"], rate);
    }
    let records = sales
        .records(Limit::Default, 42)
        .collect::<Result<Vec<_>>>()?;
    let burst = records.iter().take_while(|r| r.at.as_millis() <= 10_000);
    assert_eq!(burst.clone().count(), 80);
    assert_eq!(burst.filter(|r| r.key == "merchant-hub").count(), 64);
    Ok(())
}

#[test]
fn each_delivery_has_a_duplicated_late_transit_event() -> Result<()> {
    let workload = Workload::parse(DEMO)?;
    let deliveries = &workload.streams[3];
    let mut parcels = std::collections::BTreeMap::new();
    for record in deliveries.records(Limit::Default, 42) {
        let record = record?;
        assert_eq!(record.value["tracking_id"], record.key);
        parcels
            .entry(record.key)
            .or_insert_with(Vec::new)
            .push(record.value);
    }
    assert_eq!(parcels.len(), 60);
    for events in parcels.values() {
        assert_eq!(events.len(), 4);
        assert_eq!(events[0]["status"], "PICKED_UP");
        assert_eq!(events[1]["status"], "DELIVERED");
        assert_eq!(events[2]["status"], "IN_TRANSIT");
        assert_eq!(events[2], events[3]);
        assert!(events[2]["time_ms"].as_u64().unwrap() < events[1]["time_ms"].as_u64().unwrap());
    }
    Ok(())
}

#[test]
fn all_writer_schemas_are_checked_before_connecting() -> Result<()> {
    let mut input = demo();
    let plan = Workload::parse(DEMO)?.streams[0].plan();
    assert_eq!(plan["topics"][1]["writer_schemas"], 3);
    input["streams"][0]["outputs"][1]["encoding"]["revisions"][1]["fields"][0]["type"] =
        json!("boolean");
    assert!(Workload::parse(&input.to_string()).is_err());
    Ok(())
}

#[test]
fn processor_destinations_and_groups_are_unambiguous() {
    for (field, value) in [
        ("input", json!("payments.transactions")),
        ("input", json!("inventory.stock")),
        ("input", json!("unknown")),
        ("group", json!("")),
        ("output", json!("invoices.requested")),
        ("output", json!("invoices.dlq")),
        ("dlq", json!("bad/topic")),
        ("max_per_second", json!(0)),
        ("value", json!({"copy":"{{source.typo}}"})),
        ("require", json!({"amount":"unknown_type"})),
    ] {
        let mut input = demo();
        input["processors"][0][field] = value;
        assert!(Workload::parse(&input.to_string()).is_err(), "{field}");
    }
    let mut input = demo();
    let mut duplicate = input["processors"][0].clone();
    duplicate["output"] = json!("another.result");
    duplicate["dlq"] = json!("another.dlq");
    input["processors"].as_array_mut().unwrap().push(duplicate);
    assert!(Workload::parse(&input.to_string()).is_err());
    let mut input = demo();
    input["streams"][1]["topic"] = json!("orders.created");
    assert!(Workload::parse(&input.to_string()).is_err());
}

#[test]
fn independent_generator_scenarios_work_unchanged_without_processors() -> Result<()> {
    let scenario: Value = serde_json::from_str(kafka_data_generator::PAYMENTS)?;
    let config = json!({"streams":[scenario]});
    assert!(Workload::parse(&config.to_string())?.processors.is_empty());
    assert!(Workload::parse(r#"{"streams":[]}"#).is_err());
    Ok(())
}

#[test]
fn independent_incidents_can_overlap_across_members_only() -> Result<()> {
    let mut input: Value = serde_json::from_str(example("rebalance").unwrap())?;
    let first = json!({"type":"pause","at_ms":1000,"duration_ms":5000,"instance":0});
    let second =
        json!({"type":"slowdown","at_ms":1500,"duration_ms":2000,"instance":1,"max_per_second":2});
    input["processors"][0]["incidents"] = json!([first, second]);
    Workload::parse(&input.to_string())?;
    for invalid in [
        json!({"instance":0}),
        json!({"instance":3}),
        json!({"instance":null}),
        json!({"duration_ms":0}),
        json!({"at_ms":u64::MAX}),
        json!({"type":"restart"}),
        json!({"type":"unsupported"}),
        json!({"max_per_second":0}),
        json!({"max_per_second":20}),
        json!({"max_per_second":null}),
        json!({"unexpected":true}),
    ] {
        let mut spec = input.clone();
        spec["processors"][0]["incidents"][1]
            .as_object_mut()
            .unwrap()
            .extend(invalid.as_object().unwrap().clone());
        assert!(Workload::parse(&spec.to_string()).is_err(), "{invalid}");
    }
    Ok(())
}

#[test]
fn reject_invalid_groups_assertions_and_silent_noops() -> Result<()> {
    let mut input: Value = serde_json::from_str(example("pause-recovery").unwrap())?;
    for invalid in [
        json!({"metric":"unknown","group":"fulfillment","max":0}),
        json!({"metric":"dlq","group":"unknown","max":0}),
        json!({"metric":"dlq","group":"fulfillment"}),
        json!({"metric":"dlq","group":"fulfillment","min":3,"max":2}),
        json!({"metric":"dlq","group":"fulfillment","min":0,"extra":7}),
    ] {
        let mut spec = input.clone();
        spec["assertions"] = json!([invalid]);
        assert!(Workload::parse(&spec.to_string()).is_err());
    }
    for invalid in [0, 33] {
        let mut spec = input.clone();
        spec["processors"][0]["instances"] = json!(invalid);
        assert!(Workload::parse(&spec.to_string()).is_err());
    }
    input["duration_ms"] = Value::Null;
    input["drain_ms"] = json!(0);
    assert!(Workload::parse(&input.to_string()).is_err());
    Ok(())
}
