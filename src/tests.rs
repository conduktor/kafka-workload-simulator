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
