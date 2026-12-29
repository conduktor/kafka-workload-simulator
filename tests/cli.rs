use serde_json::Value;
use std::{
    io::Write,
    process::{Command, Output, Stdio},
};

fn cli(args: &[&str], input: &[u8]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_kafka-workload-simulator"))
        .env_clear()
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let write = child.stdin.take().unwrap().write_all(input);
    let output = child.wait_with_output().unwrap();
    // Argument validation can reject a command before reading its stdin.
    if let Err(error) = write {
        assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
        assert!(!output.status.success());
    }
    output
}

fn json(output: Output) -> Value {
    assert!(output.status.success() && output.stderr.is_empty());
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn agents_can_edit_and_plan_offline() {
    let contract = json(cli(&["describe"], &[]));
    assert_eq!(contract["version"], env!("CARGO_PKG_VERSION"));
    let mut example = json(cli(&["example"], &[]));
    let plan = json(cli(&["plan", "-"], &serde_json::to_vec(&example).unwrap()));
    assert_eq!(plan, json(cli(&["plan", "demo"], &[])));
    example["processors"][0]["max_per_second"] = 3.into();
    let faster = json(cli(&["plan", "-"], &serde_json::to_vec(&example).unwrap()));
    assert_eq!(faster["processors"][0]["max_per_second"], 3);
    assert_eq!(faster["streams"], plan["streams"]);
}

#[test]
fn run_rejects_invalid_input_before_connecting() {
    for args in [["plan", "-"], ["run", "-"]] {
        let output = cli(&args, br#"{"streams":[]}"#);
        assert!(!output.status.success() && output.stdout.is_empty());
        assert!(String::from_utf8_lossy(&output.stderr).contains("at least one stream"));
    }
    let output = cli(&["run"], &[]);
    assert!(!output.status.success() && output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("KAFKA_BOOTSTRAP_SERVERS"));
}

#[test]
fn every_builtin_is_editable_and_has_a_valid_plan() {
    let contract = json(cli(&["describe"], &[]));
    let names = contract["examples"].as_array().unwrap();
    assert!(names.len() >= 7);
    for entry in names {
        let name = entry.as_str().unwrap();
        let spec = cli(&["example", name], &[]);
        let plan = json(cli(&["plan", "-"], &spec.stdout));
        assert_eq!(plan, json(cli(&["plan", name], &[])));
        if name == "demo" {
            assert!(plan["duration_ms"].is_null());
        } else {
            assert!(plan["duration_ms"].as_u64().unwrap() > 0);
            assert!(!plan["assertions"].as_array().unwrap().is_empty());
        }
    }
}

#[test]
fn durations_use_explicit_units_and_override_workload_defaults() {
    let plan = json(cli(
        &["plan", "rebalance", "--duration", "30s", "--drain", "50ms"],
        &[],
    ));
    assert_eq!(plan["duration_ms"], 30_000);
    assert_eq!(plan["drain_ms"], 50);
    for args in [
        &["run", "--duration", "1"][..],
        &["run", "--duration", "0s"],
        &["run", "--duration", "-1ms"],
        &["run", "--duration", "18446744073709551615s"],
        &["run", "--duration", "1s", "--duration", "1s"],
        &["run", "rebalance", "--duration", "5s"],
        &["run", "--drain", "1s"],
        &["run", "--duration"],
        &["example", "nonexistent"],
    ] {
        let output = cli(args, &[]);
        assert!(!output.status.success() && output.stdout.is_empty());
        assert!(!String::from_utf8_lossy(&output.stderr).contains("KAFKA_BOOTSTRAP_SERVERS"));
    }
}
