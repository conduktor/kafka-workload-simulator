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
    child.stdin.take().unwrap().write_all(input).unwrap();
    child.wait_with_output().unwrap()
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
