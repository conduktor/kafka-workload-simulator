mod incident;
mod processor;
mod report;
mod runner;

use std::io::Write;
use std::{collections::HashSet, env, fs, io, process::ExitCode};

#[cfg(test)]
use kafka_data_generator::Limit;
use kafka_data_generator::{
    Result,
    scenario::{Scenario, validate_topic},
};
use processor::Processor;
use report::Assertion;
use serde::Deserialize;
use serde_json::json;

const DEMO: &str = include_str!("../demo.json");
const EXAMPLES: &[(&str, &str)] = &[
    ("demo", DEMO),
    (
        "hot-partition",
        include_str!("../scenarios/hot-partition.json"),
    ),
    (
        "independent-consumers",
        include_str!("../scenarios/independent-consumers.json"),
    ),
    (
        "pause-recovery",
        include_str!("../scenarios/pause-recovery.json"),
    ),
    ("rebalance", include_str!("../scenarios/rebalance.json")),
    (
        "slow-consumer",
        include_str!("../scenarios/slow-consumer.json"),
    ),
    (
        "zero-lag-rejections",
        include_str!("../scenarios/zero-lag-rejections.json"),
    ),
];

fn example(name: &str) -> Option<&'static str> {
    EXAMPLES
        .iter()
        .find(|(label, _)| name == *label)
        .map(|(_, text)| *text)
}

const HELP: &str = "\
Kafka Workload Simulator

  --version             Print the simulator version
  describe              Print commands and requirements as JSON
  example [NAME]        Print an editable workload (default demo)
  plan [WORKLOAD]       Validate offline and print one cycle per stream as JSON
  run [WORKLOAD]        Run streams and groups, repeating until stopped by default
    [--duration 30s] [--drain 10s]   Stop producing, then allow offsets to catch up

WORKLOAD is a JSON file, - for stdin, or a built-in example:
  demo (default), independent-consumers, zero-lag-rejections, hot-partition,
  pause-recovery, rebalance, slow-consumer.
Bounded workloads emit one JSON report. Failed assertions exit nonzero.
Set KAFKA_BOOTSTRAP_SERVERS and, for Avro, KAFKA_SCHEMA_REGISTRY_URL.
KAFKA_TOPIC_MODE defaults to existing. Use demo only on a local test cluster.";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Workload {
    streams: Vec<Scenario>,
    #[serde(default)]
    processors: Vec<Processor>,
    duration_ms: Option<u64>,
    #[serde(default)]
    drain_ms: u64,
    #[serde(default)]
    assertions: Vec<Assertion>,
}

impl Workload {
    #[cfg(test)]
    fn parse(input: &str) -> Result<Self> {
        Self::load(input, None, None)
    }

    fn load(input: &str, duration_ms: Option<u64>, drain_ms: Option<u64>) -> Result<Self> {
        let mut workload: Self = serde_json::from_str(input)?;
        workload.duration_ms = duration_ms.or(workload.duration_ms);
        workload.drain_ms = drain_ms.unwrap_or(workload.drain_ms);
        if workload.duration_ms == Some(0) {
            return Err("duration must be positive".into());
        }
        if workload.duration_ms.is_none()
            && (workload.drain_ms != 0 || !workload.assertions.is_empty())
        {
            return Err("drain and assertions require a duration".into());
        }
        for check in &workload.assertions {
            check.validate(&workload.processors)?;
        }
        if workload.streams.is_empty() {
            return Err("expected at least one stream".into());
        }
        let mut topics = HashSet::new();
        let mut inputs = HashSet::new();
        for output in workload.streams.iter().flat_map(|s| &s.outputs) {
            if !topics.insert(&output.topic) {
                return Err(format!("duplicate topic '{}'", output.topic).into());
            }
            if output.is_json() && !output.compact {
                inputs.insert(&output.topic);
            }
        }
        let mut groups = HashSet::new();
        for processor in &workload.processors {
            processor.validate()?;
            if let Some(duration) = workload.duration_ms
                && processor.incidents.iter().any(|i| i.end() > duration)
            {
                return Err("incidents must end within the production duration".into());
            }
            if !inputs.contains(&processor.input) {
                return Err(
                    format!("'{}' must be a non-compacted JSON stream", processor.input).into(),
                );
            }
            if !groups.insert(&processor.group) {
                return Err(format!("duplicate group '{}'", processor.group).into());
            }
            for topic in [&processor.output, &processor.dlq] {
                validate_topic(topic)?;
                if !topics.insert(topic) {
                    return Err(format!("duplicate topic '{topic}'").into());
                }
            }
        }
        Ok(workload)
    }
}

fn millis(s: &str) -> Result<u64> {
    let (n, factor) = if let Some(n) = s.strip_suffix("ms") {
        (n, 1)
    } else {
        (s.strip_suffix('s').ok_or("duration needs ms or s")?, 1000)
    };
    n.parse::<u64>()?
        .checked_mul(factor)
        .ok_or_else(|| "duration overflow".into())
}

fn run() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    let mut out = io::stdout();
    match args.first().map(String::as_str) {
        None | Some("-h" | "--help") if args.len() <= 1 => writeln!(out, "{HELP}")?,
        Some("-V" | "--version") if args.len() == 1 => {
            writeln!(out, "{}", env!("CARGO_PKG_VERSION"))?
        }
        Some("describe") if args.len() == 1 => writeln!(
            out,
            "{}",
            json!({
                "version": env!("CARGO_PKG_VERSION"),
                "input": "example name (default demo), JSON file or - for stdin",
                "examples": EXAMPLES.iter().map(|(name,_)| name).collect::<Vec<_>>(),
                "bounds": "duration_ms of production, then up to drain_ms to catch up. CLI overrides accept ms or s",
                "assertions": {
                    "fields": ["group", "metric", "min and/or max (inclusive)"],
                    "metrics": ["accepted","dlq","peak_lag","final_lag","max_partition_lag","assignments","restarts","active_members"],
                    "result": "one JSON report per bounded run, nonzero exit on failure"
                },
                "offline": {
                    "example [NAME]": "editable workload JSON",
                    "plan [WORKLOAD]": "validate each stream and processor, report one cycle per stream"
                },
                "kafka": {
                    "run [WORKLOAD] [--duration 30s] [--drain 10s]": "repeat streams and commit offsets until duration or signal"
                },
                "environment": {
                    "brokers": "KAFKA_BOOTSTRAP_SERVERS",
                    "avro_registry": "KAFKA_SCHEMA_REGISTRY_URL",
                    "topic_mode": "KAFKA_TOPIC_MODE defaults to existing. Use demo only on a local cluster."
                },
                "processors": {
                    "input": "non-compacted JSON stream",
                    "rules": ["string", "positive_integer"],
                    "instances": "1 to 32 consumers per group, max_per_second per member",
                    "incidents": {"type":["pause","restart","slowdown"],"timing":["at_ms","duration_ms"],"instance":"zero-based, omit for the whole group", "slowdown":"supply a lower max_per_second"},
                    "delivery": "at least once, original key preserved on output and DLQ"
                }
            })
        )?,
        Some("example") if args.len() <= 2 => {
            let name = args.get(1).map(String::as_str).unwrap_or("demo");
            write!(
                out,
                "{}",
                example(name).ok_or("unknown example, see describe")?
            )?;
        }
        Some(command @ ("plan" | "run")) => {
            let mut args = args[1..].iter().map(String::as_str).peekable();
            let name = args.next_if(|s| !s.starts_with("--")).unwrap_or("demo");
            let (mut duration, mut drain) = (None, None);
            while let Some(flag) = args.next() {
                let n = millis(args.next().ok_or("missing duration")?)?;
                match flag {
                    "--duration" if duration.is_none() => duration = Some(n),
                    "--drain" if drain.is_none() => drain = Some(n),
                    _ => return Err("unexpected or duplicate option".into()),
                }
            }
            let input = match (name, example(name)) {
                (_, Some(example)) => example.to_owned(),
                ("-", None) => io::read_to_string(io::stdin())?,
                (file, None) => fs::read_to_string(file)?,
            };
            let workload = Workload::load(&input, duration, drain)?;
            if command == "run" {
                if let Some(report) = runner::run(workload)? {
                    writeln!(out, "{report}")?;
                    if report["passed"] != true {
                        return Err("workload assertions failed or run interrupted".into());
                    }
                }
                return Ok(());
            }
            writeln!(
                out,
                "{}",
                json!({
                    "streams": workload.streams.iter().map(Scenario::plan).collect::<Vec<_>>(),
                    "processors": workload.processors,
                    "duration_ms":workload.duration_ms,
                    "drain_ms":workload.drain_ms,
                    "assertions":workload.assertions,
                })
            )?;
        }
        _ => return Err("unexpected arguments, see --help".into()),
    }
    Ok(())
}

fn main() -> ExitCode {
    if let Err(error) = run() {
        if error
            .downcast_ref::<io::Error>()
            .is_some_and(|e| e.kind() == io::ErrorKind::BrokenPipe)
        {
            return ExitCode::SUCCESS;
        }
        eprintln!("kafka-workload-simulator: {error}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests;
