mod processor;

use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::{collections::HashSet, env, fs, io, process::ExitCode, sync::mpsc, thread};

use kafka_data_generator::{
    Limit, Result, client, kafka,
    scenario::{Scenario, validate_topic},
};
use processor::Processor;
use serde::Deserialize;
use serde_json::json;
use signal_hook::{
    consts::{SIGINT, SIGTERM},
    iterator::Signals,
};

const DEMO: &str = include_str!("../demo.json");
const HELP: &str = "\
Kafka Workload Simulator

  --version             Print the simulator version
  describe              Print commands and requirements as JSON
  example               Print the editable demo workload
  plan [WORKLOAD]       Validate offline and print one cycle per stream as JSON
  run [WORKLOAD]        Run all streams and consumer groups until stopped

WORKLOAD is demo (default), a JSON file or - for stdin.
Set KAFKA_BOOTSTRAP_SERVERS and, for Avro, KAFKA_SCHEMA_REGISTRY_URL.
KAFKA_TOPIC_MODE defaults to existing. Use demo only on a local test cluster.";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Workload {
    streams: Vec<Scenario>,
    #[serde(default)]
    processors: Vec<Processor>,
}

impl Workload {
    fn parse(input: &str) -> Result<Self> {
        let workload: Self = serde_json::from_str(input)?;
        if workload.streams.is_empty() {
            return Err("expected at least one stream".into());
        }
        let mut topics = HashSet::new();
        let mut inputs = HashSet::new();
        for output in workload.streams.iter().flat_map(|s| &s.outputs) {
            if !topics.insert(&output.topic) {
                return Err(format!("duplicate topic '{}'", output.topic).into());
            }
            if output.schemas().next().is_none() && !output.compact {
                inputs.insert(&output.topic);
            }
        }
        let mut groups = HashSet::new();
        for processor in &workload.processors {
            processor.validate()?;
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

    fn run(self) -> Result<()> {
        let mut signals = Signals::new([SIGINT, SIGTERM])?;
        let config = client()?;
        let streams = self
            .streams
            .iter()
            .flat_map(|s| &s.outputs)
            .map(|o| (o.topic.as_str(), o.compact));
        let destinations = self
            .processors
            .iter()
            .flat_map(|p| [(p.output.as_str(), false), (p.dlq.as_str(), false)]);
        kafka::create_topics(&config, streams.chain(destinations))?;
        let prepared = self
            .streams
            .into_iter()
            .map(kafka::Stream::prepare)
            .collect::<Result<Vec<_>>>()?;
        let consumers = self
            .processors
            .iter()
            .map(|p| p.subscribe(config.clone()))
            .collect::<Result<Vec<_>>>()?;
        let producer = kafka::producer(config)?;
        // All streams and processors share one producer. A failed worker fails the container.
        let (tx, rx) = mpsc::channel();
        let shutdown = tx.clone();
        thread::spawn(move || {
            if signals.forever().next().is_some() {
                let _ = shutdown.send(Ok(()));
            }
        });
        for stream in prepared {
            let (tx, producer) = (tx.clone(), producer.clone());
            thread::spawn(move || {
                let error = match stream.publish(&producer, Limit::Continuous) {
                    Ok(()) => "continuous stream stopped unexpectedly".to_owned(),
                    Err(error) => error.to_string(),
                };
                let _ = tx.send(Err(error));
            });
        }
        // Let each in-flight request finish, then drop its consumer and leave the group
        // before the process exits. A replacement can resume without a session timeout.
        let stopping = AtomicBool::new(false);
        thread::scope(|scope| {
            for (processor, consumer) in self.processors.into_iter().zip(consumers) {
                let (tx, producer, stopping) = (tx.clone(), producer.clone(), &stopping);
                scope.spawn(move || {
                    if let Err(error) = processor.run(consumer, producer, stopping) {
                        let _ = tx.send(Err(error.to_string()));
                    }
                });
            }
            drop(tx);
            let result = rx.recv();
            stopping.store(true, Ordering::Relaxed);
            result??;
            Ok(())
        })
    }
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
                "input": "demo (default), JSON file or - for stdin",
                "offline": {
                    "example": "editable workload JSON",
                    "plan [WORKLOAD]": "validate each stream and processor, report one cycle per stream"
                },
                "kafka": {
                    "run [WORKLOAD]": "repeat streams, join the configured groups and commit offsets until stopped"
                },
                "environment": {
                    "brokers": "KAFKA_BOOTSTRAP_SERVERS",
                    "avro_registry": "KAFKA_SCHEMA_REGISTRY_URL",
                    "topic_mode": "KAFKA_TOPIC_MODE defaults to existing. Use demo only on a local cluster."
                },
                "processors": {
                    "input": "non-compacted JSON stream",
                    "rules": ["string", "positive_integer"],
                    "delivery": "at least once, original key preserved on output and DLQ"
                }
            })
        )?,
        Some("example") if args.len() == 1 => write!(out, "{DEMO}")?,
        Some(command @ ("plan" | "run")) if args.len() <= 2 => {
            let input = match args.get(1).map(String::as_str) {
                Some("-") => io::read_to_string(io::stdin())?,
                None | Some("demo") => DEMO.to_owned(),
                Some(file) => fs::read_to_string(file)?,
            };
            let workload = Workload::parse(&input)?;
            if command == "run" {
                return workload.run();
            }
            writeln!(
                out,
                "{}",
                json!({
                    "streams": workload.streams.iter().map(Scenario::plan).collect::<Vec<_>>(),
                    "processors": workload.processors,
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
