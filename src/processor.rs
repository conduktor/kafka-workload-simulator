use std::{
    collections::BTreeMap,
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use crate::incident::{self, Action, Incident};
use futures_executor::block_on;
use kafka_data_generator::{Result, scenario::project};
use rdkafka::{
    ClientConfig, Message,
    client::ClientContext,
    consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance},
    error::{KafkaError, RDKafkaErrorCode},
    message::{Header, OwnedHeaders},
    producer::{FutureProducer, FutureRecord},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Field {
    String,
    PositiveInteger,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Processor {
    pub group: String,
    pub input: String,
    pub output: String,
    pub dlq: String,
    max_per_second: NonZeroU32,
    #[serde(default = "one")]
    pub instances: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub incidents: Vec<Incident>,
    require: BTreeMap<String, Field>,
    value: Value,
}

fn one() -> u32 {
    1
}

#[derive(Serialize, Default)]
pub struct MemberStats {
    pub instance: u32,
    pub accepted: u64,
    pub dlq: u64,
    pub assignments: u64,
    pub restarts: u64,
    pub incidents: u64,
}

struct Membership {
    assignments: Arc<AtomicU64>,
    paused: Arc<AtomicBool>,
    pause_failed: AtomicBool,
}

impl ClientContext for Membership {}
impl ConsumerContext for Membership {
    fn post_rebalance(&self, consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        if let Rebalance::Assign(partitions) = rebalance {
            if partitions.count() > 0 {
                self.assignments.fetch_add(1, Ordering::Relaxed);
            }
            if self.paused.load(Ordering::Relaxed) {
                // A reassignment during a pause must not advance the new partitions.
                if let Err(error) = consumer.pause(partitions) {
                    self.pause_failed.store(true, Ordering::Release);
                    eprintln!("cannot pause assigned partitions: {error}");
                }
            }
        }
    }
}

pub(crate) fn transient(error: &KafkaError) -> bool {
    use RDKafkaErrorCode::*;
    !matches!(error, KafkaError::MessageConsumptionFatal(_))
        && matches!(
            error.rdkafka_error_code(),
            Some(
                BrokerTransportFailure
                    | AllBrokersDown
                    | OperationTimedOut
                    | RequestTimedOut
                    | CoordinatorLoadInProgress
                    | CoordinatorNotAvailable
                    | NotCoordinator
                    | WaitingForCoordinator
                    | RebalanceInProgress
                    | IllegalGeneration
                    | UnknownMemberId
                    | LeaderNotAvailable
                    | NotLeaderForPartition
            )
        )
}

impl Processor {
    pub fn validate(&self) -> Result<()> {
        if self.group.trim().is_empty() || self.require.is_empty() || !self.value.is_object() {
            return Err("processor needs a group, required fields and an output object".into());
        }
        if !(1..=32).contains(&self.instances) {
            return Err("instances must be between 1 and 32".into());
        }
        incident::validate(&self.incidents, self.instances, self.max_per_second)?;
        // Every template reference must be covered by a rule before we consume anything.
        let fields = self
            .require
            .keys()
            .map(|name| (name.clone(), json!(1)))
            .collect();
        project(&mut self.value.clone(), &Value::Object(fields))
    }

    fn transform(&self, payload: &[u8]) -> Result<Vec<u8>> {
        let source: Value = serde_json::from_slice(payload)?;
        for (name, rule) in &self.require {
            let value = &source[name];
            match rule {
                Field::String if value.as_str().is_none_or(|v| v.trim().is_empty()) => {
                    return Err(format!("{name} must be a non-empty string").into());
                }
                Field::PositiveInteger if value.as_u64().unwrap_or(0) == 0 => {
                    return Err(format!("{name} must be a positive integer").into());
                }
                _ => {}
            }
        }
        let mut result = self.value.clone();
        project(&mut result, &source)?;
        Ok(serde_json::to_vec(&result)?)
    }

    fn forward(
        &self,
        message: &rdkafka::message::BorrowedMessage<'_>,
        producer: &FutureProducer,
    ) -> Result<bool> {
        let result = match message.payload() {
            Some(payload) => self.transform(payload),
            None => Err("expected JSON, received a tombstone".into()),
        };
        let mut record = match &result {
            Ok(bytes) => FutureRecord::<[u8], [u8]>::to(&self.output).payload(bytes),
            Err(error) => {
                let mut headers = OwnedHeaders::new();
                for (key, value) in [
                    ("error", error.to_string()),
                    ("source-topic", message.topic().to_owned()),
                    ("source-partition", message.partition().to_string()),
                    ("source-offset", message.offset().to_string()),
                ] {
                    headers = headers.insert(Header {
                        key,
                        value: Some(&value),
                    });
                }
                let mut record = FutureRecord::to(&self.dlq).headers(headers);
                if let Some(original) = message.payload() {
                    record = record.payload(original);
                }
                record
            }
        };
        if let Some(key) = message.key() {
            record = record.key(key);
        }
        // At least once. Never commit a request until the result or DLQ record is durable.
        let ack = producer.send_result(record).map_err(|(error, _)| error)?;
        block_on(ack)?.map_err(|(error, _)| error)?;
        Ok(result.is_ok())
    }

    fn subscribe(
        &self,
        mut config: ClientConfig,
        member: u32,
        membership: Membership,
    ) -> Result<BaseConsumer<Membership>> {
        let consumer: BaseConsumer<Membership> = config
            .set("group.id", &self.group)
            .set("client.id", format!("{}-{member}", self.group))
            .set("auto.offset.reset", "earliest")
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("queued.max.messages.kbytes", "256")
            .set("fetch.wait.max.ms", "100")
            .create_with_context(membership)?;
        consumer.subscribe(&[&self.input])?;
        Ok(consumer)
    }

    pub fn run(
        &self,
        member: u32,
        config: &ClientConfig,
        producer: &FutureProducer,
        start: Instant,
        stopping: &AtomicBool,
    ) -> Result<MemberStats> {
        const TICK: Duration = Duration::from_millis(25);
        let mut stats = MemberStats {
            instance: member,
            ..Default::default()
        };
        let assignments = Arc::new(AtomicU64::new(0));
        let paused = Arc::new(AtomicBool::new(false));
        let connect = || {
            self.subscribe(
                config.clone(),
                member,
                Membership {
                    assignments: assignments.clone(),
                    paused: paused.clone(),
                    pause_failed: AtomicBool::new(false),
                },
            )
        };
        let mut client = Some(connect()?);
        let mut next = start;
        let mut events = self
            .incidents
            .iter()
            .filter(|e| e.affects(member))
            .peekable();
        let mut active = false;
        eprintln!(
            "{}-{member} reading {} → {} or {}",
            self.group, self.input, self.output, self.dlq
        );
        while !stopping.load(Ordering::Relaxed) {
            let now = start.elapsed().as_millis() as u64;
            if let Some(event) = events.peek().filter(|e| now >= e.end()) {
                if !active {
                    return Err(format!(
                        "{}-{member} missed incident at {} ms",
                        self.group, event.at_ms
                    )
                    .into());
                }
                match event.action {
                    Action::Restart => client = Some(connect()?),
                    Action::Pause => {
                        paused.store(false, Ordering::Relaxed);
                        let consumer = client.as_ref().unwrap();
                        consumer.resume(&consumer.assignment()?)?;
                    }
                    Action::Slowdown => next = Instant::now(),
                }
                events.next();
                active = false;
                continue;
            }
            let event = events.peek().filter(|e| now >= e.at_ms);
            if let Some(event) = event.filter(|_| !active) {
                stats.incidents += 1;
                active = true;
                match event.action {
                    Action::Restart => {
                        // Dropping the client leaves the group. Rejoin from committed offsets.
                        drop(client.take());
                        stats.restarts += 1;
                    }
                    Action::Pause => {
                        paused.store(true, Ordering::Relaxed);
                        let consumer = client.as_ref().unwrap();
                        consumer.pause(&consumer.assignment()?)?;
                    }
                    Action::Slowdown => {}
                }
            }
            let Some(consumer) = &client else {
                thread::sleep(TICK);
                continue;
            };
            let wait = next.saturating_duration_since(Instant::now());
            if !wait.is_zero() {
                thread::sleep(wait.min(TICK));
                continue;
            }
            let polled = consumer.poll(TICK);
            if consumer.context().pause_failed.load(Ordering::Acquire) {
                return Err(
                    format!("{}-{member} could not pause after reassignment", self.group).into(),
                );
            }
            let Some(result) = polled else {
                continue;
            };
            let message = match result {
                Ok(message) => message,
                Err(e) if transient(&e) => {
                    eprintln!("{}-{member} retrying poll: {e}", self.group);
                    thread::sleep(TICK);
                    continue;
                }
                Err(e) => return Err(e.into()),
            };
            if paused.load(Ordering::Relaxed) {
                return Err(
                    format!("{}-{member} received a record while paused", self.group).into(),
                );
            }
            let rate = event
                .and_then(|e| e.max_per_second)
                .unwrap_or(self.max_per_second);
            next = Instant::now() + Duration::from_secs_f64(1.0 / f64::from(rate.get()));
            if self.forward(&message, producer)? {
                stats.accepted += 1;
            } else {
                stats.dlq += 1;
            }
            if let Err(error) = consumer.commit_message(&message, CommitMode::Sync) {
                if !transient(&error) {
                    return Err(error.into());
                }
                // Ownership may have changed. Never retry a stale offset after a rebalance.
                eprintln!("{}-{member} rejoining after commit: {error}", self.group);
                drop(message);
                drop(client.take());
                client = Some(connect()?);
            }
        }
        drop(client);
        stats.assignments = assignments.load(Ordering::Relaxed);
        Ok(stats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_corrected_requests_without_coercing_invalid_amounts() -> Result<()> {
        let processor = &crate::Workload::parse(crate::DEMO)?.processors[0];
        assert!(processor.transform(b"not json").is_err());
        assert!(processor.transform(b"{}").is_err());
        let mut request = json!({"order_id":"A", "currency":"EUR"});
        for bad in [json!("1799"), json!(0), json!(-1), json!(1.2), Value::Null] {
            request["amount_cents"] = bad;
            assert_eq!(
                processor
                    .transform(&serde_json::to_vec(&request)?)
                    .unwrap_err()
                    .to_string(),
                "amount_cents must be a positive integer"
            );
        }
        request["amount_cents"] = json!(1799);
        let issued: Value =
            serde_json::from_slice(&processor.transform(&serde_json::to_vec(&request)?)?)?;
        assert_eq!(
            issued,
            json!({"order_id":"A", "currency":"EUR","amount_cents":1799,"invoice_id":"inv-A"})
        );
        Ok(())
    }
}
