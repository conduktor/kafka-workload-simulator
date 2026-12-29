use crate::processor::{MemberStats, Processor};
use kafka_data_generator::Result;
use rdkafka::{
    ClientConfig, Offset, TopicPartitionList,
    consumer::{BaseConsumer, Consumer},
    error::{KafkaError, RDKafkaErrorCode},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    thread,
    time::{Duration, Instant},
};

const TIMEOUT: Duration = Duration::from_secs(3);

// A create-topics ACK can precede metadata propagation and coordinator election.
fn retry<T>(mut request: impl FnMut() -> Result<T>) -> Result<T> {
    use RDKafkaErrorCode::*;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let result = request();
        let Some(e) = result
            .as_ref()
            .err()
            .and_then(|e| e.downcast_ref::<KafkaError>())
        else {
            return result;
        };
        let propagating = matches!(
            e.rdkafka_error_code(),
            Some(UnknownTopic | UnknownPartition | UnknownTopicOrPartition | GroupIdNotFound)
        );
        if Instant::now() >= deadline || !(propagating || crate::processor::transient(e)) {
            return result;
        }
        thread::sleep(Duration::from_millis(150));
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Metric {
    Accepted,
    Dlq,
    FinalLag,
    MaxPartitionLag,
    PeakLag,
    Assignments,
    Restarts,
    ActiveMembers,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Assertion {
    pub group: String,
    metric: Metric,
    #[serde(skip_serializing_if = "Option::is_none")]
    min: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max: Option<u64>,
}

impl Assertion {
    pub fn validate(&self, processors: &[Processor]) -> Result<()> {
        if !processors.iter().any(|p| p.group == self.group) {
            return Err(format!("unknown assertion group '{}'", self.group).into());
        }
        if self.min.is_none() && self.max.is_none()
            || self.min.zip(self.max).is_some_and(|(a, b)| a > b)
        {
            return Err("assertion needs min and/or max with min <= max".into());
        }
        Ok(())
    }

    pub fn evaluate(&self, groups: &[Group]) -> Value {
        let group = groups
            .iter()
            .find(|g| g.group == self.group)
            .expect("validated assertion group");
        let actual = match self.metric {
            Metric::Accepted => group.accepted,
            Metric::Dlq => group.dlq,
            Metric::FinalLag => group.final_lag,
            Metric::MaxPartitionLag => group
                .partitions
                .values()
                .map(|p| p.final_lag)
                .max()
                .unwrap_or(0),
            Metric::PeakLag => group.peak_lag,
            Metric::Assignments => group.members.iter().map(|m| m.assignments).sum(),
            Metric::Restarts => group.members.iter().map(|m| m.restarts).sum(),
            Metric::ActiveMembers => {
                group.members.iter().filter(|m| m.assignments > 0).count() as u64
            }
        };
        let mut result = json!(self);
        result["actual"] = json!(actual);
        result["passed"] =
            json!(self.min.is_none_or(|n| actual >= n) && self.max.is_none_or(|n| actual <= n));
        result
    }
}

#[derive(Default, Serialize)]
struct Partition {
    peak_lag: u64,
    final_lag: u64,
}

#[derive(Default, Serialize)]
pub struct Group {
    group: String,
    input: String,
    members: Vec<MemberStats>,
    accepted: u64,
    dlq: u64,
    partitions: BTreeMap<i32, Partition>,
    peak_lag: u64,
    pub final_lag: u64,
    #[serde(skip)]
    peak_ms: u64,
    recovery_ms: Option<u64>,
}

impl Group {
    fn record(&mut self, at_ms: u64, samples: &[(i32, u64)]) {
        self.final_lag = 0;
        for &(id, lag) in samples {
            let p = self.partitions.entry(id).or_default();
            p.final_lag = lag;
            p.peak_lag = p.peak_lag.max(lag);
            self.final_lag += lag;
        }
        if self.final_lag > self.peak_lag {
            self.peak_lag = self.final_lag;
            self.peak_ms = at_ms;
            self.recovery_ms = None;
        } else if self.final_lag == 0 && self.peak_lag > 0 && self.recovery_ms.is_none() {
            self.recovery_ms = Some(at_ms - self.peak_ms);
        }
    }

    pub fn add_member(&mut self, member: MemberStats) {
        self.accepted += member.accepted;
        self.dlq += member.dlq;
        self.members.push(member);
    }
}

// An observer never subscribes, stores offsets or participates in the group.
pub struct Observer {
    client: BaseConsumer,
    pub report: Group,
    partitions: TopicPartitionList,
}

impl Observer {
    pub fn new(mut config: ClientConfig, p: &Processor) -> Result<Self> {
        let client: BaseConsumer = config
            .set("group.id", &p.group)
            .set("client.id", format!("{}-observer", p.group))
            .set("enable.auto.commit", "false")
            .create()?;
        let partitions = retry(|| {
            let metadata = client.fetch_metadata(Some(&p.input), TIMEOUT)?;
            let topic = metadata
                .topics()
                .iter()
                .find(|t| t.name() == p.input)
                .ok_or(KafkaError::MetadataFetch(RDKafkaErrorCode::UnknownTopic))?;
            if let Some(code) = topic.error() {
                return Err(KafkaError::MetadataFetch(code.into()).into());
            }
            if topic.partitions().is_empty() || topic.partitions().iter().any(|p| p.leader() < 0) {
                return Err(KafkaError::MetadataFetch(RDKafkaErrorCode::LeaderNotAvailable).into());
            }
            let mut partitions = TopicPartitionList::new();
            for partition in topic.partitions() {
                partitions.add_partition(&p.input, partition.id());
            }
            Ok(partitions)
        })
        .map_err(|e| format!("reading partitions for '{}': {e}", p.input))?;
        let report = Group {
            group: p.group.clone(),
            input: p.input.clone(),
            ..Group::default()
        };
        Ok(Self {
            client,
            report,
            partitions,
        })
    }

    pub fn sample(&mut self, at_ms: u64) -> Result<()> {
        let samples = retry(|| self.read())
            .map_err(|e| format!("reading lag for '{}': {e}", self.report.group))?;
        self.report.record(at_ms, &samples);
        Ok(())
    }

    fn read(&self) -> Result<Vec<(i32, u64)>> {
        let offsets = self
            .client
            .committed_offsets(self.partitions.clone(), TIMEOUT)?;
        let mut samples = Vec::new();
        for entry in offsets.elements() {
            entry.error()?;
            let id = entry.partition();
            let (low, high) = self
                .client
                .fetch_watermarks(&self.report.input, id, TIMEOUT)?;
            let offset = match entry.offset() {
                Offset::Offset(n) if (low..=high).contains(&n) => n,
                // New members and offsets outside retention use auto.offset.reset=earliest.
                Offset::Invalid | Offset::Offset(_) => low,
                other => return Err(format!("unexpected committed offset {other:?}").into()),
            };
            samples.push((id, (high - offset) as u64));
        }
        if samples.len() != self.partitions.count() {
            return Err("incomplete partition offsets".into());
        }
        Ok(samples)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peak_is_simultaneous_and_recovery_uses_the_highest_peak() {
        let mut group = Group::default();
        group.record(0, &[(0, 2), (1, 1)]);
        group.record(100, &[(0, 0), (1, 0)]);
        assert_eq!(group.recovery_ms, Some(100));
        group.record(200, &[(0, 0), (1, 6)]);
        group.record(250, &[(0, 3), (1, 2)]);
        assert_eq!(group.peak_lag, 6);
        assert_eq!(group.partitions[&0].peak_lag, 3);
        assert_eq!(group.recovery_ms, None);
        group.record(450, &[(0, 0), (1, 0)]);
        assert_eq!(group.recovery_ms, Some(250));
    }
}
