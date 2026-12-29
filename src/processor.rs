use std::{
    collections::BTreeMap,
    num::NonZeroU32,
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};

use futures_executor::block_on;
use kafka_data_generator::{Result, scenario::project};
use rdkafka::{
    ClientConfig, Message,
    consumer::{BaseConsumer, CommitMode, Consumer},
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
    require: BTreeMap<String, Field>,
    value: Value,
}

impl Processor {
    pub fn validate(&self) -> Result<()> {
        if self.group.trim().is_empty() || self.require.is_empty() || !self.value.is_object() {
            return Err("processor needs a group, required fields and an output object".into());
        }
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

    pub fn subscribe(&self, mut config: ClientConfig) -> Result<BaseConsumer> {
        let consumer: BaseConsumer = config
            .set("group.id", &self.group)
            .set("client.id", &self.group)
            .set("auto.offset.reset", "earliest")
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("queued.max.messages.kbytes", "256")
            .set("fetch.wait.max.ms", "100")
            .create()?;
        consumer.subscribe(&[&self.input])?;
        Ok(consumer)
    }

    pub fn run(
        self,
        consumer: BaseConsumer,
        producer: FutureProducer,
        stopping: &AtomicBool,
    ) -> Result<()> {
        eprintln!(
            "{} reading {} → {} or {}",
            self.group, self.input, self.output, self.dlq
        );
        let interval = Duration::from_secs_f64(1.0 / f64::from(self.max_per_second.get()));
        let mut next = Instant::now();
        while !stopping.load(Ordering::Relaxed) {
            let Some(message) = consumer.poll(Duration::from_millis(250)) else {
                continue;
            };
            let message = message?;
            thread::sleep(next.saturating_duration_since(Instant::now()));
            next = Instant::now() + interval;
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
            consumer.commit_message(&message, CommitMode::Sync)?;
        }
        Ok(())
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
