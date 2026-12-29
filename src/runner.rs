use crate::{Workload, report::Observer};
use kafka_data_generator::{Result, client, kafka};
use serde_json::{Value, json};
use signal_hook::{
    consts::{SIGINT, SIGTERM},
    flag,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

type Outcome<T> = std::result::Result<T, String>;

fn worker<T>(abort: &AtomicBool, run: impl FnOnce() -> Result<T>) -> Outcome<T> {
    run().map_err(|e| {
        abort.store(true, Ordering::Release);
        e.to_string()
    })
}

fn wait_while(mut condition: impl FnMut() -> bool) {
    while condition() {
        thread::sleep(Duration::from_millis(10));
    }
}

#[derive(Default)]
struct Control {
    abort: Arc<AtomicBool>,
    draining: AtomicBool,
    drained: AtomicBool,
    stop_members: AtomicBool,
    finished: AtomicBool,
}

impl Control {
    fn running(&self) -> bool {
        !self.abort.load(Ordering::Acquire)
    }

    fn observe(&self, observers: &mut [Observer], start: Instant) -> Result<()> {
        while !self.finished.load(Ordering::Acquire) && self.running() {
            let draining = self.draining.load(Ordering::Acquire);
            for observer in &mut *observers {
                observer.sample(start.elapsed().as_millis() as u64)?;
            }
            // Only a fresh observation after the last producer ACK can end the drain.
            if draining && observers.iter().all(|o| o.report.final_lag == 0) {
                self.drained.store(true, Ordering::Release);
            }
            let next = Instant::now() + Duration::from_millis(400);
            wait_while(|| {
                Instant::now() < next && !self.finished.load(Ordering::Acquire) && self.running()
            });
        }
        Ok(())
    }
}

pub fn run(workload: Workload) -> Result<Option<Value>> {
    let control = Control::default();
    for signal in [SIGINT, SIGTERM] {
        flag::register(signal, control.abort.clone())?;
    }
    let config = client()?;
    let processors = &workload.processors;
    let streams = workload
        .streams
        .iter()
        .flat_map(|s| &s.outputs)
        .map(|o| (o.topic.as_str(), o.compact));
    let destinations = processors
        .iter()
        .flat_map(|p| [(p.output.as_str(), false), (p.dlq.as_str(), false)]);
    kafka::create_topics(&config, streams.chain(destinations))?;
    let prepared = workload
        .streams
        .into_iter()
        .map(kafka::Stream::prepare)
        .collect::<Result<Vec<_>>>()?;
    let duration = workload.duration_ms.map(Duration::from_millis);
    let mut observers = Vec::new();
    if duration.is_some() {
        for processor in processors {
            observers.push(Observer::new(config.clone(), processor)?);
        }
    }
    let producer = kafka::producer(config.clone())?;
    let start = Instant::now();
    let (streams, members) = thread::scope(|scope| -> Result<_> {
        let mut members = Vec::new();
        for (index, p) in processors.iter().enumerate() {
            for id in 0..p.instances {
                let (control, config, producer) = (&control, &config, &producer);
                members.push(scope.spawn(move || {
                    worker(&control.abort, || {
                        Ok((
                            index,
                            p.run(id, config, producer, start, &control.stop_members)?,
                        ))
                    })
                }));
            }
        }
        let producers: Vec<_> = prepared
            .iter()
            .map(|stream| {
                scope.spawn(|| {
                    worker(&control.abort, || {
                        stream.publish_until(&producer, start, &control.abort, duration)
                    })
                })
            })
            .collect();
        let monitor = (!observers.is_empty()).then(|| {
            scope.spawn(|| worker(&control.abort, || control.observe(&mut observers, start)))
        });
        let reports: Vec<_> = producers.into_iter().map(|h| h.join().unwrap()).collect();
        let drain = Instant::now();
        control.draining.store(true, Ordering::Release);
        wait_while(|| {
            monitor.is_some()
                && control.running()
                && drain.elapsed() < Duration::from_millis(workload.drain_ms)
                && !control.drained.load(Ordering::Acquire)
        });
        control.stop_members.store(true, Ordering::Release);
        let counts: Vec<_> = members.into_iter().map(|h| h.join().unwrap()).collect();
        control.finished.store(true, Ordering::Release);
        if let Some(monitor) = monitor {
            monitor.join().unwrap()?;
        }
        Ok((
            reports.into_iter().collect::<Outcome<Vec<_>>>()?,
            counts.into_iter().collect::<Outcome<Vec<_>>>()?,
        ))
    })?;
    let Some(duration_ms) = workload.duration_ms else {
        return Ok(None);
    };
    for (index, member) in members {
        observers[index].report.add_member(member);
    }
    let mut groups = Vec::new();
    for mut observer in observers {
        observer.sample(start.elapsed().as_millis() as u64)?;
        groups.push(observer.report);
    }
    let assertions: Vec<_> = workload
        .assertions
        .iter()
        .map(|a| a.evaluate(&groups))
        .collect();
    let passed = control.running() && assertions.iter().all(|a| a["passed"] == true);
    Ok(Some(json!({
        "passed":passed, "interrupted":!control.running(), "duration_ms":duration_ms,
        "elapsed_ms":start.elapsed().as_millis(), "streams":streams, "groups":groups, "assertions":assertions
    })))
}
