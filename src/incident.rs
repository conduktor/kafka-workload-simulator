use kafka_data_generator::Result;
use serde::{Deserialize, Serialize};
use std::num::NonZeroU32;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Pause,
    Restart,
    Slowdown,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Incident {
    #[serde(rename = "type")]
    pub action: Action,
    pub at_ms: u64,
    duration_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    instance: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_per_second: Option<NonZeroU32>,
}

impl Incident {
    pub fn affects(&self, member: u32) -> bool {
        self.instance.is_none_or(|id| id == member)
    }

    pub fn end(&self) -> u64 {
        self.at_ms + self.duration_ms
    }
}

pub fn validate(schedule: &[Incident], instances: u32, normal: NonZeroU32) -> Result<()> {
    let mut ends = vec![0; instances as usize];
    for event in schedule {
        if event.duration_ms == 0 || event.at_ms.checked_add(event.duration_ms).is_none() {
            return Err("incident needs a positive duration and a representable end".into());
        }
        if event.instance.is_some_and(|id| id >= instances) {
            return Err("incident instance must be a zero-based member index".into());
        }
        match (event.action, event.max_per_second) {
            (Action::Slowdown, Some(rate)) if rate < normal => {}
            (Action::Slowdown, _) => return Err("slowdown needs a lower max_per_second".into()),
            (_, Some(_)) => return Err("only slowdown accepts max_per_second".into()),
            _ => {}
        }
        for (member, end) in ends.iter_mut().enumerate() {
            if event.affects(member as u32) {
                if event.at_ms < *end {
                    return Err("incidents for a member must be ordered and cannot overlap".into());
                }
                *end = event.end();
            }
        }
    }
    Ok(())
}
