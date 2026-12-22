//! The answer of a health check, serialized as `@nestjs/terminus` does.

use serde::Serialize;
use serde_json::{Map, Value};

/// The result of [`HealthCheckService::check`](crate::HealthCheckService::check), serialized as NestJS does
/// (`HealthCheckResult`): the three maps are always there, empty or not. The order of the keys inside a map is
/// that of `serde_json`, not that of NestJS.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct HealthCheckResult {
    /// The sum of all entries: `shutting_down`, `error`, `degraded` or `ok`, the first that applies.
    pub status: HealthCheckStatus,
    /// The entries that are `up` or `degraded`.
    pub info: Map<String, Value>,
    /// The entries that are `down`.
    pub error: Map<String, Value>,
    /// All entries.
    pub details: Map<String, Value>,
}

/// The status of a whole check. Serialized as `ok`, `error`, `degraded` and `shutting_down`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HealthCheckStatus {
    /// Every entry is up.
    Ok,
    /// At least one entry is down.
    Error,
    /// No entry is down and at least one is degraded.
    Degraded,
    /// The application is shutting down.
    ShuttingDown,
}

/// The status of one entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EntryStatus {
    Up,
    Down,
    Degraded,
}

impl EntryStatus {
    /// Returns the word that the entry shows.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Up => "up",
            Self::Down => "down",
            Self::Degraded => "degraded",
        }
    }
}

/// One finished attempt, ready to be summed up.
#[derive(Debug, Clone)]
pub(crate) struct Entry {
    pub(crate) key: String,
    pub(crate) status: EntryStatus,
    /// The object shown in `details`, with the status and the time in it.
    pub(crate) shown: Map<String, Value>,
    /// The full text of the failure, for the log only. Never in the answer.
    pub(crate) failure: Option<String>,
}

/// Sums entries up. `shutting_down` takes precedence over what the entries say; the entries are still listed.
///
/// Entries are added in order, so with two of one key the later one wins in every map, while the status counts both.
pub(crate) fn summarize(entries: &[Entry], shutting_down: bool) -> HealthCheckResult {
    let mut info = Map::new();
    let mut error = Map::new();
    let mut details = Map::new();
    for entry in entries {
        let target = match entry.status {
            EntryStatus::Up | EntryStatus::Degraded => &mut info,
            EntryStatus::Down => &mut error,
        };
        target.insert(entry.key.clone(), Value::Object(entry.shown.clone()));
        details.insert(entry.key.clone(), Value::Object(entry.shown.clone()));
    }
    let any = |status: EntryStatus| entries.iter().any(|entry| entry.status == status);
    let status = if shutting_down {
        HealthCheckStatus::ShuttingDown
    } else if any(EntryStatus::Down) {
        HealthCheckStatus::Error
    } else if any(EntryStatus::Degraded) {
        HealthCheckStatus::Degraded
    } else {
        HealthCheckStatus::Ok
    };
    HealthCheckResult {
        status,
        info,
        error,
        details,
    }
}
