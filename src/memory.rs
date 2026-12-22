//! The memory indicator (`MemoryHealthIndicator`).

use std::io;

use pravel::Result;
use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System};

use crate::{HealthCheckAttempt, HealthCheckError};

/// What the entry says when the process uses too much.
const EXCEEDED: &str = "Used rss exceeded the set threshold";

/// Checks the memory of the process (`MemoryHealthIndicator`). Feature `memory`, on by default.
#[derive(Debug)]
pub struct MemoryHealthIndicator(());

impl MemoryHealthIndicator {
    /// Creates the indicator.
    pub(crate) fn new() -> Self {
        Self(())
    }

    /// Down when the process has more than `bytes` of resident memory (`checkRSS`). Exactly `bytes` is up.
    pub fn check_rss(&self, key: impl Into<String>, bytes: u64) -> HealthCheckAttempt {
        HealthCheckAttempt::new(key, async move {
            let used = tokio::task::spawn_blocking(resident_memory).await??;
            within(used, bytes)
        })
    }
}

/// Fails with the public message when `used` is above `limit`.
fn within(used: u64, limit: u64) -> Result<()> {
    if used > limit {
        return Err(HealthCheckError::new(EXCEEDED).into());
    }
    Ok(())
}

/// Reads the resident memory of this process, in bytes. Fails with a private error when the system refuses.
fn resident_memory() -> Result<u64> {
    let pid = sysinfo::get_current_pid()?;
    let mut system = System::new()?;
    let kind = ProcessRefreshKind::nothing().with_memory();
    system.refresh_processes_specifics(ProcessesToUpdate::Some(&[pid]), true, kind);
    let process = system
        .process(pid)
        .ok_or_else(|| io::Error::other("the process is not listed"))?;
    Ok(process.memory())
}

/// Boundaries of the verdict, and the real reading.
#[cfg(test)]
mod tests {
    use super::*;

    /// Exactly at the limit is up; one byte more is down, with the public message.
    #[test]
    fn the_limit_itself_is_up() {
        assert!(within(100, 100).is_ok());
        assert!(within(99, 100).is_ok());
        let error = within(101, 100).err();
        let public = error
            .as_ref()
            .and_then(|error| error.downcast_ref::<HealthCheckError>());
        assert_eq!(public.map(ToString::to_string).as_deref(), Some(EXCEEDED));
    }

    /// The process has some resident memory.
    #[test]
    fn the_process_has_resident_memory() {
        assert!(resident_memory().is_ok_and(|bytes| bytes > 0));
    }
}
