//! The disk indicator (`DiskHealthIndicator`).

use std::{
    collections::HashMap,
    io,
    path::PathBuf,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
};

use pravel::Result;
use tokio::sync::watch;

use crate::{HealthCheckAttempt, HealthCheckError};

/// What the entry says when the disk is too full, or has no size.
const EXCEEDED: &str = "Used disk storage exceeded the set threshold";

/// Checks the space used on a file system (`DiskHealthIndicator`). Feature `disk`, on by default.
///
/// A path is read on a thread of its own, which the runtime does not wait for when it ends, and one reading at a time:
/// checks that run together share it. A network mount that is gone can make a reading hang for ever. Once a check has
/// given up on it, later checks of that path are down at once until it returns.
pub struct DiskHealthIndicator {
    disk: Arc<Disk>,
}

/// What the checks of one indicator share with the threads that read.
struct Disk {
    read: Reader,
    flights: Mutex<HashMap<PathBuf, Flight>>,
}

impl Disk {
    /// Locks the readings. It is never held across an await, and a panic elsewhere leaves it consistent.
    fn lock(&self) -> MutexGuard<'_, HashMap<PathBuf, Flight>> {
        self.flights.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns the reading of `path` that is in flight, or starts one. Fails with a private error when a check has
    /// given up on the one in flight, and when no thread can be started.
    fn flight(self: &Arc<Self>, path: PathBuf) -> io::Result<Flight> {
        let mut flights = self.lock();
        if let Some(flight) = flights.get(&path) {
            if flight.abandoned.load(Ordering::Acquire) {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "an earlier reading of the disk has not returned",
                ));
            }
            return Ok(flight.clone());
        }
        let (sender, done) = watch::channel(None);
        let flight = Flight {
            done,
            abandoned: Arc::default(),
        };
        let (disk, key) = (self.clone(), path.clone());
        // Not `spawn_blocking`: the runtime waits for those threads when it ends, and this one may never return.
        std::thread::Builder::new()
            .name("pravel-disk".to_owned())
            .spawn(move || {
                let usage = (disk.read)(key.clone()).map_err(|error| error.to_string());
                // Removed first, so that whoever sees the answer starts a new reading next time.
                disk.lock().remove(&key);
                sender.send_replace(Some(usage));
            })?;
        flights.insert(path, flight.clone());
        Ok(flight)
    }

    /// Reads the usage of the file system of `path`. Fails with a private error when the path cannot be read, or
    /// when an earlier reading of it hangs.
    async fn usage(self: Arc<Self>, path: PathBuf) -> Result<Usage> {
        let mut flight = self.flight(path)?;
        let mut waiting = Waiting {
            abandoned: flight.abandoned,
            answered: false,
        };
        let usage = flight.done.wait_for(Option::is_some).await;
        waiting.answered = true;
        match usage.ok().and_then(|usage| usage.clone()) {
            Some(usage) => usage.map_err(|error| io::Error::other(error).into()),
            None => Err(io::Error::other("the reading of the disk ended without a result").into()),
        }
    }
}

/// One reading in flight.
#[derive(Clone)]
struct Flight {
    /// Holds what was read, once it was. The error is kept as text so that every check can have it.
    done: watch::Receiver<Option<std::result::Result<Usage, String>>>,
    /// Set when a check stopped waiting before the reading returned.
    abandoned: Arc<AtomicBool>,
}

/// Marks a reading as abandoned when a check stops waiting for it early.
struct Waiting {
    abandoned: Arc<AtomicBool>,
    answered: bool,
}

impl Drop for Waiting {
    /// Records that the reading outlived a check.
    fn drop(&mut self) {
        if !self.answered {
            self.abandoned.store(true, Ordering::Release);
        }
    }
}

/// Reads the usage of one file system. It may block for ever.
type Reader = Arc<dyn Fn(PathBuf) -> io::Result<Usage> + Send + Sync>;

impl std::fmt::Debug for DiskHealthIndicator {
    /// Writes the name of the type.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DiskHealthIndicator")
    }
}

impl DiskHealthIndicator {
    /// Creates the indicator.
    pub(crate) fn new() -> Self {
        Self::with_reader(Arc::new(statvfs))
    }

    /// Creates the indicator with another way of reading, which the tests use.
    fn with_reader(read: Reader) -> Self {
        let flights = Mutex::default();
        Self {
            disk: Arc::new(Disk { read, flights }),
        }
    }

    /// Down when more than `bytes` are used on the file system of `path` (`checkStorage` with `threshold`). Used is
    /// the total minus what is available to an ordinary user. Exactly `bytes` is up; a total of 0 is down.
    pub fn check_storage(
        &self,
        key: impl Into<String>,
        path: impl Into<PathBuf>,
        bytes: u64,
    ) -> HealthCheckAttempt {
        let (path, disk) = (path.into(), self.disk.clone());
        HealthCheckAttempt::new(key, async move {
            let usage = disk.usage(path).await?;
            usage.within_bytes(bytes)
        })
    }

    /// Down when more than this share is used, `0.9` for 90 % (`checkStorage` with `thresholdPercent`). Exactly the
    /// share is up; a total of 0 is down, and so is a share that is not a number.
    pub fn check_storage_percent(
        &self,
        key: impl Into<String>,
        path: impl Into<PathBuf>,
        share: f64,
    ) -> HealthCheckAttempt {
        let (path, disk) = (path.into(), self.disk.clone());
        HealthCheckAttempt::new(key, async move {
            let usage = disk.usage(path).await?;
            usage.within_share(share)
        })
    }
}

/// The size of a file system and what is used of it.
#[derive(Debug, Clone, Copy)]
struct Usage {
    used: u64,
    total: u64,
}

impl Usage {
    /// Fails with the public message when more than `limit` bytes are used.
    fn within_bytes(self, limit: u64) -> Result<()> {
        if self.total == 0 || self.used > limit {
            return Err(HealthCheckError::new(EXCEEDED).into());
        }
        Ok(())
    }

    /// Fails with the public message when more than `share` of the total is used.
    fn within_share(self, share: f64) -> Result<()> {
        let ratio = self.used as f64 / self.total as f64;
        // A share that is not a number cannot be compared, and fails.
        let above = ratio.partial_cmp(&share).is_none_or(|order| order.is_gt());
        if self.total == 0 || above {
            return Err(HealthCheckError::new(EXCEEDED).into());
        }
        Ok(())
    }
}

/// Reads the size and the free space of the file system of `path`.
fn statvfs(path: PathBuf) -> io::Result<Usage> {
    let stats = fs4::statvfs(path)?;
    Ok(Usage {
        used: stats.total_space().saturating_sub(stats.available_space()),
        total: stats.total_space(),
    })
}

/// Boundaries of the verdicts, and a real reading.
#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Mutex,
            atomic::{AtomicUsize, Ordering},
            mpsc,
        },
        time::Duration,
    };

    use super::*;

    /// Tells whether a verdict is a failure with the public message.
    fn is_exceeded(verdict: Result<()>) -> bool {
        verdict.err().is_some_and(|error| {
            error
                .downcast_ref::<HealthCheckError>()
                .is_some_and(|public| public.to_string() == EXCEEDED)
        })
    }

    /// Exactly at the limit is up, one byte more is down, and a total of 0 is down.
    #[test]
    fn the_limit_itself_is_up() {
        let usage = Usage {
            used: 100,
            total: 1000,
        };
        assert!(usage.within_bytes(100).is_ok());
        assert!(is_exceeded(usage.within_bytes(99)));
        assert!(usage.within_share(0.1).is_ok());
        assert!(is_exceeded(usage.within_share(0.099)));
        let empty = Usage { used: 0, total: 0 };
        assert!(is_exceeded(empty.within_bytes(u64::MAX)));
        assert!(is_exceeded(empty.within_share(1.0)));
    }

    /// A share that is not a number is down.
    #[test]
    fn a_share_that_is_not_a_number_is_down() {
        let usage = Usage { used: 1, total: 2 };
        assert!(is_exceeded(usage.within_share(f64::NAN)));
    }

    /// A real path can be read, and a missing one cannot.
    #[tokio::test]
    async fn a_real_path_is_read() {
        let disk = DiskHealthIndicator::new().disk;
        let usage = disk.clone().usage(PathBuf::from(".")).await;
        assert!(usage.is_ok_and(|usage| usage.total > 0 && usage.used <= usage.total));
        assert!(
            disk.usage(PathBuf::from("/no/such/path/here"))
                .await
                .is_err()
        );
    }

    /// A reader that hangs until the sender of the gate is dropped or sends, and counts its calls.
    fn hanging(calls: Arc<AtomicUsize>) -> (DiskHealthIndicator, mpsc::Sender<()>) {
        let (gate, waiting) = mpsc::channel::<()>();
        let waiting = Mutex::new(waiting);
        let read: Reader = Arc::new(move |_| {
            calls.fetch_add(1, Ordering::SeqCst);
            let _ = waiting.lock().map(|gate| gate.recv());
            Ok(Usage { used: 0, total: 1 })
        });
        (DiskHealthIndicator::with_reader(read), gate)
    }

    /// Runs one check and returns the message of its entry, if it is down.
    async fn message_of(attempt: HealthCheckAttempt) -> Option<String> {
        let entry = attempt.start().finish().await;
        entry.shown.get("message")?.as_str().map(str::to_owned)
    }

    /// One reading of a path is in flight: while it hangs, later checks are down at once and start no thread.
    #[tokio::test]
    async fn a_hanging_path_is_read_once() {
        let calls = Arc::new(AtomicUsize::new(0));
        let (disk, gate) = hanging(calls.clone());
        let first = disk.check_storage("disk", "/mnt/a", 1);
        let first = message_of(first.with_timeout(Duration::from_millis(50))).await;
        assert_eq!(first.as_deref(), Some("timeout of 50ms exceeded"));
        for _ in 0..3 {
            let next = disk.check_storage_percent("disk", "/mnt/a", 1.0);
            let next = message_of(next.with_timeout(Duration::from_secs(600)));
            let next = tokio::time::timeout(Duration::from_secs(5), next).await;
            assert_eq!(next.ok().flatten().as_deref(), Some("Health check failed"));
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        // Once the reading returns, the path is read again.
        drop(gate);
        let again = async {
            while message_of(disk.check_storage("disk", "/mnt/a", 1))
                .await
                .is_some()
            {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        assert!(
            tokio::time::timeout(Duration::from_secs(5), again)
                .await
                .is_ok()
        );
    }

    /// Checks of one path that run at the same time share one reading, and all of them are up.
    #[tokio::test]
    async fn checks_at_the_same_time_share_a_reading() {
        let calls = Arc::new(AtomicUsize::new(0));
        let (disk, gate) = hanging(calls.clone());
        let first = disk.check_storage("a", "/mnt/a", 1).start();
        let second = disk.check_storage("b", "/mnt/a", 1).start();
        while calls.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        drop(gate);
        for entry in [first.finish().await, second.finish().await] {
            assert_eq!(entry.shown.get("message"), None);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    /// The runtime ends while a reading hangs: it does not wait for the thread of the reading.
    #[test]
    fn a_hanging_reading_does_not_keep_the_runtime() {
        let (disk, gate) = hanging(Arc::default());
        let (ended, end) = mpsc::channel();
        let run = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build();
            let Ok(runtime) = runtime else { return };
            let attempt = disk.check_storage("disk", "/mnt/a", 1);
            runtime.block_on(message_of(attempt.with_timeout(Duration::from_millis(20))));
            drop(runtime);
            let _ = ended.send(());
        });
        let ended = end.recv_timeout(Duration::from_secs(10));
        drop(gate);
        assert!(run.join().is_ok());
        assert!(ended.is_ok(), "the runtime waited for the hanging reading");
    }
}
