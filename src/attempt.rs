//! One check, and how it runs: as a task, with a time limit, and with nothing private in what it shows.

use std::{
    any::Any,
    error::Error,
    fmt::{self, Write},
    future::Future,
    sync::Arc,
    time::Duration,
};

use pravel::{BoxFuture, Exception, Result};
use serde::Serialize;
use serde_json::{Map, Value};
use tokio::{task::JoinHandle, time::Instant};

use crate::result::{Entry, EntryStatus};

/// What an entry says about any failure that was not written for the public.
const GENERIC_MESSAGE: &str = "Health check failed";

/// How long an attempt may take unless told otherwise.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);

/// Names that the entry sets itself, and that added data cannot replace.
const RESERVED: [&str; 3] = ["status", "responseTime", "message"];

/// One check, which has not started yet (`healthIndicatorService.check(key).attempt(fn)`).
#[must_use = "an attempt runs when it is given to `HealthCheckService::check`"]
pub struct HealthCheckAttempt {
    key: String,
    timeout: Duration,
    data: Map<String, Value>,
    degraded_after: Option<Duration>,
    degraded_on_failure: bool,
    run: BoxFuture<'static, Result<Map<String, Value>>>,
}

impl HealthCheckAttempt {
    /// Creates a check: up when `run` succeeds, down when it fails. The fields of an object that `run` returns are
    /// added to the entry; `()` adds nothing.
    ///
    /// The future cannot borrow what it uses: clone the handle that it needs in front of it, as
    /// `let pool = self.pool.clone();`. Only the message of a [`HealthCheckError`] is shown to the caller of the
    /// route; any other error is logged and shown as "Health check failed".
    pub fn new<T, F>(key: impl Into<String>, run: F) -> Self
    where
        T: Serialize + 'static,
        F: Future<Output = Result<T>> + Send + 'static,
    {
        let key = key.into();
        let name = key.clone();
        let run = async move {
            let value = run.await?;
            Ok(fields_of(&name, &value))
        };
        Self {
            key,
            timeout: DEFAULT_TIMEOUT,
            data: Map::new(),
            degraded_after: None,
            degraded_on_failure: false,
            run: Box::pin(run),
        }
    }

    /// Sets the time after which the check is down (`withTimeout`). Default: 5 seconds.
    pub fn with_timeout(self, timeout: Duration) -> Self {
        Self { timeout, ..self }
    }

    /// Adds a field to the entry, whatever the outcome (`withData`). `status`, `responseTime` and `message` are
    /// ignored.
    pub fn with_data(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.data.insert(name.into(), value.into());
        self
    }

    /// Makes a success that took this long or longer `degraded` (`degradedAfter`).
    pub fn degraded_after(self, threshold: Duration) -> Self {
        Self {
            degraded_after: Some(threshold),
            ..self
        }
    }

    /// Makes a failure `degraded` instead of `down` (`degradedOnFailure`). What is shown of the failure does not
    /// change: see [`HealthCheckAttempt::new`].
    pub fn degraded_on_failure(self) -> Self {
        Self {
            degraded_on_failure: true,
            ..self
        }
    }

    /// Starts the attempt as a task. Dropping what it returns aborts the task, and the task aborts the future.
    pub(crate) fn start(self) -> Started {
        let key = self.key.clone();
        Started {
            key,
            task: AbortOnDrop(tokio::spawn(self.drive())),
        }
    }

    /// Runs the future as a task of its own, so that a panic is caught, and waits for it at most `timeout`.
    async fn drive(self) -> Entry {
        let started = Instant::now();
        let mut task = AbortOnDrop(tokio::spawn(self.run));
        let waited = tokio::time::timeout(self.timeout, &mut task.0).await;
        let elapsed = started.elapsed();
        let outcome = match waited {
            Ok(Ok(Ok(fields))) => Outcome::Success(fields),
            Ok(Ok(Err(exception))) => Outcome::Failure(exception),
            Ok(Err(joined)) => Outcome::Panic(describe_join_error(joined)),
            Err(_) => Outcome::Timeout,
        };
        let settings = Settings {
            key: self.key,
            timeout: self.timeout,
            data: self.data,
            degraded_after: self.degraded_after,
            degraded_on_failure: self.degraded_on_failure,
        };
        settings.finish(outcome, elapsed)
    }
}

/// A started attempt. Dropping it aborts the attempt.
pub(crate) struct Started {
    key: String,
    task: AbortOnDrop<Entry>,
}

impl Started {
    /// Waits for the attempt. An attempt whose task ended without an entry is down.
    pub(crate) async fn finish(mut self) -> Entry {
        match (&mut self.task.0).await {
            Ok(entry) => entry,
            Err(error) => lost_entry(self.key.clone(), &error),
        }
    }
}

/// The entry of a task that ended without one, which means the runtime was shutting down.
fn lost_entry(key: String, error: &tokio::task::JoinError) -> Entry {
    let mut shown = Map::new();
    shown.insert("status".to_owned(), EntryStatus::Down.as_str().into());
    shown.insert("responseTime".to_owned(), 0.into());
    shown.insert("message".to_owned(), GENERIC_MESSAGE.into());
    Entry {
        key,
        status: EntryStatus::Down,
        shown,
        failure: Some(format!("the task of the check ended: {error}")),
    }
}

/// Aborts the task when dropped, which is what stops a check whose request went away.
struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    /// Aborts the task. Does nothing when it has ended.
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// How an attempt ended.
enum Outcome {
    Success(Map<String, Value>),
    Failure(Exception),
    Timeout,
    Panic(String),
}

/// What an attempt carries once its future runs in a task of its own.
struct Settings {
    key: String,
    timeout: Duration,
    data: Map<String, Value>,
    degraded_after: Option<Duration>,
    degraded_on_failure: bool,
}

impl Settings {
    /// Builds the entry. The message of the public error and its data are the only text of a failure that goes in.
    fn finish(self, outcome: Outcome, elapsed: Duration) -> Entry {
        let failed = if self.degraded_on_failure {
            EntryStatus::Degraded
        } else {
            EntryStatus::Down
        };
        let (status, message, extra, failure) = match outcome {
            Outcome::Success(fields) => {
                let slow = self.degraded_after.is_some_and(|limit| elapsed >= limit);
                let status = if slow {
                    EntryStatus::Degraded
                } else {
                    EntryStatus::Up
                };
                (status, None, fields, None)
            }
            Outcome::Failure(exception) => {
                let failure = describe(&exception);
                match exception.downcast_ref::<HealthCheckError>() {
                    Some(public) => (
                        failed,
                        Some(public.message.clone()),
                        public.data.clone(),
                        Some(failure),
                    ),
                    None => (
                        failed,
                        Some(GENERIC_MESSAGE.to_owned()),
                        Map::new(),
                        Some(failure),
                    ),
                }
            }
            Outcome::Timeout => {
                let milliseconds = self.timeout.as_millis();
                (
                    failed,
                    Some(format!("timeout of {milliseconds}ms exceeded")),
                    Map::new(),
                    Some(format!("timed out after {milliseconds}ms")),
                )
            }
            Outcome::Panic(text) => (
                failed,
                Some(GENERIC_MESSAGE.to_owned()),
                Map::new(),
                Some(format!("panicked: {text}")),
            ),
        };
        let mut shown = Map::new();
        // Later data goes over earlier data: `with_data`, then what the future returned or the error carries.
        for (name, value) in self.data.into_iter().chain(extra) {
            if !RESERVED.contains(&name.as_str()) {
                shown.insert(name, value);
            }
        }
        shown.insert("status".to_owned(), status.as_str().into());
        let time = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
        shown.insert("responseTime".to_owned(), time.into());
        if let Some(message) = message {
            shown.insert("message".to_owned(), message.into());
        }
        Entry {
            key: self.key,
            status,
            shown,
            failure,
        }
    }
}

/// Reads the fields that a successful attempt adds to its entry: those of an object, nothing for anything else.
fn fields_of<T: Serialize>(key: &str, value: &T) -> Map<String, Value> {
    match serde_json::to_value(value) {
        Ok(Value::Object(fields)) => fields,
        Ok(_) => Map::new(),
        Err(error) => {
            tracing::warn!("the data of the check `{key}` is not shown: {error}");
            Map::new()
        }
    }
}

/// Writes an error and its causes, for the log. Never for the answer.
fn describe(exception: &Exception) -> String {
    let mut text = exception.to_string();
    let mut cause = exception.as_error().source();
    while let Some(error) = cause {
        // Writing to a string cannot fail.
        let _ = write!(text, ": {error}");
        cause = error.source();
    }
    text
}

/// Tells how a task ended without a value, for the log: the message of a panic when it is text.
fn describe_join_error(error: tokio::task::JoinError) -> String {
    if !error.is_panic() {
        return error.to_string();
    }
    let payload: Box<dyn Any + Send> = error.into_panic();
    match payload.downcast::<&'static str>() {
        Ok(text) => (*text).to_owned(),
        Err(payload) => match payload.downcast::<String>() {
            Ok(text) => *text,
            Err(_) => "a panic that is not text".to_owned(),
        },
    }
}

/// A failure whose text may be shown to everyone who can call the health route.
#[derive(Debug, Clone)]
pub struct HealthCheckError {
    message: String,
    data: Map<String, Value>,
    /// What went wrong underneath, for the log. Never shown.
    cause: Option<Arc<dyn Error + Send + Sync + 'static>>,
}

impl HealthCheckError {
    /// Creates the error with its public text.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            data: Map::new(),
            cause: None,
        }
    }

    /// Adds a public field next to the message (`withFailureData`).
    pub fn with_data(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.data.insert(name.into(), value.into());
        self
    }

    /// Records what went wrong underneath. It is logged with the error and never shown.
    pub(crate) fn with_cause(self, cause: impl Error + Send + Sync + 'static) -> Self {
        Self {
            cause: Some(Arc::new(cause)),
            ..self
        }
    }
}

impl fmt::Display for HealthCheckError {
    /// Writes the public message.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl Error for HealthCheckError {
    /// Returns the cause, which the log shows and the answer does not.
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.cause
            .as_deref()
            .map(|cause| cause as &(dyn Error + 'static))
    }
}
