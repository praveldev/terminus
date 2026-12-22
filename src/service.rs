//! The service that runs attempts, and the decorator for the route that serves them.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use pravel::{
    CallHandler, Decorators, ExecutionContext, HeaderName, HeaderValue, Interceptor, Reply, Result,
    ServiceUnavailableException,
};

use crate::{
    attempt::HealthCheckAttempt,
    result::{EntryStatus, HealthCheckResult, HealthCheckStatus, summarize},
};

/// The value that `health_check()` sets: a health answer is never stored.
const NO_CACHE: &str = "no-cache, no-store, must-revalidate";

/// Runs indicators (`HealthCheckService`).
pub struct HealthCheckService {
    shutting_down: Arc<AtomicBool>,
}

impl HealthCheckService {
    /// Creates the service. `shutting_down` is set by the module when the application begins to stop.
    pub(crate) fn new(shutting_down: Arc<AtomicBool>) -> Self {
        Self { shutting_down }
    }

    /// Runs all attempts at the same time and sums them up (`check`). Fails with `ServiceUnavailableException`, whose
    /// body is the result, when one is down or the application is shutting down.
    ///
    /// Each attempt is a task. When this future is dropped, for instance because the request went away, they are
    /// aborted. A check that is down is logged once, with the full error of each attempt that failed.
    pub async fn check(
        &self,
        attempts: impl IntoIterator<Item = HealthCheckAttempt> + Send,
    ) -> Result<HealthCheckResult> {
        let started: Vec<_> = attempts
            .into_iter()
            .map(HealthCheckAttempt::start)
            .collect();
        let mut entries = Vec::with_capacity(started.len());
        for attempt in started {
            entries.push(attempt.finish().await);
        }
        let shutting_down = self.shutting_down.load(Ordering::Acquire);
        let result = summarize(&entries, shutting_down);
        if !shutting_down {
            let failures = |status: EntryStatus| {
                let listed = entries
                    .iter()
                    .filter(|entry| entry.status == status)
                    .filter_map(|entry| Some(format!("{}: {}", entry.key, entry.failure.as_ref()?)))
                    .collect::<Vec<_>>();
                listed.join("; ")
            };
            if result.status == HealthCheckStatus::Error {
                let errors = failures(EntryStatus::Down);
                tracing::error!(errors, "Health Check has failed!");
            }
            let degraded = failures(EntryStatus::Degraded);
            if !degraded.is_empty() {
                tracing::warn!(degraded, "Health Check has degraded!");
            }
        }
        match result.status {
            HealthCheckStatus::Ok | HealthCheckStatus::Degraded => Ok(result),
            HealthCheckStatus::Error | HealthCheckStatus::ShuttingDown => {
                let body = serde_json::to_value(&result)?;
                Err(ServiceUnavailableException::from_body(body).into())
            }
        }
    }
}

/// Sets `Cache-Control: no-cache, no-store, must-revalidate` (`@HealthCheck()`): `#[apply(health_check())]`.
///
/// The header goes on answers with status 200. A 503 carries none, because caches do not store it unless told to.
pub fn health_check() -> Decorators {
    Decorators::new().use_interceptors(NoCache)
}

/// The interceptor of [`health_check`].
struct NoCache;

impl Interceptor for NoCache {
    /// Adds the header to a reply and passes an error on as it is.
    async fn intercept(&self, _ctx: &ExecutionContext, next: CallHandler<'_>) -> Result<Reply> {
        let reply = next.handle().await?;
        Ok(reply.with_header(
            HeaderName::from_static("cache-control"),
            HeaderValue::from_static(NO_CACHE),
        ))
    }
}
