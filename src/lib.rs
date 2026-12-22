//! Health checks for pravel, the counterpart of `@nestjs/terminus`.
//!
//! Import [`TerminusModule`], run [`HealthCheckAttempt`]s with [`HealthCheckService::check`] from a route, and the
//! answer has the shape of NestJS: `status`, `info`, `error` and `details`. A check that is down answers 503.
//!
//! ```
//! use pravel::{Result, controller, module};
//! use pravel_terminus::{
//!     HealthCheckResult, HealthCheckService, HttpHealthIndicator, TerminusModule, health_check,
//! };
//!
//! #[controller("health")]
//! impl HealthController {
//!     fn constructor(health: HealthCheckService, http: HttpHealthIndicator);
//!
//!     #[get]
//!     #[apply(health_check())]
//!     async fn check() -> Result<HealthCheckResult> {
//!         self.health.check([self.http.ping_check("billing", "http://billing:3000/health")]).await
//!     }
//! }
//!
//! #[module(imports = [TerminusModule], controllers = [HealthController])]
//! struct HealthModule;
//! # fn main() {}
//! ```
//!
//! # What the caller of the route sees
//!
//! The route is often open to a load balancer, and so to everyone who can reach it. Only a text that was written
//! for the public reaches the answer: that of [`HealthCheckError`]. Any other error, and a panic, shows as
//! "Health check failed" and is logged in full, because a database error often names a host and a user. A check that
//! takes too long is down with a text such as `timeout of 5000ms exceeded`. The default timeout is 5 seconds, and
//! 1 second for a ping.
//!
//! # Features
//!
//! `disk` and `memory` (on by default) add [`DiskHealthIndicator`] and [`MemoryHealthIndicator`]. `tls` lets
//! [`HttpHealthIndicator`] ping `https://` URLs, with the certificate authorities of the system.
//!
//! The `Cache-Control` of [`health_check`] is for answers with status 200.

mod attempt;
#[cfg(doctest)]
mod compile_errors;
#[cfg(feature = "disk")]
mod disk;
mod http;
#[cfg(feature = "memory")]
mod memory;
mod module;
mod result;
mod service;
#[cfg(test)]
mod tests;

pub use attempt::{HealthCheckAttempt, HealthCheckError};
#[cfg(feature = "disk")]
pub use disk::DiskHealthIndicator;
pub use http::HttpHealthIndicator;
#[cfg(feature = "memory")]
pub use memory::MemoryHealthIndicator;
pub use module::{DefaultTerminusOptions, TerminusModule, TerminusOptions};
pub use result::{HealthCheckResult, HealthCheckStatus};
pub use service::{HealthCheckService, health_check};

/// Compiles the Rust blocks of the README as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;

/// Compiles the Rust blocks of the agent skill as doctests.
#[cfg(doctest)]
#[doc = include_str!("../skills/pravel-terminus/SKILL.md")]
pub struct SkillDoctests;
