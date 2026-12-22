---
name: pravel-terminus
description: "Health checks for Pravel (Rust), the counterpart of @nestjs/terminus. Use when adding a /health route, readiness or liveness probe, HealthCheckService, health indicator, TerminusModule or graceful shutdown behind a load balancer."
---

# pravel-terminus

## Install

```toml
pravel = { git = "https://github.com/praveldev/pravel" }
pravel-terminus = { git = "https://github.com/praveldev/terminus" }
```

Or `pravel add pravel-terminus`.

| Feature | Default | Adds |
|---|---|---|
| `disk` | yes | `DiskHealthIndicator` |
| `memory` | yes | `MemoryHealthIndicator` |
| `tls` | no | `https://` URLs in `HttpHealthIndicator` |

## Minimal example

```rust
use std::time::Duration;

use pravel::prelude::*;
use pravel_terminus::{
    HealthCheckAttempt, HealthCheckResult, HealthCheckService, MemoryHealthIndicator, TerminusModule,
    health_check,
};
use pravel_testing::{Test, request};

/// Serves `/health`.
#[controller("health")]
impl HealthController {
    fn constructor(health: HealthCheckService, memory: MemoryHealthIndicator);

    /// Fails with 503 when a check is down.
    #[get]
    #[apply(health_check())]
    pub async fn check() -> Result<HealthCheckResult> {
        let queue = HealthCheckAttempt::new("queue", async { Ok(()) }).with_timeout(Duration::from_secs(1));
        self.health.check([self.memory.check_rss("memory_rss", 1 << 40), queue]).await
    }
}

/// The application.
#[module(imports = [TerminusModule], controllers = [HealthController])]
pub struct AppModule;

/// Both checks are up.
#[pravel::main]
async fn main() -> Result<(), AppError> {
    let module = Test::create_testing_module::<AppModule>().compile().await?;
    let mut app = module.create_application();
    app.init().await?;
    let answer = request(&app).get("/health").send().await.unwrap();
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(answer.json::<serde_json::Value>().unwrap()["details"]["queue"]["status"], "up");
    app.close().await
}
```

The answer has `status`, `info`, `error` and `details`, as in NestJS. A check that is down, or a shutdown, answers 503.

## Common tasks

Inject what you use; `TerminusModule` exports all of these.

| Task | Code |
|---|---|
| Ping a service (2xx is up, 1 second) | `self.http.ping_check("billing", "http://billing:3000/health")` (`HttpHealthIndicator`) |
| Process memory | `self.memory.check_rss("memory_rss", 300 * 1024 * 1024)` |
| Disk, bytes used | `self.disk.check_storage("disk", "/", bytes)` |
| Disk, share used | `self.disk.check_storage_percent("disk", "/", 0.9)` |
| Database | `HealthCheckAttempt::new("db", future)` around your ping |
| Anything else | `HealthCheckAttempt::new(key, future)` |
| Run them, concurrently | `self.health.check([a, b]).await` (`HealthCheckService`) |

On an attempt:

| Method | Effect |
|---|---|
| `with_timeout(d)` | Down after `d` (default 5 seconds) |
| `with_data(name, value)` | Adds a field to the entry |
| `degraded_after(d)` | A success this slow is `degraded` |
| `degraded_on_failure()` | A failure is `degraded`, not `down` (the answer stays 200) |

The future returns `Result<T>`; the fields of an object in `T` are added to the entry, and `()` adds nothing. It cannot borrow `self`: clone first.

```text
let pool = self.pool.clone();
let db = HealthCheckAttempt::new("db", async move { pool.ping().await });
```

Graceful shutdown: after SIGTERM, answer `shutting_down` for a while before the port closes. Import `TerminusModule<Health>`, where `Health` implements `ModuleOptions` with `Options = TerminusOptions` and returns:

```text
Ok(TerminusOptions::default().with_graceful_shutdown_timeout(Duration::from_secs(5)))
```

Then call `app.enable_shutdown_hooks()`; without it a signal ends the process at once. SIGINT and a `ShutdownHandle` do not wait.

## Rules that are easy to get wrong

- The route is often reachable by everyone. Do not put secrets or host names in `with_data`, in the value an attempt returns, or in a `HealthCheckError`: all of these are shown.
- Only the text of a `HealthCheckError` reaches the answer for a failure: `Err(HealthCheckError::new("queue is full").into())`. Any other error, or a panic, shows as "Health check failed" and is logged in full.
- `ping_check` does not follow redirects (a 301 is down), refuses a user and a password in the URL, and needs the feature `tls` for `https`.
- Put `#[apply(health_check())]` on the route: it sets `Cache-Control: no-cache, no-store, must-revalidate` on 200 answers.
- Give the checks different keys: of two equal keys the later entry wins.
- The limits are exact bounds: a value equal to the limit is up.

## Testing

As in the example: `Test::create_testing_module`, `create_application`, `init`, then `request(&app).get("/health")`. No port is opened. The status is 503 when a check is down, and the body still lists every entry.

## Do not

| NestJS habit | Write instead |
|---|---|
| `@HealthCheck()` | `#[apply(health_check())]` |
| `check([() => this.memory.checkRSS(..)])` | `check([self.memory.check_rss(..)])`: attempts, not functions |
| `TypeOrmHealthIndicator` | A `HealthCheckAttempt` around the ping of your database |
| `TerminusModule.forRoot({ gracefulShutdownTimeoutMs })` | `TerminusModule<O>` with `TerminusOptions` |
| Throwing in a custom indicator | Returning `Err` from the future |

Not supported: indicators for microservices, gRPC, Mongoose, Prisma, MikroORM and Sequelize, the logger options of `TerminusModule`, and `errorLogStyle`.
