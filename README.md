![Pravel Terminus: health checks](assets/banner.png)

# Pravel Terminus

[![CI](https://github.com/praveldev/terminus/actions/workflows/ci.yml/badge.svg)](https://github.com/praveldev/terminus/actions/workflows/ci.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![Rust 1.100+](https://img.shields.io/badge/rust-1.100%2B-orange.svg)](Cargo.toml)

> **Status: in development and not ready for production.** `pravel-terminus` is an extension of [Pravel](https://github.com/praveldev/pravel), a Rust framework with the structure of NestJS. It is not on crates.io, and its API may change before 1.0.

`pravel-terminus` is the counterpart of `@nestjs/terminus`. The answer has the shape of NestJS: `status`, `info`, `error` and `details`, with 503 when a check is down. Every Rust block on this page is a doctest.

```toml
pravel-terminus = { git = "https://github.com/praveldev/terminus" }
```

## A health route

NestJS:

```ts
@Controller('health')
export class HealthController {
  constructor(private health: HealthCheckService, private memory: MemoryHealthIndicator) {}

  @Get()
  @HealthCheck()
  check() {
    return this.health.check([() => this.memory.checkRSS('memory_rss', 300 * 1024 * 1024)]);
  }
}
```

pravel:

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

Without macros, the route is built by hand and `health_check()` is applied to it:

```rust
use std::sync::Arc;

use pravel::{ControllerBuilder, RouteBuilder, prelude::*};
use pravel_terminus::{HealthCheckResult, HealthCheckService, TerminusModule, health_check};

/// Serves `/health`.
struct HealthController {
    health: Arc<HealthCheckService>,
}

impl HealthController {
    /// Runs no check: add attempts to the list.
    async fn check(self: Arc<Self>) -> Result<HealthCheckResult> {
        self.health.check([]).await
    }
}

impl Controller for HealthController {
    type Injectables = ();

    /// Declares `GET /health`.
    fn routes((): ()) -> ControllerBuilder<Self> {
        ControllerBuilder::new("health")
            .route(RouteBuilder::get("").apply(health_check()).handler(Self::check))
    }
}

/// The application.
struct AppModule {
    controller: Arc<HealthController>,
}

impl Module for AppModule {
    type Imports = (Arc<TerminusModule>,);

    /// Creates the controller with the service of the module.
    async fn create((terminus,): Self::Imports) -> Result<Self> {
        let controller = Arc::new(HealthController { health: terminus.get() });
        Ok(Self { controller })
    }

    /// Declares the controller.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        module.controller(&self.controller, ());
    }
}

/// Compiles; `Factory::create::<AppModule>()` would start it.
fn main() {}
```

## Indicators

| NestJS | pravel |
|---|---|
| `HttpHealthIndicator.pingCheck` | `HttpHealthIndicator::ping_check(key, url)`: up for a 2xx answer, 1 second; `https` needs the feature `tls` |
| `MemoryHealthIndicator.checkRSS` | `MemoryHealthIndicator::check_rss(key, bytes)`, feature `memory` (default) |
| `DiskHealthIndicator.checkStorage` | `DiskHealthIndicator::check_storage(key, path, bytes)` and `check_storage_percent`, feature `disk` (default) |
| `TypeOrmHealthIndicator` | A `HealthCheckAttempt` around [`Database::ping`](https://github.com/praveldev/orm) |
| A custom indicator | `HealthCheckAttempt::new(key, future)` |

An attempt has `with_timeout` (5 seconds by default), `with_data`, `degraded_after` and `degraded_on_failure`. `TerminusModule<O>`, where `O` gives `TerminusOptions`, sets `graceful_shutdown_timeout`: after SIGTERM the checks answer `shutting_down` for that long before the port closes. It needs `app.enable_shutdown_hooks()`.

## Differences from NestJS

- An attempt is a future, not a function: clone what it uses before it, `let pool = self.pool.clone();`.
- The route is often open to everyone, so only the text of a `HealthCheckError` reaches the answer. Any other error shows as "Health check failed" and is logged in full.
- `health_check()` sets `Cache-Control` on answers with status 200 only.
- The ping does not follow redirects and refuses a user and a password in the URL.

## Not supported yet

Indicators for microservices, gRPC, Mongoose, Prisma, MikroORM and Sequelize, the logger options of `TerminusModule`, and `errorLogStyle`.

## For AI assistants

[skills/pravel-terminus](skills/pravel-terminus/SKILL.md) is an agent skill: one file with what an assistant needs to use this crate. Copy the folder to `.claude/skills/` of your project, or to the place where your tool looks for skills. Its Rust blocks run as tests. [AGENTS.md](AGENTS.md) is for assistants that work on this repository.

## Contributing

Issues and pull requests are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md) and the [code of conduct](CODE_OF_CONDUCT.md). Report a vulnerability in private, as [SECURITY.md](SECURITY.md) describes. What changed is in the [changelog](CHANGELOG.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in `pravel-terminus` by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
