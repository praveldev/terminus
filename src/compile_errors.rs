//! The mistakes of section 3.6 of the specification, as doctests. They are built only by `cargo test --doc`.
//!
//! TE-X1: `TerminusModule` is not imported.
//!
//! ```compile_fail,E0277
//! use pravel::{injectable, module};
//! use pravel_terminus::HealthCheckService;
//!
//! #[injectable]
//! struct Monitor {
//!     health: std::sync::Arc<HealthCheckService>,
//! }
//!
//! #[module(providers = [Monitor])]
//! struct AppModule;
//! # fn main() {}
//! ```
//!
//! TE-X2: the options of `TerminusModule<X>` are of another type.
//!
//! ```compile_fail,E0271
//! use pravel::{ModuleOptions, Result, module};
//! use pravel_terminus::TerminusModule;
//!
//! struct Wrong;
//!
//! impl ModuleOptions for Wrong {
//!     type Options = String;
//!     type Imports = ();
//!
//!     async fn create((): ()) -> Result<String> {
//!         Ok(String::new())
//!     }
//! }
//!
//! #[module(imports = [TerminusModule<Wrong>])]
//! struct AppModule;
//! # fn main() {}
//! ```
//!
//! TE-X3: the future of an attempt borrows `self`.
//!
//! ```compile_fail,E0521
//! use pravel_terminus::HealthCheckAttempt;
//!
//! struct Database {
//!     name: String,
//! }
//!
//! impl Database {
//!     fn is_healthy(&self) -> HealthCheckAttempt {
//!         HealthCheckAttempt::new("database", async { Ok(self.name.len()) })
//!     }
//! }
//! # fn main() {}
//! ```
//!
//! TE-X4: an attempt is not passed to `check`. It is a warning, made an error here.
//!
//! ```compile_fail
//! #![deny(unused_must_use)]
//! use pravel_terminus::HealthCheckAttempt;
//!
//! fn main() {
//!     HealthCheckAttempt::new("database", async { Ok(()) });
//! }
//! ```
//!
//! TE-X5: `TerminusModule` and `TerminusModule<X>` are imported by one module.
//!
//! ```compile_fail,E0283
//! use pravel::{ModuleOptions, Result, injectable, module};
//! use pravel_terminus::{HealthCheckService, TerminusModule, TerminusOptions};
//!
//! struct Other;
//!
//! impl ModuleOptions for Other {
//!     type Options = TerminusOptions;
//!     type Imports = ();
//!
//!     async fn create((): ()) -> Result<TerminusOptions> {
//!         Ok(TerminusOptions::default())
//!     }
//! }
//!
//! #[injectable]
//! struct Monitor {
//!     health: std::sync::Arc<HealthCheckService>,
//! }
//!
//! #[module(imports = [TerminusModule, TerminusModule<Other>], providers = [Monitor])]
//! struct AppModule;
//! # fn main() {}
//! ```
