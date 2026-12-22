//! The module that provides the services, and the options it reads.

use std::{
    marker::PhantomData,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use pravel::{
    BeforeApplicationShutdown, Export, Module, ModuleBuilder, ModuleOptions, OptionsModule,
    ProviderCell, Result, ShutdownSignal,
};

#[cfg(feature = "disk")]
use crate::DiskHealthIndicator;
#[cfg(feature = "memory")]
use crate::MemoryHealthIndicator;
use crate::{HealthCheckService, HttpHealthIndicator};

/// Options of [`TerminusModule`] (`TerminusModuleOptions`).
#[non_exhaustive]
#[derive(Debug, Clone, Default)]
pub struct TerminusOptions {
    /// How long shutdown waits after SIGTERM while checks answer `shutting_down` (`gracefulShutdownTimeoutMs`).
    /// Default: zero.
    pub graceful_shutdown_timeout: Duration,
}

impl TerminusOptions {
    /// Sets `graceful_shutdown_timeout`.
    pub fn with_graceful_shutdown_timeout(self, timeout: Duration) -> Self {
        Self {
            graceful_shutdown_timeout: timeout,
            ..self
        }
    }
}

/// The options of a plain `TerminusModule`: all defaults.
pub struct DefaultTerminusOptions;

impl ModuleOptions for DefaultTerminusOptions {
    type Options = TerminusOptions;
    type Imports = ();

    /// Returns the default options.
    async fn create((): ()) -> Result<TerminusOptions> {
        Ok(TerminusOptions::default())
    }
}

/// Health checks (`TerminusModule`). Exports [`HealthCheckService`], [`HttpHealthIndicator`], and with their
/// features [`DiskHealthIndicator`] and [`MemoryHealthIndicator`]. `TerminusModule` alone has the default options;
/// `TerminusModule<MyOptions>` is `forRoot`, where `MyOptions` implements
/// [`ModuleOptions`] with `Options = TerminusOptions`.
///
/// Shutdown: `before_application_shutdown` of this module makes every later answer `shutting_down`. On SIGTERM it
/// then waits [`TerminusOptions::graceful_shutdown_timeout`], so that a load balancer sees the 503 before the port
/// closes; on SIGINT and for a `ShutdownHandle` it does not wait. Requests are served meanwhile. All of this needs
/// `App::enable_shutdown_hooks`: without it a signal ends the process at once.
pub struct TerminusModule<O = DefaultTerminusOptions> {
    options: Arc<TerminusOptions>,
    shutting_down: Arc<AtomicBool>,
    health: Arc<HealthCheckService>,
    http: Arc<HttpHealthIndicator>,
    #[cfg(feature = "disk")]
    disk: Arc<DiskHealthIndicator>,
    #[cfg(feature = "memory")]
    memory: Arc<MemoryHealthIndicator>,
    marker: PhantomData<fn() -> O>,
}

/// Registers a service of the module as a provider.
async fn provide<T: Send + Sync + 'static>(service: T) -> Result<Arc<T>> {
    ProviderCell::<T>::new()
        .get_or_init(async { Ok(Arc::new(service)) })
        .await
}

impl<O: ModuleOptions<Options = TerminusOptions>> Module for TerminusModule<O> {
    type Imports = (Arc<OptionsModule<O>>,);

    /// Creates the services, each through a [`ProviderCell`], so that `App::get` finds them. Fails only when a test
    /// replaced one of them with a factory that fails.
    async fn create((options,): Self::Imports) -> Result<Self> {
        let shutting_down = Arc::new(AtomicBool::new(false));
        let flag = shutting_down.clone();
        Ok(Self {
            options: options.get::<TerminusOptions>(),
            health: provide(HealthCheckService::new(flag)).await?,
            shutting_down,
            http: provide(HttpHealthIndicator::new()).await?,
            #[cfg(feature = "disk")]
            disk: provide(DiskHealthIndicator::new()).await?,
            #[cfg(feature = "memory")]
            memory: provide(MemoryHealthIndicator::new()).await?,
            marker: PhantomData,
        })
    }

    /// Schedules the shutdown hook of the module.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        module.before_application_shutdown(self);
    }
}

impl<O: ModuleOptions<Options = TerminusOptions>> BeforeApplicationShutdown for TerminusModule<O> {
    /// Marks the application as shutting down, and after SIGTERM waits for the graceful timeout.
    async fn before_application_shutdown(&self, signal: Option<ShutdownSignal>) -> Result<()> {
        self.shutting_down.store(true, Ordering::Release);
        if signal == Some(ShutdownSignal::Sigterm) {
            tokio::time::sleep(self.options.graceful_shutdown_timeout).await;
        }
        Ok(())
    }
}

impl<O: ModuleOptions<Options = TerminusOptions>> Export<HealthCheckService> for TerminusModule<O> {
    /// Returns the service.
    fn export(&self) -> Arc<HealthCheckService> {
        self.health.clone()
    }
}

impl<O: ModuleOptions<Options = TerminusOptions>> Export<HttpHealthIndicator>
    for TerminusModule<O>
{
    /// Returns the indicator.
    fn export(&self) -> Arc<HttpHealthIndicator> {
        self.http.clone()
    }
}

#[cfg(feature = "disk")]
impl<O: ModuleOptions<Options = TerminusOptions>> Export<DiskHealthIndicator>
    for TerminusModule<O>
{
    /// Returns the indicator.
    fn export(&self) -> Arc<DiskHealthIndicator> {
        self.disk.clone()
    }
}

#[cfg(feature = "memory")]
impl<O: ModuleOptions<Options = TerminusOptions>> Export<MemoryHealthIndicator>
    for TerminusModule<O>
{
    /// Returns the indicator.
    fn export(&self) -> Arc<MemoryHealthIndicator> {
        self.memory.clone()
    }
}
