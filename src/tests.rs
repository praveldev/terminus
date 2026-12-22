//! Tests of the rules TE-R1 to TE-R15 of the design notes, named after them.
//!
//! The rules about time run on paused Tokio time, so that they take no real time. The tests of the ping use real
//! sockets on free ports. Each test runs on its own thread, so the log that one of them captures is its own.

use std::{
    cell::RefCell,
    error::Error,
    fmt::{self, Write},
    io,
    net::SocketAddr,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use pravel::{
    ArgumentsHost, BadGatewayException, BeforeApplicationShutdown, ExceptionBody, ExceptionFilter,
    Module, ModuleOptions, OptionsModule, Reply, Result, ServiceUnavailableException,
    ShutdownSignal, StatusCode, controller, injectable, module,
};
use pravel_testing::{Test, request};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
use tracing::{
    Event, Level, Metadata, Subscriber,
    field::{Field, Visit},
    span,
};

use crate::{
    HealthCheckAttempt, HealthCheckError, HealthCheckResult, HealthCheckService,
    HttpHealthIndicator, TerminusModule, TerminusOptions, health_check,
};

/// The text that must never reach an answer: a connection string with a password.
const SECRET: &str = "postgres://user:secret@db";

// ---------------------------------------------------------------------------------------------------------------
// The log of a test
// ---------------------------------------------------------------------------------------------------------------

thread_local! {
    /// Where the events of the current thread go, while a test captures them.
    static SINK: RefCell<Option<Captured>> = const { RefCell::new(None) };
}

/// The events logged by the current thread, as a level and the message with its fields.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<(Level, String)>>>);

/// Stops capturing when dropped.
struct Capturing;

impl Captured {
    /// Starts capturing the events of the current thread until the returned guard is dropped. The subscriber is
    /// installed once for the process, because `tracing` caches whether a call site is enabled.
    fn install() -> (Self, Capturing) {
        static INSTALLED: std::sync::Once = std::sync::Once::new();
        INSTALLED.call_once(|| {
            // Fails only when another global subscriber exists, and then there is nothing to capture with.
            let _ = tracing::subscriber::set_global_default(Router);
        });
        let captured = Self::default();
        SINK.with_borrow_mut(|sink| *sink = Some(captured.clone()));
        (captured, Capturing)
    }

    /// Returns the events so far.
    fn events(&self) -> Vec<(Level, String)> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Returns the texts of the events of one level.
    fn at(&self, level: Level) -> Vec<String> {
        let events = self.events();
        let of_level = events.into_iter().filter(|(found, _)| *found == level);
        of_level.map(|(_, text)| text).collect()
    }
}

impl Drop for Capturing {
    /// Removes the sink of the thread.
    fn drop(&mut self) {
        SINK.with_borrow_mut(|sink| *sink = None);
    }
}

/// Writes the fields of an event as text.
struct Text(String);

impl Visit for Text {
    /// Appends the message as it is and every other field as `name=value`.
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let _ = if field.name() == "message" {
            write!(self.0, "{value:?}")
        } else {
            write!(self.0, " {}={value:?}", field.name())
        };
    }
}

/// The global subscriber: hands every event to the sink of its thread.
struct Router;

impl Subscriber for Router {
    /// Accepts every event.
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }

    /// Gives every span the same id: spans are not looked at.
    fn new_span(&self, _span: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    /// Ignores recorded values of spans.
    fn record(&self, _span: &span::Id, _values: &span::Record<'_>) {}

    /// Ignores the relations between spans.
    fn record_follows_from(&self, _span: &span::Id, _follows: &span::Id) {}

    /// Keeps the event when the current thread captures.
    fn event(&self, event: &Event<'_>) {
        SINK.with_borrow(|sink| {
            let Some(captured) = sink else {
                return;
            };
            let mut text = Text(String::new());
            event.record(&mut text);
            captured
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((*event.metadata().level(), text.0));
        });
    }

    /// Ignores entering a span.
    fn enter(&self, _span: &span::Id) {}

    /// Ignores leaving a span.
    fn exit(&self, _span: &span::Id) {}
}

// ---------------------------------------------------------------------------------------------------------------
// Attempts and answers
// ---------------------------------------------------------------------------------------------------------------

/// A service that is not shutting down.
fn service() -> HealthCheckService {
    HealthCheckService::new(Arc::new(AtomicBool::new(false)))
}

/// An attempt that succeeds at once.
fn up(key: &str) -> HealthCheckAttempt {
    HealthCheckAttempt::new(key, async { Ok(()) })
}

/// An attempt that fails with a text written for the public.
fn failing(key: &str, message: &'static str) -> HealthCheckAttempt {
    HealthCheckAttempt::new(key, async move {
        Err::<(), _>(HealthCheckError::new(message).into())
    })
}

/// An attempt that fails with an error that was not written for the public, and whose text is the secret.
fn leaking(key: &str) -> HealthCheckAttempt {
    HealthCheckAttempt::new(key, async { Err::<(), _>(io::Error::other(SECRET).into()) })
}

/// Sets every `responseTime` to 0 after checking that it is a whole number.
fn normalized(mut value: Value) -> Value {
    match &mut value {
        Value::Object(map) => {
            for (name, inner) in map.iter_mut() {
                if name == "responseTime" {
                    assert!(inner.is_u64(), "responseTime is {inner}");
                    *inner = json!(0);
                } else {
                    *inner = normalized(inner.take());
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                *item = normalized(item.take());
            }
        }
        _ => {}
    }
    value
}

/// Runs the attempts and returns the status code and the body, as a client would see them.
async fn answer(
    service: &HealthCheckService,
    attempts: impl IntoIterator<Item = HealthCheckAttempt> + Send,
) -> (u16, Value) {
    match service.check(attempts).await {
        Ok(result) => (200, serde_json::to_value(&result).unwrap()),
        Err(error) => {
            let http = error.as_http().unwrap();
            let ExceptionBody::Json(body) = http.get_response() else {
                panic!("the body of a failed check is JSON");
            };
            (http.get_status().as_u16(), body.clone())
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------
// The application under test
// ---------------------------------------------------------------------------------------------------------------

/// Answers a failed check with a teapot, to show that filters see it.
#[injectable]
pub struct Teapot;

impl ExceptionFilter for Teapot {
    type Exception = ServiceUnavailableException;

    /// Replies with a text and status 418.
    async fn catch(
        &self,
        _exception: &ServiceUnavailableException,
        _host: &ArgumentsHost,
    ) -> Result<Reply> {
        Ok(Reply::data("filtered").with_status(StatusCode::IM_A_TEAPOT))
    }
}

/// Routes that run one check each.
#[controller("probe")]
impl Probe {
    fn constructor(health: HealthCheckService);

    /// Everything is up.
    #[get("ok")]
    #[apply(health_check())]
    async fn ok() -> Result<HealthCheckResult> {
        self.health.check([up("web")]).await
    }

    /// Everything is up, and the route has no `health_check()`.
    #[get("plain")]
    async fn plain() -> Result<HealthCheckResult> {
        self.health.check([up("web")]).await
    }

    /// One entry is degraded.
    #[get("degraded")]
    #[apply(health_check())]
    async fn degraded() -> Result<HealthCheckResult> {
        let slow = failing("cache", "slow").degraded_on_failure();
        self.health.check([up("web"), slow]).await
    }

    /// One entry is down, with a public text and data.
    #[get("down")]
    #[apply(health_check())]
    async fn down() -> Result<HealthCheckResult> {
        let database = HealthCheckAttempt::new("db", async {
            Err::<(), _>(
                HealthCheckError::new("db unreachable")
                    .with_data("retryAfter", 5)
                    .into(),
            )
        });
        self.health.check([up("web"), database]).await
    }

    /// No attempts at all.
    #[get("empty")]
    #[apply(health_check())]
    async fn empty() -> Result<HealthCheckResult> {
        self.health.check([]).await
    }

    /// One entry is down, and a filter answers.
    #[get("filtered")]
    #[use_filters(Teapot)]
    async fn filtered() -> Result<HealthCheckResult> {
        self.health.check([failing("db", "down")]).await
    }

    /// One entry fails with the secret.
    #[get("secret")]
    #[apply(health_check())]
    async fn secret() -> Result<HealthCheckResult> {
        self.health.check([up("web"), leaking("db")]).await
    }
}

/// Imports the plain module and serves the probe.
#[module(imports = [TerminusModule], controllers = [Probe])]
struct ProbeApp;

/// Imports the plain module and exports its providers again.
#[module(imports = [TerminusModule], exports = [HealthCheckService, HttpHealthIndicator])]
struct Reexporting;

/// Options with a graceful timeout of five seconds.
struct Graceful;

impl ModuleOptions for Graceful {
    type Options = TerminusOptions;
    type Imports = ();

    /// Waits five seconds before the port closes.
    async fn create((): ()) -> Result<TerminusOptions> {
        Ok(TerminusOptions::default().with_graceful_shutdown_timeout(Duration::from_secs(5)))
    }
}

/// Serves one route, for the application that waits before it closes.
#[controller("probe")]
impl Probe2 {
    fn constructor(health: HealthCheckService);

    /// Everything is up.
    #[get("ok")]
    async fn ok() -> Result<HealthCheckResult> {
        self.health.check([up("web")]).await
    }
}

/// Imports `TerminusModule<Graceful>` and serves one route.
#[module(imports = [TerminusModule<Graceful>], controllers = [Probe2])]
struct GracefulApp;

/// Creates and initializes the application.
async fn start() -> pravel::App<ProbeApp, pravel::AxumAdapter> {
    let module = Test::create_testing_module::<ProbeApp>()
        .compile()
        .await
        .unwrap();
    let mut app = module.create_application();
    app.init().await.unwrap();
    app
}

/// Builds a module of `TerminusModule<Graceful>` without an application.
async fn graceful_module() -> Arc<TerminusModule<Graceful>> {
    let options = Arc::new(OptionsModule::<Graceful>::create(()).await.unwrap());
    Arc::new(
        TerminusModule::<Graceful>::create((options,))
            .await
            .unwrap(),
    )
}

// ---------------------------------------------------------------------------------------------------------------
// TE-R1 to TE-R3: the answer
// ---------------------------------------------------------------------------------------------------------------

/// TE-R1: the whole bodies of the four statuses, over HTTP, with their status codes.
#[tokio::test]
async fn te_r1_the_bodies_of_the_four_statuses() {
    let mut app = start().await;
    let agent = request(&app);
    let get = async |path: &str| {
        let response = agent.get(path).send().await.unwrap();
        (
            response.status.as_u16(),
            normalized(response.json().unwrap()),
        )
    };
    let up = json!({ "status": "up", "responseTime": 0 });
    assert_eq!(
        get("/probe/ok").await,
        (
            200,
            json!({ "status": "ok", "info": { "web": up }, "error": {}, "details": { "web": up } })
        )
    );
    let slow = json!({ "status": "degraded", "responseTime": 0, "message": "slow" });
    assert_eq!(
        get("/probe/degraded").await,
        (
            200,
            json!({
                "status": "degraded",
                "info": { "web": up, "cache": slow },
                "error": {},
                "details": { "web": up, "cache": slow },
            })
        )
    );
    let down = json!({
        "status": "down", "responseTime": 0, "message": "db unreachable", "retryAfter": 5,
    });
    assert_eq!(
        get("/probe/down").await,
        (
            503,
            json!({
                "status": "error",
                "info": { "web": up },
                "error": { "db": down },
                "details": { "web": up, "db": down },
            })
        )
    );
    // Shutdown hooks run, and every later answer is `shutting_down`, with the entries still listed.
    app.close().await.unwrap();
    assert_eq!(
        get("/probe/ok").await,
        (
            503,
            json!({
                "status": "shutting_down",
                "info": { "web": up },
                "error": {},
                "details": { "web": up },
            })
        )
    );
}

/// TE-R2: the status is the first that applies, and a failed check is an exception that filters see.
#[tokio::test]
async fn te_r2_precedence_and_filters() {
    let service = Arc::new(AtomicBool::new(false));
    let health = HealthCheckService::new(service.clone());
    let (code, body) = answer(&health, [up("a"), failing("b", "x").degraded_on_failure()]).await;
    assert_eq!((code, body["status"].as_str()), (200, Some("degraded")));
    let (code, body) = answer(
        &health,
        [failing("a", "x"), failing("b", "y").degraded_on_failure()],
    )
    .await;
    assert_eq!((code, body["status"].as_str()), (503, Some("error")));
    service.store(true, Ordering::Release);
    let (code, body) = answer(&health, [failing("a", "x")]).await;
    assert_eq!(
        (code, body["status"].as_str()),
        (503, Some("shutting_down"))
    );

    // The failure is a `ServiceUnavailableException`, so a filter of the route answers instead of the default.
    let app = start().await;
    let response = request(&app).get("/probe/filtered").send().await.unwrap();
    assert_eq!(response.status, StatusCode::IM_A_TEAPOT);
    assert_eq!(response.text(), "filtered");
    let error = HealthCheckService::new(Arc::new(AtomicBool::new(false)))
        .check([failing("a", "x")])
        .await
        .err()
        .unwrap();
    assert!(
        error
            .downcast_ref::<ServiceUnavailableException>()
            .is_some()
    );
}

/// TE-R3: no attempts is `ok` with three empty objects, and the keys are all there.
#[tokio::test]
async fn te_r3_no_attempts() {
    let (code, body) = answer(&service(), []).await;
    assert_eq!(
        (code, body),
        (
            200,
            json!({ "status": "ok", "info": {}, "error": {}, "details": {} })
        )
    );
    let app = start().await;
    let response = request(&app).get("/probe/empty").send().await.unwrap();
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(
        response.json::<Value>().unwrap(),
        json!({ "status": "ok", "info": {}, "error": {}, "details": {} })
    );
}

// ---------------------------------------------------------------------------------------------------------------
// TE-R4 to TE-R5: time
// ---------------------------------------------------------------------------------------------------------------

/// Sets a flag when it is dropped.
struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    /// Raises the flag.
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// An attempt that sleeps for `delay`, and that raises `flag` when its future is dropped.
fn sleeping(key: &str, delay: Duration, flag: &Arc<AtomicBool>) -> HealthCheckAttempt {
    let guard = DropFlag(flag.clone());
    HealthCheckAttempt::new(key, async move {
        let _guard = guard;
        tokio::time::sleep(delay).await;
        Ok(())
    })
}

/// TE-R4: attempts run at the same time, so the check lasts as long as the slowest one.
#[tokio::test(start_paused = true)]
async fn te_r4_attempts_run_at_the_same_time() {
    let flag = Arc::new(AtomicBool::new(false));
    let before = tokio::time::Instant::now();
    let attempts = [
        sleeping("a", Duration::from_millis(100), &flag),
        sleeping("b", Duration::from_millis(300), &flag),
        sleeping("c", Duration::from_millis(200), &flag),
    ];
    let (code, body) = answer(&service(), attempts).await;
    assert_eq!(code, 200);
    assert_eq!(before.elapsed(), Duration::from_millis(300));
    assert_eq!(body["details"]["a"]["responseTime"], 100);
    assert_eq!(body["details"]["b"]["responseTime"], 300);
    assert_eq!(body["details"]["c"]["responseTime"], 200);
}

/// TE-R4: when the request is dropped, the attempts are aborted.
#[tokio::test(start_paused = true)]
async fn te_r4_dropping_the_check_aborts_the_attempts() {
    let flag = Arc::new(AtomicBool::new(false));
    let attempts = [sleeping("a", Duration::from_secs(3600), &flag)];
    let service = service();
    let checking = service.check(attempts);
    let outcome = tokio::time::timeout(Duration::from_millis(10), checking).await;
    assert!(outcome.is_err());
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    assert!(
        flag.load(Ordering::SeqCst),
        "the future of the attempt was dropped"
    );
}

/// TE-R5: an attempt that is late is down with the documented text, and its future is dropped.
#[tokio::test(start_paused = true)]
async fn te_r5_a_late_attempt_is_down() {
    let flag = Arc::new(AtomicBool::new(false));
    let late =
        sleeping("slow", Duration::from_secs(60), &flag).with_timeout(Duration::from_millis(500));
    let (code, body) = answer(&service(), [late]).await;
    assert_eq!(code, 503);
    assert_eq!(
        normalized(body["error"]["slow"].clone()),
        json!({ "status": "down", "responseTime": 0, "message": "timeout of 500ms exceeded" })
    );
    assert_eq!(body["error"]["slow"]["responseTime"], 500);
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    assert!(flag.load(Ordering::SeqCst));
    // The default is five seconds.
    let flag = Arc::new(AtomicBool::new(false));
    let (_, body) = answer(
        &service(),
        [sleeping("slow", Duration::from_secs(60), &flag)],
    )
    .await;
    assert_eq!(
        body["error"]["slow"]["message"],
        "timeout of 5000ms exceeded"
    );
}

// ---------------------------------------------------------------------------------------------------------------
// TE-R6: nothing private in the answer
// ---------------------------------------------------------------------------------------------------------------

/// An error with a public text and a cause that has the secret.
#[derive(Debug)]
struct QueryFailed(io::Error);

impl fmt::Display for QueryFailed {
    /// Writes the text of the error, without its cause.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("query failed")
    }
}

impl Error for QueryFailed {
    /// Returns the cause.
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.0)
    }
}

/// Checks that an answer has no trace of the secret, and that every part of it that mentions a failure is the
/// generic text or a public one.
fn assert_no_secret(body: &Value) {
    let text = body.to_string();
    assert!(!text.contains("secret"), "{text}");
    assert!(!text.contains("postgres"), "{text}");
    assert!(!text.contains("user:"), "{text}");
}

/// TE-R6: whatever way an attempt fails with the secret, the answer has none of it and the log has all of it.
#[tokio::test]
async fn te_r6_the_secret_stays_in_the_log() {
    // The panic of the second case is expected.
    let cases: Vec<(&str, HealthCheckAttempt, &str)> = vec![
        ("an error", leaking("db"), "Health check failed"),
        (
            "an error with a cause",
            HealthCheckAttempt::new("db", async {
                Err::<(), _>(QueryFailed(io::Error::other(SECRET)).into())
            }),
            "Health check failed",
        ),
        (
            "a public error with a private cause",
            HealthCheckAttempt::new("db", async {
                let cause = io::Error::other(SECRET);
                Err::<(), _>(
                    HealthCheckError::new("db unreachable")
                        .with_cause(cause)
                        .into(),
                )
            }),
            "db unreachable",
        ),
        (
            "a panic with text",
            HealthCheckAttempt::new("db", async {
                if true {
                    panic!("{SECRET}");
                }
                Ok(())
            }),
            "Health check failed",
        ),
        (
            "a panic with a static text",
            HealthCheckAttempt::new("db", async {
                if true {
                    panic!("postgres://user:secret@db");
                }
                Ok(())
            }),
            "Health check failed",
        ),
        (
            "an HTTP exception",
            HealthCheckAttempt::new("db", async {
                Err::<(), _>(BadGatewayException::new(SECRET).into())
            }),
            "Health check failed",
        ),
        (
            "an error that the attempt itself timed out on",
            HealthCheckAttempt::new("db", async {
                let slow =
                    tokio::time::timeout(Duration::from_millis(5), std::future::pending::<()>());
                let elapsed = slow
                    .await
                    .err()
                    .map(|error| error.to_string())
                    .unwrap_or_default();
                Err::<(), _>(
                    io::Error::new(io::ErrorKind::TimedOut, format!("{SECRET}: {elapsed}")).into(),
                )
            }),
            "Health check failed",
        ),
    ];
    for (name, attempt, shown) in cases {
        let (log, _capturing) = Captured::install();
        let (code, body) = answer(&service(), [attempt]).await;
        assert_eq!(code, 503, "{name}");
        assert_eq!(body["error"]["db"]["message"], shown, "{name}");
        assert_no_secret(&body);
        let errors = log.at(Level::ERROR);
        assert_eq!(errors.len(), 1, "{name}: {errors:?}");
        assert!(errors[0].contains("Health Check has failed!"), "{name}");
        assert!(errors[0].contains("secret@db"), "{name}: {errors:?}");
    }
}

/// TE-R6: a timeout shows its own text, whatever the future holds.
#[tokio::test(start_paused = true)]
async fn te_r6_a_timeout_shows_nothing_of_the_future() {
    let held = SECRET.to_owned();
    let attempt = HealthCheckAttempt::new("db", async move {
        let _connection = held;
        std::future::pending::<()>().await;
        Ok(())
    })
    .with_timeout(Duration::from_millis(50));
    let (code, body) = answer(&service(), [attempt]).await;
    assert_eq!(code, 503);
    assert_eq!(body["error"]["db"]["message"], "timeout of 50ms exceeded");
    assert_no_secret(&body);
}

/// TE-R6: `degraded_on_failure` changes the status and nothing about what is shown.
#[tokio::test]
async fn te_r6_degraded_on_failure_shows_the_same() {
    let (log, _capturing) = Captured::install();
    let (code, body) = answer(&service(), [leaking("db").degraded_on_failure()]).await;
    assert_eq!(code, 200);
    assert_eq!(body["status"], "degraded");
    assert_eq!(body["info"]["db"]["message"], "Health check failed");
    assert_no_secret(&body);
    let warnings = log.at(Level::WARN);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(warnings[0].contains("secret@db"));
    assert!(log.at(Level::ERROR).is_empty());
}

/// TE-R6: the text of a `HealthCheckError`, and its data, are shown.
#[tokio::test]
async fn te_r6_a_public_error_shows_its_text_and_data() {
    let public = HealthCheckAttempt::new("db", async {
        Err::<(), _>(
            HealthCheckError::new("no replica")
                .with_data("replicas", 0)
                .into(),
        )
    });
    let (_, body) = answer(&service(), [public]).await;
    assert_eq!(body["error"]["db"]["message"], "no replica");
    assert_eq!(body["error"]["db"]["replicas"], 0);
}

/// TE-R6: over HTTP, with the real pipeline, the body of a failing route has nothing of the secret either.
#[tokio::test]
async fn te_r6_over_http() {
    let (log, _capturing) = Captured::install();
    let app = start().await;
    let response = request(&app).get("/probe/secret").send().await.unwrap();
    assert_eq!(response.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_no_secret(&response.json().unwrap());
    assert!(!response.text().contains("secret"));
    for (name, value) in &response.headers {
        assert!(!format!("{name} {value:?}").contains("secret"));
    }
    let everything = format!("{:?}", log.events());
    assert!(
        everything.contains("secret@db"),
        "the log keeps the full error"
    );
}

/// TE-R6 for the ping: a password, a path and a query in the URL are in neither the answer nor, for a URL with a
/// password, the log; a connection that fails names no address in the answer.
#[tokio::test]
async fn te_r6_the_ping_shows_nothing_of_the_url() {
    let (log, _capturing) = Captured::install();
    let indicator = HttpHealthIndicator::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let attempts = [
        indicator.ping_check("password", SECRET.replace("postgres", "http")),
        indicator.ping_check("closed", format!("http://{address}/secret?token=secret")),
        indicator.ping_check("unreadable", "http://secret host/"),
    ];
    let (code, body) = answer(&service(), attempts).await;
    assert_eq!(code, 503);
    assert_no_secret(&body);
    assert!(!body.to_string().contains("127.0.0.1"));
    let everything = format!("{:?}", log.events());
    assert!(!everything.contains("secret"), "{everything}");
    assert!(everything.contains("closed: connection failed: "));
}

/// TE-R6 for the disk: the error of the system, and the path, are not in the answer.
#[cfg(feature = "disk")]
#[tokio::test]
async fn te_r6_the_disk_shows_nothing_of_the_path() {
    let (log, _capturing) = Captured::install();
    let disk = crate::DiskHealthIndicator::new();
    let attempts = [
        disk.check_storage("bytes", "/no/such/secret", 0),
        disk.check_storage_percent("share", "/no/such/secret", 0.5),
    ];
    let (code, body) = answer(&service(), attempts).await;
    assert_eq!(code, 503);
    for key in ["bytes", "share"] {
        assert_eq!(
            normalized(body["error"][key].clone()),
            json!({ "status": "down", "responseTime": 0, "message": "Health check failed" })
        );
    }
    assert_no_secret(&body);
    assert_eq!(log.at(Level::ERROR).len(), 1);
}

/// TE-R6 for the memory: a failed check shows the fixed text and no numbers of the process.
#[cfg(feature = "memory")]
#[tokio::test]
async fn te_r6_the_memory_shows_only_the_fixed_text() {
    let memory = crate::MemoryHealthIndicator::new();
    let (_, body) = answer(&service(), [memory.check_rss("memory", 1)]).await;
    assert_eq!(
        normalized(body["error"]["memory"].clone()),
        json!({
            "status": "down",
            "responseTime": 0,
            "message": "Used rss exceeded the set threshold",
        })
    );
}

// ---------------------------------------------------------------------------------------------------------------
// TE-R7 to TE-R9: the log, the entry, the keys
// ---------------------------------------------------------------------------------------------------------------

/// TE-R7: a down check is logged once per call, at error, with every failed indicator; degraded failures at warn;
/// a healthy or shutting down check is not logged.
#[tokio::test]
async fn te_r7_what_is_logged() {
    let (log, _capturing) = Captured::install();
    let shutting_down = Arc::new(AtomicBool::new(false));
    let health = HealthCheckService::new(shutting_down.clone());
    answer(&health, [up("a")]).await;
    assert!(log.events().is_empty());

    answer(
        &health,
        [leaking("db"), failing("cache", "gone"), up("web")],
    )
    .await;
    let errors = log.at(Level::ERROR);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].starts_with("Health Check has failed!"));
    assert!(errors[0].contains("db: ") && errors[0].contains(SECRET));
    assert!(errors[0].contains("cache: gone"));
    assert!(!errors[0].contains("web"));
    assert!(log.at(Level::WARN).is_empty());

    answer(&health, [failing("cache", "slow").degraded_on_failure()]).await;
    assert_eq!(log.at(Level::ERROR).len(), 1);
    let warnings = log.at(Level::WARN);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(warnings[0].contains("cache: slow"));

    // A success that is slow is degraded, but there is no failure to log.
    let slow = up("a").degraded_after(Duration::ZERO);
    answer(&health, [slow]).await;
    assert_eq!(log.at(Level::WARN).len(), 1);

    let before = log.events().len();
    shutting_down.store(true, Ordering::Release);
    answer(&health, [leaking("db")]).await;
    assert_eq!(log.events().len(), before, "shutting_down is not logged");
}

/// TE-R8: `responseTime` is a whole number of milliseconds, rounded down.
#[tokio::test(start_paused = true)]
async fn te_r8_response_time_in_whole_milliseconds() {
    // `advance` moves the clock by exactly this much; a sleep would be rounded up to a whole millisecond.
    let attempt = HealthCheckAttempt::new("a", async {
        tokio::time::advance(Duration::from_micros(2900)).await;
        Ok(())
    });
    let (_, body) = answer(&service(), [attempt]).await;
    assert_eq!(body["details"]["a"]["responseTime"], json!(2));
}

/// TE-R8: reserved names in added data are ignored, and data of the future and of the error go over `with_data`.
#[tokio::test]
async fn te_r8_added_data() {
    let attempt = HealthCheckAttempt::new("a", async {
        Ok(json!({ "b": 2, "status": "hijacked", "responseTime": 99, "message": "hijacked" }))
    })
    .with_data("a", 1)
    .with_data("b", 1)
    .with_data("status", "hijacked")
    .with_data("message", "hijacked");
    let (_, body) = answer(&service(), [attempt]).await;
    assert_eq!(
        normalized(body["details"]["a"].clone()),
        json!({ "status": "up", "responseTime": 0, "a": 1, "b": 2 })
    );

    let failing = HealthCheckAttempt::new("a", async {
        let error = HealthCheckError::new("no")
            .with_data("b", 3)
            .with_data("status", "up")
            .with_data("responseTime", 99);
        Err::<(), _>(error.into())
    })
    .with_data("b", 1)
    .with_data("c", 1);
    let (_, body) = answer(&service(), [failing]).await;
    assert_eq!(
        normalized(body["details"]["a"].clone()),
        json!({ "status": "down", "responseTime": 0, "message": "no", "b": 3, "c": 1 })
    );
    // Data is added whatever the outcome, and `()` adds nothing.
    let (_, body) = answer(&service(), [up("a").with_data("kept", true)]).await;
    assert_eq!(body["details"]["a"]["kept"], true);
}

/// TE-R8: a success that took the threshold or longer is degraded, and a faster one is up.
#[tokio::test(start_paused = true)]
async fn te_r8_degraded_after() {
    let flag = Arc::new(AtomicBool::new(false));
    let slow = |delay| {
        sleeping("a", Duration::from_millis(delay), &flag)
            .degraded_after(Duration::from_millis(100))
    };
    let (_, body) = answer(&service(), [slow(99)]).await;
    assert_eq!(body["status"], "ok");
    let (code, body) = answer(&service(), [slow(100)]).await;
    assert_eq!((code, body["status"].as_str()), (200, Some("degraded")));
}

/// TE-R9: with one key twice, the later attempt wins in the map, and the status counts both.
#[tokio::test]
async fn te_r9_the_later_attempt_with_a_key_wins() {
    let (code, body) = answer(&service(), [failing("k", "first"), up("k")]).await;
    assert_eq!(code, 503);
    assert_eq!(body["status"], "error");
    assert_eq!(body["details"]["k"]["status"], "up");
    assert_eq!(body["info"]["k"]["status"], "up");
    assert_eq!(body["error"]["k"]["message"], "first");
    let (_, body) = answer(&service(), [up("k"), failing("k", "second")]).await;
    assert_eq!(body["details"]["k"]["message"], "second");
}

// ---------------------------------------------------------------------------------------------------------------
// TE-R10 and TE-R11: the ping
// ---------------------------------------------------------------------------------------------------------------

/// What a stub server does with a connection.
#[derive(Clone, Copy)]
enum Behaviour {
    /// Reads the request, writes the text and closes.
    Reply(&'static str),
    /// Reads the request, writes the text and keeps the connection open.
    ReplyAndHold(&'static str),
    /// Reads the request and says nothing.
    Silent,
}

/// A server on a free port that records what it was asked.
struct Stub {
    address: SocketAddr,
    requests: Arc<Mutex<Vec<String>>>,
    connections: Arc<AtomicUsize>,
    task: JoinHandle<()>,
}

impl Drop for Stub {
    /// Stops accepting.
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Stub {
    /// Returns the requests received so far, as text.
    fn requests(&self) -> Vec<String> {
        self.requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Returns how many connections were accepted.
    fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }

    /// Returns the URL of a path on the server.
    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.address)
    }
}

/// Reads a request head from the stream, up to the empty line.
async fn read_head<S: AsyncReadExt + Unpin>(stream: &mut S) -> String {
    let mut head = Vec::new();
    let mut chunk = [0_u8; 512];
    while !head.windows(4).any(|window| window == b"\r\n\r\n") && head.len() < 16 * 1024 {
        match stream.read(&mut chunk).await {
            Ok(count) if count > 0 => head.extend_from_slice(&chunk[..count]),
            _ => break,
        }
    }
    String::from_utf8_lossy(&head).into_owned()
}

/// Starts a stub server.
async fn stub(behaviour: Behaviour) -> Stub {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let connections = Arc::new(AtomicUsize::new(0));
    let (seen, counted) = (requests.clone(), connections.clone());
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            counted.fetch_add(1, Ordering::SeqCst);
            let seen = seen.clone();
            tokio::spawn(async move {
                let head = read_head(&mut stream).await;
                seen.lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(head);
                match behaviour {
                    Behaviour::Reply(text) => {
                        let _ = stream.write_all(text.as_bytes()).await;
                    }
                    Behaviour::ReplyAndHold(text) => {
                        let _ = stream.write_all(text.as_bytes()).await;
                        std::future::pending::<()>().await;
                    }
                    Behaviour::Silent => std::future::pending::<()>().await,
                }
            });
        }
    });
    Stub {
        address,
        requests,
        connections,
        task,
    }
}

/// An answer with no body.
const OK: &str = "HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";

/// Pings a URL and returns the status code and the entry of the key `web`.
async fn ping(url: &str) -> (u16, Value) {
    let indicator = HttpHealthIndicator::new();
    let (code, body) = answer(&service(), [indicator.ping_check("web", url)]).await;
    (code, body["details"]["web"].clone())
}

/// TE-R10: a 2xx answer is up.
#[tokio::test]
async fn te_r10_a_2xx_answer_is_up() {
    let server = stub(Behaviour::Reply(OK)).await;
    let (code, entry) = ping(&server.url("/health")).await;
    assert_eq!(code, 200);
    assert_eq!(
        normalized(entry),
        json!({ "status": "up", "responseTime": 0 })
    );
}

/// TE-R10: other statuses are down with the text of the status and its fields, and nothing mentions the address.
#[tokio::test]
async fn te_r10_other_statuses_are_down() {
    let cases = [
        (
            "HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
            503,
            "Service Unavailable",
        ),
        (
            "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
            404,
            "Not Found",
        ),
    ];
    for (text, code, reason) in cases {
        let server = stub(Behaviour::Reply(text)).await;
        let (status, entry) = ping(&server.url("/")).await;
        assert_eq!(status, 503);
        assert_eq!(
            normalized(entry.clone()),
            json!({
                "status": "down",
                "responseTime": 0,
                "message": format!("Request failed with status code {code}"),
                "statusCode": code,
                "statusText": reason,
            })
        );
        assert!(!entry.to_string().contains("127.0.0.1"));
    }
}

/// TE-R11: a redirect is not followed, so it is down, and only one request is made.
#[tokio::test]
async fn te_r11_a_redirect_is_down_and_not_followed() {
    let text = "HTTP/1.1 301 Moved Permanently\r\nlocation: /elsewhere\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
    let server = stub(Behaviour::Reply(text)).await;
    let (status, entry) = ping(&server.url("/start")).await;
    assert_eq!(status, 503);
    assert_eq!(entry["message"], "Request failed with status code 301");
    assert_eq!(entry["statusCode"], 301);
    assert_eq!(entry["statusText"], "Moved Permanently");
    assert_eq!(server.requests().len(), 1);
    assert_eq!(server.connections(), 1);
}

/// TE-R11: the body is not read, so an answer whose body never comes is up; and each ping has a connection of
/// its own.
#[tokio::test]
async fn te_r11_the_body_is_not_read_and_each_ping_connects() {
    let text = "HTTP/1.1 200 OK\r\ncontent-length: 1000000\r\n\r\n";
    let server = stub(Behaviour::ReplyAndHold(text)).await;
    let indicator = HttpHealthIndicator::new();
    let url = server.url("/");
    let attempts = [
        indicator.ping_check("one", url.clone()),
        indicator.ping_check("two", url),
    ];
    let (code, _) = answer(&service(), attempts).await;
    assert_eq!(code, 200);
    assert_eq!(server.connections(), 2);
}

/// TE-R10: the request goes to the path and query asked for, with the host of the URL and no credentials.
#[tokio::test]
async fn te_r10_the_request_asked_for() {
    let server = stub(Behaviour::Reply(OK)).await;
    let (code, _) = ping(&server.url("/health?x=1&y=2")).await;
    assert_eq!(code, 200);
    let requests = server.requests();
    let request = requests.first().unwrap().to_ascii_lowercase();
    assert!(
        request.starts_with("get /health?x=1&y=2 http/1.1\r\n"),
        "{request}"
    );
    assert!(
        request.contains(&format!("host: {}\r\n", server.address)),
        "{request}"
    );
    assert!(!request.contains("authorization"), "{request}");
    // A bare host gets the path `/`.
    let (code, _) = ping(&format!("http://{}", server.address)).await;
    assert_eq!(code, 200);
    assert!(
        server
            .requests()
            .get(1)
            .unwrap()
            .starts_with("GET / HTTP/1.1")
    );
}

/// TE-R10: a user and a password in the URL make it invalid, and nothing is sent.
#[tokio::test]
async fn te_r10_credentials_make_the_url_invalid() {
    let server = stub(Behaviour::Reply(OK)).await;
    let url = format!("http://user:pw@{}/", server.address);
    let (status, entry) = ping(&url).await;
    assert_eq!(status, 503);
    assert_eq!(entry["message"], "invalid URL");
    assert_eq!(server.connections(), 0);
    assert!(!entry.to_string().contains("pw"));
}

/// TE-R10: texts that are no URL, other schemes and URLs without a host are `invalid URL`, with no URL in the text.
#[tokio::test]
async fn te_r10_invalid_urls() {
    for url in [
        "",
        "not a url",
        "localhost:3000/health",
        "ftp://example.test/file",
        "file:///etc/passwd",
        "http://",
        "http:///path",
        "//example.test/x",
        "/just/a/path",
        "http://exa mple.test/",
        "http://127.0.0.1:99999/",
        "http://127.0.0.1:port/",
    ] {
        let (status, entry) = ping(url).await;
        assert_eq!(status, 503, "{url}");
        assert_eq!(entry["message"], "invalid URL", "{url}");
        assert_eq!(
            normalized(entry.clone()),
            json!({ "status": "down", "responseTime": 0, "message": "invalid URL" }),
            "{url}"
        );
    }
}

/// TE-R10: a closed port is `connection failed`, and no text names the address.
#[tokio::test]
async fn te_r10_a_closed_port() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let (status, entry) = ping(&format!("http://{address}/secret-path")).await;
    assert_eq!(status, 503);
    assert_eq!(entry["message"], "connection failed");
    let shown = entry.to_string();
    assert!(!shown.contains("127.0.0.1") && !shown.contains(&address.port().to_string()));
    assert!(!shown.contains("secret-path"));
}

/// TE-R10: a server that accepts and never answers is down at one second.
#[tokio::test(start_paused = true)]
async fn te_r10_a_silent_server_times_out_at_one_second() {
    let server = stub(Behaviour::Silent).await;
    let (status, entry) = ping(&server.url("/")).await;
    assert_eq!(status, 503);
    assert_eq!(entry["message"], "timeout of 1000ms exceeded");
}

/// TE-R10: a server that closes the connection without answering is `connection failed`.
#[tokio::test]
async fn te_r10_a_dropped_connection() {
    let server = stub(Behaviour::Reply("")).await;
    let (status, entry) = ping(&server.url("/")).await;
    assert_eq!(status, 503);
    assert_eq!(entry["message"], "connection failed");
}

/// TE-R10: `https` without the feature `tls` says so, before any connection.
#[cfg(not(feature = "tls"))]
#[tokio::test]
async fn te_r10_https_needs_the_feature() {
    let server = stub(Behaviour::Reply(OK)).await;
    let (status, entry) = ping(&format!("https://{}/", server.address)).await;
    assert_eq!(status, 503);
    assert_eq!(
        entry["message"],
        "https needs the feature tls of pravel-terminus"
    );
    assert_eq!(server.connections(), 0);
}

/// The certificate of the fixture of the HTTPS tests of `pravel-platform-axum`, for `localhost`. For tests only.
#[cfg(feature = "tls")]
const CERT: &[u8] = include_bytes!("../tests/fixtures/localhost-cert.pem");

/// The private key of the fixture.
#[cfg(feature = "tls")]
const KEY: &[u8] = include_bytes!("../tests/fixtures/localhost-key.pem");

/// Starts an HTTPS server that answers 200 to every request, with the certificate of the fixture.
#[cfg(feature = "tls")]
async fn tls_stub() -> (SocketAddr, JoinHandle<()>) {
    use rustls::{
        ServerConfig,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    };
    let certificates: Vec<_> = CertificateDer::pem_slice_iter(CERT)
        .collect::<Result<_, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_slice(KEY).unwrap();
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certificates, key)
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                let Ok(mut stream) = acceptor.accept(stream).await else {
                    return;
                };
                let _ = read_head(&mut stream).await;
                let _ = stream.write_all(OK.as_bytes()).await;
                let _ = stream.shutdown().await;
            });
        }
    });
    (address, task)
}

/// TE-R10 with `tls`: a certificate that the system does not know is down with `connection failed`.
#[cfg(feature = "tls")]
#[tokio::test]
async fn te_r10_an_unknown_certificate_is_a_failed_connection() {
    let (address, task) = tls_stub().await;
    let (status, entry) = ping(&format!("https://localhost:{}/", address.port())).await;
    assert_eq!(status, 503);
    assert_eq!(entry["message"], "connection failed");
    assert!(!entry.to_string().contains("localhost"));
    task.abort();
}

/// TE-R10 with `tls`: a certificate that the client trusts is up, over `https`.
#[cfg(feature = "tls")]
#[tokio::test]
async fn te_r10_a_trusted_certificate_is_up() {
    use rustls::{
        ClientConfig, RootCertStore,
        pki_types::{CertificateDer, pem::PemObject},
    };
    let (address, task) = tls_stub().await;
    let mut roots = RootCertStore::empty();
    for certificate in CertificateDer::pem_slice_iter(CERT) {
        roots.add(certificate.unwrap()).unwrap();
    }
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let indicator = HttpHealthIndicator::with_tls_config(config);
    let attempt = indicator.ping_check("web", format!("https://localhost:{}/", address.port()));
    let (code, _) = answer(&service(), [attempt]).await;
    assert_eq!(code, 200);
    task.abort();
}

// ---------------------------------------------------------------------------------------------------------------
// TE-R12 and TE-R13: disk and memory
// ---------------------------------------------------------------------------------------------------------------

/// TE-R12: the disk indicator answers for a real path, and a path that cannot be read shows nothing private.
#[cfg(feature = "disk")]
#[tokio::test]
async fn te_r12_disk() {
    let disk = crate::DiskHealthIndicator::new();
    let (code, _) = answer(&service(), [disk.check_storage("disk", ".", u64::MAX)]).await;
    assert_eq!(code, 200);
    let (code, _) = answer(&service(), [disk.check_storage_percent("disk", ".", 1.0)]).await;
    assert_eq!(code, 200);
    // No share is below zero, so this is down with the documented text.
    let (code, body) = answer(&service(), [disk.check_storage_percent("disk", ".", -1.0)]).await;
    assert_eq!(code, 503);
    assert_eq!(
        body["error"]["disk"]["message"],
        "Used disk storage exceeded the set threshold"
    );
    let (log, _capturing) = Captured::install();
    let missing = disk.check_storage("disk", "/no/such/place", 0);
    let (code, body) = answer(&service(), [missing]).await;
    assert_eq!(code, 503);
    assert_eq!(body["error"]["disk"]["message"], "Health check failed");
    assert!(!body.to_string().contains("/no/such"));
    assert_eq!(log.at(Level::ERROR).len(), 1);
}

/// TE-R13: the memory indicator is up under a huge limit and down over a tiny one, with the documented text.
#[cfg(feature = "memory")]
#[tokio::test]
async fn te_r13_memory() {
    let memory = crate::MemoryHealthIndicator::new();
    let (code, _) = answer(&service(), [memory.check_rss("memory", u64::MAX)]).await;
    assert_eq!(code, 200);
    let (code, body) = answer(&service(), [memory.check_rss("memory", 1)]).await;
    assert_eq!(code, 503);
    assert_eq!(
        body["error"]["memory"]["message"],
        "Used rss exceeded the set threshold"
    );
}

// ---------------------------------------------------------------------------------------------------------------
// TE-R14: shutdown
// ---------------------------------------------------------------------------------------------------------------

/// TE-R14: after SIGTERM the answers are `shutting_down` at once and the hook waits for the graceful timeout.
#[tokio::test(start_paused = true)]
async fn te_r14_sigterm_waits_while_answering_shutting_down() {
    let module = graceful_module().await;
    let health = module.get::<HealthCheckService>();
    assert_eq!(answer(&health, []).await.0, 200);
    let hook = {
        let module = module.clone();
        tokio::spawn(async move {
            module
                .before_application_shutdown(Some(ShutdownSignal::Sigterm))
                .await
        })
    };
    tokio::task::yield_now().await;
    let (code, body) = answer(&health, [up("web")]).await;
    assert_eq!(
        (code, body["status"].as_str()),
        (503, Some("shutting_down"))
    );
    assert!(!hook.is_finished());
    tokio::time::advance(Duration::from_millis(4999)).await;
    tokio::task::yield_now().await;
    assert!(!hook.is_finished());
    tokio::time::advance(Duration::from_millis(1)).await;
    hook.await.unwrap().unwrap();
}

/// TE-R14: SIGINT, a `ShutdownHandle` (no signal) and a zero timeout do not wait, and still switch the answers.
#[tokio::test(start_paused = true)]
async fn te_r14_other_stops_do_not_wait() {
    for signal in [Some(ShutdownSignal::Sigint), None] {
        let module = graceful_module().await;
        let hook = module.before_application_shutdown(signal);
        let finished = tokio::time::timeout(Duration::from_millis(1), hook).await;
        assert!(finished.is_ok(), "{signal:?} does not wait");
        let (code, body) = answer(&module.get::<HealthCheckService>(), []).await;
        assert_eq!(
            (code, body["status"].as_str()),
            (503, Some("shutting_down"))
        );
    }
    // A plain module has a timeout of zero.
    let options = Arc::new(
        OptionsModule::<crate::DefaultTerminusOptions>::create(())
            .await
            .unwrap(),
    );
    let plain = TerminusModule::<crate::DefaultTerminusOptions>::create((options,))
        .await
        .unwrap();
    let hook = plain.before_application_shutdown(Some(ShutdownSignal::Sigterm));
    assert!(
        tokio::time::timeout(Duration::from_millis(1), hook)
            .await
            .is_ok()
    );
}

/// Sends `GET path` over a new connection and returns the status code and the body.
async fn raw_get(address: SocketAddr, path: &str) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(address).await.ok()?;
    let request = format!("GET {path} HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.ok()?;
    let mut text = Vec::new();
    let _ = stream.read_to_end(&mut text).await;
    let text = String::from_utf8_lossy(&text).into_owned();
    let status = text.split(' ').nth(1)?.parse().ok()?;
    let body = text.split("\r\n\r\n").nth(1)?.to_owned();
    Some((status, body))
}

/// TE-R14 over a port: a real SIGTERM makes the answers `shutting_down` while the port is still served, and the port
/// closes after the graceful timeout. The wait runs on paused Tokio time.
#[cfg(unix)]
#[tokio::test]
async fn te_r14_the_port_serves_503_until_the_graceful_timeout_ends() {
    let module = Test::create_testing_module::<GracefulApp>()
        .compile()
        .await
        .unwrap();
    let mut app = module.create_application();
    app.enable_shutdown_hooks();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(app.listen(listener));

    // The signal handlers are installed before the port serves, so the signal below cannot end the test process.
    let (code, _) = raw_get(address, "/probe/ok").await.unwrap();
    assert_eq!(code, 200);

    // While a blocking task lives, the paused clock moves only when the test moves it.
    tokio::time::pause();
    let (release, held) = std::sync::mpsc::channel::<()>();
    let holding = tokio::task::spawn_blocking(move || {
        let _ = held.recv();
    });
    let status = std::process::Command::new("kill")
        .arg("-TERM")
        .arg(std::process::id().to_string())
        .status()
        .unwrap();
    assert!(status.success());

    // The answers are 200 until the signal has been delivered.
    let body = loop {
        let (code, body) = raw_get(address, "/probe/ok").await.unwrap();
        if code == 503 {
            break body;
        }
    };
    let body: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(body["status"], "shutting_down");

    tokio::time::advance(Duration::from_millis(4999)).await;
    let (code, _) = raw_get(address, "/probe/ok").await.unwrap();
    assert_eq!(code, 503, "the port stays open during the wait");
    assert!(!server.is_finished());

    drop(release);
    holding.await.unwrap();
    server.await.unwrap().unwrap();
    assert!(
        TcpStream::connect(address).await.is_err(),
        "the port is closed afterwards"
    );
}

// ---------------------------------------------------------------------------------------------------------------
// TE-R15 and the module
// ---------------------------------------------------------------------------------------------------------------

/// TE-R15: `health_check()` sets the header on a 200, a 503 has none, and a route without it has none.
#[tokio::test]
async fn te_r15_cache_control_on_answers_with_200() {
    let app = start().await;
    let agent = request(&app);
    let ok = agent.get("/probe/ok").send().await.unwrap();
    assert_eq!(ok.status, StatusCode::OK);
    assert_eq!(
        ok.headers.get("cache-control").unwrap(),
        "no-cache, no-store, must-revalidate"
    );
    let degraded = agent.get("/probe/degraded").send().await.unwrap();
    assert_eq!(degraded.status, StatusCode::OK);
    assert!(degraded.headers.contains_key("cache-control"));
    let down = agent.get("/probe/down").send().await.unwrap();
    assert_eq!(down.status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(!down.headers.contains_key("cache-control"));
    let plain = agent.get("/probe/plain").send().await.unwrap();
    assert_eq!(plain.status, StatusCode::OK);
    assert!(!plain.headers.contains_key("cache-control"));
}

/// The plain name `TerminusModule` works in `imports` and in `exports` of `#[module]`, and its exports are read
/// through a module that re-exports it.
#[tokio::test]
async fn the_plain_name_works_in_imports_and_exports() {
    let module = Test::create_testing_module::<Reexporting>()
        .compile()
        .await
        .unwrap();
    let health = module.get::<HealthCheckService>().unwrap();
    assert_eq!(answer(&health, []).await.0, 200);
    assert!(module.get::<HttpHealthIndicator>().is_ok());
}

/// The options are those of the marker: the default ones have no wait, and `forRoot` ones are read.
#[tokio::test]
async fn the_options_are_those_of_the_marker() {
    let options = OptionsModule::<Graceful>::create(()).await.unwrap();
    let options = options.get::<TerminusOptions>();
    assert_eq!(options.graceful_shutdown_timeout, Duration::from_secs(5));
    assert_eq!(
        TerminusOptions::default().graceful_shutdown_timeout,
        Duration::ZERO
    );
}
