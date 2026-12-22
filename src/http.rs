//! The ping of another service over HTTP (`FetchHealthIndicator`), with `hyper` and nothing else.

use std::time::Duration;

use http_body_util::Empty;
use hyper::{
    Request, StatusCode, Uri, body::Bytes, client::conn::http1, header::HOST, http::uri::Scheme,
};
use hyper_util::rt::TokioIo;
use pravel::{Exception, Result};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    task::JoinHandle,
};

use crate::{HealthCheckAttempt, HealthCheckError};

/// How long a ping may take unless told otherwise.
const PING_TIMEOUT: Duration = Duration::from_secs(1);

/// What the entry says about a URL that cannot be used.
const INVALID_URL: &str = "invalid URL";

/// What the entry says about a connection that could not be made or did not finish.
const CONNECTION_FAILED: &str = "connection failed";

/// What the entry says about `https` without the feature `tls`.
#[cfg(not(feature = "tls"))]
const NEEDS_TLS: &str = "https needs the feature tls of pravel-terminus";

/// Asks other services (`FetchHealthIndicator`).
pub struct HttpHealthIndicator {
    #[cfg(feature = "tls")]
    tls: std::sync::Arc<tls::Roots>,
}

impl HttpHealthIndicator {
    /// Creates the indicator.
    pub(crate) fn new() -> Self {
        Self {
            #[cfg(feature = "tls")]
            tls: std::sync::Arc::new(tls::Roots::default()),
        }
    }

    /// Creates an indicator that trusts the roots of `config`, for tests with a certificate of their own.
    #[cfg(all(test, feature = "tls"))]
    pub(crate) fn with_tls_config(config: rustls::ClientConfig) -> Self {
        Self {
            tls: std::sync::Arc::new(tls::Roots::with_config(config)),
        }
    }

    /// Sends `GET url`; up for a 2xx answer (`pingCheck`). Timeout: 1 second. `https` needs the feature `tls`.
    ///
    /// Redirects are not followed, so a 301 is down: check the address that serves. The body of the answer is not
    /// read, and each ping opens a connection of its own. A user and a password in the URL are refused. No text of
    /// the entry contains the URL.
    pub fn ping_check(&self, key: impl Into<String>, url: impl Into<String>) -> HealthCheckAttempt {
        let url = url.into();
        #[cfg(feature = "tls")]
        let tls = self.tls.clone();
        HealthCheckAttempt::new(key, async move {
            #[cfg(feature = "tls")]
            let status = get(&url, &tls).await?;
            #[cfg(not(feature = "tls"))]
            let status = get(&url).await?;
            answer(status)
        })
        .with_timeout(PING_TIMEOUT)
    }
}

/// Turns the status of the answer into the verdict: up for 2xx, otherwise down with the status as data.
fn answer(status: StatusCode) -> Result<()> {
    if status.is_success() {
        return Ok(());
    }
    let code = status.as_u16();
    let error = HealthCheckError::new(format!("Request failed with status code {code}"))
        .with_data("statusCode", code)
        .with_data("statusText", status.canonical_reason().unwrap_or(""));
    Err(error.into())
}

/// Builds the failure for a connection that did not work. The cause is for the log only.
fn connection_failed(cause: impl std::error::Error + Send + Sync + 'static) -> Exception {
    HealthCheckError::new(CONNECTION_FAILED)
        .with_cause(cause)
        .into()
}

/// Builds the failure for a URL that cannot be used.
fn invalid_url() -> Exception {
    HealthCheckError::new(INVALID_URL).into()
}

/// Where a ping goes.
struct Target {
    secure: bool,
    /// The host, without the brackets of an IPv6 address.
    host: String,
    port: u16,
    /// What the `Host` header says.
    authority: String,
    /// The path and the query.
    path: String,
}

impl Target {
    /// Reads a URL. Fails with "invalid URL" for a text that is not a URL, another scheme than `http` and `https`,
    /// no host, or a user and password.
    fn parse(url: &str) -> Result<Self> {
        let uri: Uri = url.parse().map_err(|_| invalid_url())?;
        let secure = match uri.scheme() {
            Some(scheme) if *scheme == Scheme::HTTP => false,
            Some(scheme) if *scheme == Scheme::HTTPS => true,
            _ => return Err(invalid_url()),
        };
        let authority = uri.authority().ok_or_else(invalid_url)?;
        if authority.as_str().contains('@') {
            return Err(invalid_url());
        }
        let host = authority
            .host()
            .trim_start_matches('[')
            .trim_end_matches(']');
        if host.is_empty() {
            return Err(invalid_url());
        }
        // A port that cannot be read, such as `:99999`, must not become the default one.
        let written = authority.as_str().strip_prefix(authority.host());
        let port = match authority.port_u16() {
            Some(port) => port,
            None if matches!(written, Some("" | ":")) => {
                if secure {
                    443
                } else {
                    80
                }
            }
            None => return Err(invalid_url()),
        };
        let path = match uri.query() {
            Some(query) => format!("{}?{query}", uri.path()),
            None => uri.path().to_owned(),
        };
        Ok(Self {
            secure,
            host: host.to_owned(),
            port,
            authority: authority.as_str().to_owned(),
            path,
        })
    }
}

/// Sends the request and returns the status of the answer.
#[cfg(feature = "tls")]
async fn get(url: &str, roots: &tls::Roots) -> Result<StatusCode> {
    let target = Target::parse(url)?;
    let connector = if target.secure {
        Some(roots.connector().await?)
    } else {
        None
    };
    let stream = connect(&target).await?;
    match connector {
        None => status_of(stream, &target).await,
        Some(connector) => {
            let name = server_name(&target.host)?;
            let secured = connector
                .connect(name, stream)
                .await
                .map_err(connection_failed)?;
            status_of(secured, &target).await
        }
    }
}

/// Reads the name that the certificate has to match.
#[cfg(feature = "tls")]
fn server_name(host: &str) -> Result<rustls::pki_types::ServerName<'static>> {
    rustls::pki_types::ServerName::try_from(host.to_owned()).map_err(|_| invalid_url())
}

/// Sends the request and returns the status of the answer.
#[cfg(not(feature = "tls"))]
async fn get(url: &str) -> Result<StatusCode> {
    let target = Target::parse(url)?;
    if target.secure {
        return Err(HealthCheckError::new(NEEDS_TLS).into());
    }
    let stream = connect(&target).await?;
    status_of(stream, &target).await
}

/// Opens a connection. Fails with "connection failed".
async fn connect(target: &Target) -> Result<TcpStream> {
    TcpStream::connect((target.host.as_str(), target.port))
        .await
        .map_err(connection_failed)
}

/// Aborts the task when dropped, so that the connection closes with the ping.
struct CloseOnDrop(JoinHandle<()>);

impl Drop for CloseOnDrop {
    /// Aborts the task of the connection.
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Sends `GET` on a stream that is open, and returns the status. The body is not read.
async fn status_of<S>(stream: S, target: &Target) -> Result<StatusCode>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut sender, connection) = http1::handshake::<_, Empty<Bytes>>(TokioIo::new(stream))
        .await
        .map_err(connection_failed)?;
    let _closing = CloseOnDrop(tokio::spawn(async move {
        // The outcome is the one of the request, which is read below.
        let _ = connection.await;
    }));
    let request = Request::builder()
        .uri(target.path.as_str())
        .header(HOST, target.authority.as_str())
        .body(Empty::<Bytes>::new())
        .map_err(|_| invalid_url())?;
    let response = sender
        .send_request(request)
        .await
        .map_err(connection_failed)?;
    Ok(response.status())
}

/// Certificates of the system, for `https`.
#[cfg(feature = "tls")]
mod tls {
    use std::sync::{Arc, OnceLock};

    use pravel::Result;
    use rustls::{ClientConfig, RootCertStore};
    use tokio_rustls::TlsConnector;

    use super::connection_failed;

    /// The connector of the pings, made on the first `https` ping.
    #[derive(Default)]
    pub(super) struct Roots {
        connector: OnceLock<TlsConnector>,
    }

    impl Roots {
        /// Returns the connector. The authorities of the system are read on a thread of the blocking pool, once.
        pub(super) async fn connector(&self) -> Result<TlsConnector> {
            if let Some(connector) = self.connector.get() {
                return Ok(connector.clone());
            }
            let config = tokio::task::spawn_blocking(system_config).await??;
            let connector = TlsConnector::from(Arc::new(config));
            Ok(self.connector.get_or_init(|| connector).clone())
        }

        /// Uses the configuration given, for tests that run a server with a certificate of their own.
        #[cfg(test)]
        pub(super) fn with_config(config: ClientConfig) -> Self {
            let connector = OnceLock::new();
            let _ = connector.set(TlsConnector::from(Arc::new(config)));
            Self { connector }
        }
    }

    /// Builds a configuration that trusts the authorities of the system, with HTTP/1.1 only.
    fn system_config() -> Result<ClientConfig> {
        let found = rustls_native_certs::load_native_certs();
        for error in &found.errors {
            tracing::debug!("a certificate of the system was not read: {error}");
        }
        let mut roots = RootCertStore::empty();
        let (added, ignored) = roots.add_parsable_certificates(found.certs);
        if ignored > 0 {
            tracing::debug!("{ignored} certificates of the system were not usable ({added} were)");
        }
        // Newer rustls marks this as deprecated only because the `ring` provider has no post-quantum key exchange.
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(connection_failed)?
            .with_root_certificates(roots)
            .with_no_client_auth();
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(config)
    }
}
