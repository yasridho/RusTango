use super::ClientError;
use futures_util::{SinkExt, StreamExt};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::client::Request;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{Error, Message};
use tokio_tungstenite::{
    connect_async_tls_with_config, Connector, MaybeTlsStream, WebSocketStream,
};

const CHATANGO_PORT: u16 = 8081;
const MAX_WEBSOCKET_PAYLOAD: usize = 64 * 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(10);

/// RFC 6455 transport driven by the embedding application's Tokio runtime.
pub(super) struct TungsteniteWebSocket {
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

impl TungsteniteWebSocket {
    pub(super) async fn connect(host: &str) -> Result<Self, ClientError> {
        Self::connect_with(host, rustls_connector()).await
    }

    pub(super) async fn connect_legacy_pm(host: &str) -> Result<Self, ClientError> {
        let connector = native_tls::TlsConnector::builder()
            .build()
            .map(Connector::NativeTls)
            .map_err(|error| ClientError::Transport {
                stage: "Native TLS setup",
                code: 0,
                message: error.to_string(),
            })?;
        Self::connect_with(host, connector).await
    }

    async fn connect_with(host: &str, connector: Connector) -> Result<Self, ClientError> {
        let request = chatango_request(host)?;
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_WEBSOCKET_PAYLOAD))
            .max_frame_size(Some(MAX_WEBSOCKET_PAYLOAD));
        let connected = timeout(
            IO_TIMEOUT,
            connect_async_tls_with_config(request, Some(config), true, Some(connector)),
        )
        .await
        .map_err(|_| timeout_error("WebSocket connect"))?;
        let (socket, _) = connected.map_err(|error| transport_error("WebSocket connect", error))?;
        Ok(Self { socket })
    }

    pub(super) async fn send_text(&mut self, text: &str) -> Result<(), ClientError> {
        let sent = timeout(
            IO_TIMEOUT,
            self.socket.send(Message::Text(text.to_owned().into())),
        )
        .await;
        sent.map_err(|_| timeout_error("WebSocket send"))?
            .map_err(|error| transport_error("WebSocket send", error))
    }

    pub(super) async fn read_text(&mut self) -> Result<String, ClientError> {
        self.read_text_with_timeout(IO_TIMEOUT).await
    }

    pub(super) async fn read_text_with_timeout(
        &mut self,
        operation_timeout: Duration,
    ) -> Result<String, ClientError> {
        let deadline = Instant::now() + operation_timeout;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(timeout_error("WebSocket receive"));
            }
            let received = timeout(remaining, self.socket.next())
                .await
                .map_err(|_| timeout_error("WebSocket receive"))?;
            match received {
                Some(Ok(Message::Text(text))) => return Ok(text.to_string()),
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => {
                    // Polling the stream queues the RFC-mandated pong. Flush it before
                    // the next potentially blocking Chatango read.
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Err(timeout_error("WebSocket pong"));
                    }
                    timeout(remaining, self.socket.flush())
                        .await
                        .map_err(|_| timeout_error("WebSocket pong"))?
                        .map_err(|error| transport_error("WebSocket pong", error))?;
                }
                Some(Ok(Message::Close(_)))
                | Some(Err(Error::ConnectionClosed | Error::AlreadyClosed))
                | None => return Err(ClientError::Disconnected),
                Some(Ok(Message::Binary(_) | Message::Frame(_))) => {
                    return Err(ClientError::Protocol)
                }
                Some(Err(error)) => return Err(transport_error("WebSocket receive", error)),
            }
        }
    }

    pub(super) async fn close(&mut self) {
        let _ = timeout(IO_TIMEOUT, self.socket.close(None)).await;
    }
}

fn rustls_connector() -> Connector {
    // Keep the existing classical-TLS fallback; an embedding application's
    // explicitly installed provider takes precedence, including a PQ provider.
    #[allow(deprecated, reason = "ring is the supported classical-TLS fallback")]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let provider = rustls::crypto::CryptoProvider::get_default()
        .expect("a TLS provider was installed")
        .clone();
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    Connector::Rustls(Arc::new(
        rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("the TLS provider supports the default protocol versions")
            .with_root_certificates(roots)
            .with_no_client_auth(),
    ))
}

fn chatango_request(host: &str) -> Result<Request, ClientError> {
    let mut request = format!("wss://{host}:{CHATANGO_PORT}/")
        .into_client_request()
        .map_err(|error| transport_error("WebSocket request", error))?;
    request.headers_mut().insert(
        "Origin",
        HeaderValue::from_static("https://st.chatango.com"),
    );
    Ok(request)
}

fn timeout_error(_: &'static str) -> ClientError {
    ClientError::Timeout
}

fn transport_error(stage: &'static str, error: Error) -> ClientError {
    let stage = match &error {
        Error::Tls(_) => "TLS handshake",
        Error::Http(_) => "HTTP WebSocket upgrade",
        // tokio-tungstenite 0.30 maps rustls handshake failures to Error::Io,
        // the same variant used by its preceding TCP connect. Keep that
        // ambiguity explicit instead of falsely reporting a framing failure.
        Error::Io(_) if stage == "WebSocket connect" => "TCP/TLS connect",
        Error::Io(error) if error.kind() == std::io::ErrorKind::TimedOut => "WebSocket timeout",
        _ => stage,
    };
    let code = match &error {
        Error::Io(error) => error.raw_os_error().unwrap_or_default(),
        _ => 0,
    };
    ClientError::Transport {
        stage,
        code,
        message: error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_matches_the_widget_websocket_endpoint_and_origin() {
        let request = chatango_request("s16.chatango.com").unwrap();
        assert_eq!(request.uri(), "wss://s16.chatango.com:8081/");
        assert_eq!(
            request.headers().get("Origin").unwrap(),
            "https://st.chatango.com"
        );
        assert_eq!(
            request.headers().get("Sec-WebSocket-Version").unwrap(),
            "13"
        );
    }

    #[test]
    fn tungstenite_errors_keep_the_failed_stage_visible() {
        let error = transport_error(
            "WebSocket receive",
            Error::Io(std::io::Error::from(std::io::ErrorKind::TimedOut)),
        );
        assert!(matches!(
            error,
            ClientError::Transport {
                stage: "WebSocket timeout",
                ..
            }
        ));

        let error = transport_error(
            "WebSocket connect",
            Error::Io(std::io::Error::from(std::io::ErrorKind::InvalidData)),
        );
        assert!(matches!(
            error,
            ClientError::Transport {
                stage: "TCP/TLS connect",
                ..
            }
        ));
    }
}
