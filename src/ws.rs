use crate::{
    error::JsonError,
    model::{deserialize_binary_event, Event},
};

use bytes::Bytes;
use futures::{SinkExt, StreamExt, TryStreamExt};
use serenity_voice_model::{serialize_binary_event, BinaryError};
use tokio::{
    net::TcpStream,
    time::{timeout, Duration},
};
#[cfg(feature = "tungstenite")]
use tokio_tungstenite::{
    tungstenite::{
        error::Error as TungsteniteError,
        protocol::{CloseFrame, WebSocketConfig as Config},
        Message,
    },
    MaybeTlsStream, WebSocketStream,
};
#[cfg(feature = "tws")]
use tokio_websockets::{
    CloseCode, Error as TwsError, Limits, MaybeTlsStream, Message, WebSocketStream,
};
use tracing::debug;
use url::Url;

pub struct WsStream(WebSocketStream<MaybeTlsStream<TcpStream>>);

const WS_SEND_TIMEOUT: Duration = Duration::from_secs(10);

impl WsStream {
    pub(crate) async fn connect(url: &Url, tcp: TcpStream) -> Result<Self> {
        #[cfg(feature = "tungstenite")]
        let (stream, _) = tokio_tungstenite::client_async_tls_with_config(
            url.as_str(),
            tcp,
            Some(
                Config::default()
                    // Voice gateway frames are mostly small; avoid 128 KiB per-connection defaults while still growing dynamically.
                    .read_buffer_size(8 * 1024)
                    .write_buffer_size(8 * 1024)
                    .max_message_size(None)
                    .max_frame_size(None),
            ),
            None,
        )
        .await?;
        #[cfg(feature = "tws")]
        let (stream, _) = {
            let host = url
                .host_str()
                .ok_or(TwsError::CannotResolveHost)?
                .trim_matches(['[', ']']);
            let connector = match url.scheme() {
                "wss" => tokio_websockets::Connector::new()?,
                "ws" => tokio_websockets::Connector::Plain,
                _ => return Err(TwsError::UnsupportedScheme.into()),
            };
            let tls = connector.wrap(host, tcp).await?;
            tokio_websockets::ClientBuilder::new()
                .limits(Limits::unlimited())
                .uri(url.as_str())
                .map_err(|_| TwsError::NoUriConfigured)?
                .connect_on(tls)
                .await?
        };

        Ok(Self(stream))
    }

    pub(crate) async fn recv_event(&mut self) -> Result<Option<Event>> {
        const TIMEOUT: Duration = Duration::from_millis(500);

        let ws_message = match timeout(TIMEOUT, self.0.next()).await {
            Ok(Some(Ok(v))) => Some(v),
            Ok(Some(Err(e))) => return Err(e.into()),
            Ok(None) => return Err(Error::WsClosed(None)),
            Err(_) => return Ok(None),
        };

        convert_ws_message(ws_message)
    }

    pub(crate) async fn recv_event_no_timeout(&mut self) -> Result<Option<Event>> {
        convert_ws_message(self.0.try_next().await?)
    }

    async fn send_message(&mut self, message: Message) -> Result<()> {
        match timeout(WS_SEND_TIMEOUT, self.0.send(message)).await {
            Ok(res) => Ok(res?),
            Err(_) => Err(Error::TimedOut),
        }
    }

    pub(crate) async fn send_json<T: serde::Serialize + ?Sized>(
        &mut self,
        value: &T,
    ) -> Result<()> {
        let message = crate::json::to_string(value).map(Message::text)?;
        self.send_message(message).await
    }

    pub(crate) async fn send_binary(&mut self, value: &Event) -> Result<()> {
        let message = serialize_binary_event(value).map(Message::binary)?;
        self.send_message(message).await
    }

    pub(crate) async fn close_normal(&mut self) {
        #[cfg(feature = "tungstenite")]
        let _ = timeout(
            WS_SEND_TIMEOUT,
            self.0.close(Some(CloseFrame {
                code: tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Normal,
                reason: "closing".into(),
            })),
        )
        .await;
        #[cfg(feature = "tws")]
        let _ = timeout(
            WS_SEND_TIMEOUT,
            self.0.close(Some(CloseCode::NORMAL), "closing"),
        )
        .await;
    }
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub enum Error {
    Json(JsonError),

    /// The discord voice gateway does not support or offer zlib compression.
    /// As a result, only text messages are expected.
    UnexpectedBinaryMessage(Bytes),

    #[cfg(feature = "tungstenite")]
    Ws(Box<TungsteniteError>),
    #[cfg(feature = "tws")]
    Ws(TwsError),

    #[cfg(feature = "tungstenite")]
    WsClosed(Option<CloseFrame>),
    #[cfg(feature = "tws")]
    WsClosed(Option<CloseCode>),

    Binary(BinaryError),

    TimedOut,
}

impl From<JsonError> for Error {
    fn from(e: JsonError) -> Error {
        Error::Json(e)
    }
}

#[cfg(feature = "tungstenite")]
impl From<TungsteniteError> for Error {
    fn from(e: TungsteniteError) -> Error {
        Error::Ws(Box::new(e))
    }
}

#[cfg(feature = "tws")]
impl From<TwsError> for Error {
    fn from(e: TwsError) -> Self {
        Error::Ws(e)
    }
}

impl From<BinaryError> for Error {
    fn from(value: BinaryError) -> Self {
        Error::Binary(value)
    }
}

#[inline]
pub(crate) fn convert_ws_message(message: Option<Message>) -> Result<Option<Event>> {
    #[cfg(feature = "tungstenite")]
    match message {
        Some(Message::Text(ref payload)) => {
            return Ok(serde_json::from_str(payload)
                .map_err(|e| {
                    debug!("Unexpected JSON: {e}. Payload: {payload}");
                    e
                })
                .ok())
        },
        Some(Message::Binary(bytes)) => {
            return Ok(deserialize_binary_event(&bytes)
                .map_err(|e| {
                    debug!("Unexpected binary: {e}");
                    e
                })
                .ok());
        },
        Some(Message::Close(frame)) => {
            return Err(Error::WsClosed(frame));
        },
        None => return Err(Error::WsClosed(None)),
        // Ping/Pong message behaviour is internally handled by tungstenite.
        _ => return Ok(None),
    };

    #[cfg(feature = "tws")]
    match message {
        Some(ref message) if message.is_text() => {
            return if let Some(text) = message.as_text() {
                Ok(serde_json::from_str(text)
                    .map_err(|e| {
                        debug!("Unexpected JSON: {e}. Payload: {text}");
                        e
                    })
                    .ok())
            } else {
                Ok(None)
            };
        },
        Some(message) if message.is_binary() => {
            return Ok(deserialize_binary_event(&message.into_payload())
                .map_err(|e| {
                    debug!("Unexpected binary: {e}");
                    e
                })
                .ok());
        },
        Some(message) if message.is_close() => {
            return Err(Error::WsClosed(message.as_close().map(|(c, _)| c)));
        },
        None => return Err(Error::WsClosed(None)),
        // ping/pong; will also be internally handled by tokio-websockets.
        _ => return Ok(None),
    };
}

#[cfg(all(test, feature = "tungstenite"))]
mod tests {
    use super::*;

    #[test]
    fn eof_and_empty_close_return_ws_closed() {
        assert!(matches!(
            convert_ws_message(None),
            Err(Error::WsClosed(None))
        ));
        assert!(matches!(
            convert_ws_message(Some(Message::Close(None))),
            Err(Error::WsClosed(None))
        ));
    }
}
