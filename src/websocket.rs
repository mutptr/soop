use crate::WRITE_TIMEOUT;
use axum::{
    body::Body,
    extract::FromRequestParts,
    http::{HeaderMap, HeaderName, Method, StatusCode, header, request::Parts},
    response::Response,
};
use futures_util::SinkExt;
use hyper::upgrade::{OnUpgrade, Upgraded};
use hyper_util::rt::TokioIo;
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt},
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Message,
        handshake::derive_accept_key,
        protocol::{
            CloseFrame, Role, WebSocketConfig,
            frame::{Frame, coding::CloseCode},
        },
    },
};
use tracing::error;

pub type Socket = WebSocketStream<TokioIo<Upgraded>>;

/// axum `WebSocket`은 내부 스트림을 숨겨 Close 응답 코드를 정할 수 없어 HTTP/1.1 업그레이드 직접 처리
pub struct Upgrade {
    accept: String,
    protocols: Vec<String>,
    on_upgrade: OnUpgrade,
}

impl<S: Send + Sync> FromRequestParts<S> for Upgrade {
    type Rejection = StatusCode;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, StatusCode> {
        if parts.method != Method::GET {
            return Err(StatusCode::METHOD_NOT_ALLOWED);
        }
        let headers = &parts.headers;
        let has =
            |name, token: &str| tokens(headers, name).any(|item| item.eq_ignore_ascii_case(token));
        if !has(header::CONNECTION, "upgrade")
            || !has(header::UPGRADE, "websocket")
            || headers
                .get(header::SEC_WEBSOCKET_VERSION)
                .map(|version| version.as_bytes())
                != Some(b"13")
        {
            return Err(StatusCode::BAD_REQUEST);
        }
        let key = headers
            .get(header::SEC_WEBSOCKET_KEY)
            .ok_or(StatusCode::BAD_REQUEST)?;
        let accept = derive_accept_key(key.as_bytes());
        let protocols = tokens(headers, header::SEC_WEBSOCKET_PROTOCOL)
            .map(str::to_owned)
            .collect();
        let on_upgrade = parts
            .extensions
            .remove::<OnUpgrade>()
            .ok_or(StatusCode::UPGRADE_REQUIRED)?;
        Ok(Self {
            accept,
            protocols,
            on_upgrade,
        })
    }
}

impl Upgrade {
    /// 클라이언트가 `protocol`을 제시했을 때만 서브프로토콜로 선택
    pub fn on_upgrade<F, Fut>(
        self,
        protocol: &'static str,
        config: WebSocketConfig,
        callback: F,
    ) -> Response
    where
        F: FnOnce(Socket) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let on_upgrade = self.on_upgrade;
        tokio::spawn(async move {
            match on_upgrade.await {
                Ok(upgraded) => {
                    let socket = WebSocketStream::from_raw_socket(
                        TokioIo::new(upgraded),
                        Role::Server,
                        Some(config),
                    )
                    .await;
                    callback(socket).await;
                }
                Err(error) => error!(%error, "WebSocket upgrade failed"),
            }
        });
        let mut response = Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header(header::CONNECTION, "upgrade")
            .header(header::UPGRADE, "websocket")
            .header(header::SEC_WEBSOCKET_ACCEPT, self.accept);
        if self.protocols.iter().any(|requested| requested == protocol) {
            response = response.header(header::SEC_WEBSOCKET_PROTOCOL, protocol);
        }
        response
            .body(Body::empty())
            .expect("WebSocket upgrade headers are valid")
    }
}

fn tokens(headers: &HeaderMap, name: HeaderName) -> impl Iterator<Item = &str> {
    headers
        .get_all(name)
        .into_iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(str::trim)
}

/// 수신기 오류로 먼저 닫음, 플레이어는 비정상 종료로 보고 다시 연결
pub async fn close(socket: &mut Socket) {
    let _ = timeout(WRITE_TIMEOUT, socket.send(Message::Close(None))).await;
}

/// 브라우저가 보낸 Close에 응답 후 연결 종료
///
/// tungstenite는 받은 Close를 그대로 되돌려 코드 없는 Close에 빈 Close로 응답하고 브라우저는 이를 1005로 보고.
/// SOOP 플레이어는 1000·1001 외 종료를 오류로 보고 방송을 다시 연결하므로 공식 에이전트(Boost.Beast)처럼 1000 응답.
/// tungstenite는 Close 수신 뒤 쓰기를 거부해 응답을 내부 스트림에 직접 쓰고 대기 중인 빈 응답은 폐기
pub async fn reply_close<S>(socket: &mut WebSocketStream<S>, received: Option<CloseFrame>)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let reply = received.unwrap_or(CloseFrame {
        code: CloseCode::Normal,
        reason: Default::default(),
    });
    let mut frame = Vec::new();
    Frame::close(Some(reply))
        .format(&mut frame)
        .expect("Writing to a Vec cannot fail");
    let stream = socket.get_mut();
    let _ = timeout(WRITE_TIMEOUT, async {
        stream.write_all(&frame).await?;
        stream.shutdown().await
    })
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;
    use tokio::io::{AsyncReadExt, duplex};

    /// 브라우저가 보낸 Close 프레임(마스크 키 0)에 대해 수신기가 보낸 바이트 전체
    async fn reply_to(payload: &[u8]) -> Vec<u8> {
        let (server, mut browser) = duplex(64);
        let mut socket = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let mut frame = vec![0x88, 0x80 | payload.len() as u8, 0, 0, 0, 0];
        frame.extend_from_slice(payload);
        browser.write_all(&frame).await.unwrap();
        let Some(Ok(Message::Close(received))) = socket.next().await else {
            panic!("Close frame expected");
        };
        reply_close(&mut socket, received).await;
        let mut reply = Vec::new();
        browser.read_to_end(&mut reply).await.unwrap();
        reply
    }

    #[tokio::test]
    async fn codeless_close_is_answered_with_normal_closure() {
        assert_eq!(reply_to(&[]).await, [0x88, 0x02, 0x03, 0xE8]);
    }

    #[tokio::test]
    async fn close_with_code_is_echoed() {
        assert_eq!(reply_to(&[0x03, 0xE9]).await, [0x88, 0x02, 0x03, 0xE9]);
    }
}
