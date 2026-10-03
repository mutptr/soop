use crate::{WRITE_TIMEOUT, broadcast::Broadcast, control::bridge_text};
use anyhow::{Context, Result, bail};
use axum::http::header;
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::time::Duration;
use tokio::{
    net::TcpStream,
    time::{Instant, Interval, MissedTickBehavior, interval_at, timeout},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{Message, Utf8Bytes, client::IntoClientRequest, protocol::WebSocketConfig},
};

const KEEP_ALIVE: Duration = Duration::from_secs(20);

pub enum Event {
    Text(Utf8Bytes),
    KeepAlive,
}

pub struct Gateway {
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
    keep_alive_timer: Interval,
}

impl Gateway {
    pub async fn connect(
        bjid: &str,
        broadcast: &Broadcast,
        init: serde_json::Value,
    ) -> Result<Self> {
        let port = broadcast
            .port("MDPT")?
            .checked_add(1)
            .context("Invalid bridge port")?;
        let mut request =
            format!("wss://bridge.sooplive.com:{port}/Websocket/{bjid}").into_client_request()?;
        let headers = request.headers_mut();
        headers.insert(header::SEC_WEBSOCKET_PROTOCOL, "bridge".parse()?);
        headers.insert(header::ORIGIN, "https://play.sooplive.com".parse()?);
        let config = WebSocketConfig::default().write_buffer_size(0);
        let (socket, _) = timeout(
            Duration::from_secs(10),
            connect_async_with_config(request, Some(config), true),
        )
        .await??;
        let mut keep_alive_timer = interval_at(Instant::now() + KEEP_ALIVE, KEEP_ALIVE);
        keep_alive_timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut gateway = Self {
            socket,
            keep_alive_timer,
        };
        gateway.send(bridge_text("INIT_GW", init)).await?;
        Ok(gateway)
    }

    /// 취소 안전: 수신·타이머만 대기하고 쓰기는 호출자 담당
    pub async fn next(&mut self) -> Result<Event> {
        loop {
            let message = tokio::select! {
                message = self.socket.next() => message,
                _ = self.keep_alive_timer.tick() => return Ok(Event::KeepAlive),
            };
            match message.context("SOOP control bridge closed")?? {
                Message::Text(text) => return Ok(Event::Text(text)),
                // Ping 응답은 tungstenite 자동 처리
                Message::Ping(_) | Message::Pong(_) => {}
                Message::Close(frame) => {
                    bail!(
                        "SOOP control bridge closed: {:?}",
                        frame.map(|frame| frame.code)
                    )
                }
                Message::Binary(data) => {
                    bail!("Unexpected binary control frame: {} bytes", data.len())
                }
                Message::Frame(_) => bail!("Unexpected SOOP control frame"),
            }
        }
    }

    pub async fn send(&mut self, message: Message) -> Result<()> {
        timeout(WRITE_TIMEOUT, self.socket.send(message))
            .await
            .context("SOOP control bridge write timed out")??;
        Ok(())
    }

    pub async fn keep_alive(&mut self) -> Result<()> {
        self.send(bridge_text("KEEPALIVE", json!({}))).await?;
        self.keep_alive_timer.reset();
        Ok(())
    }
}
