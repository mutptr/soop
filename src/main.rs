mod broadcast;
mod control;
mod gateway;
mod iss;
mod protocol;
mod session;
mod websocket;

use anyhow::{Context, Result, bail};
use axum::{
    Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
    serve::ListenerExt,
};
use control::{Command, reply};
use futures_util::{StreamExt, future::try_join_all};
use reqwest::Client;
use serde_json::json;
use session::send;
use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    time::Duration,
};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::{
    Message,
    protocol::{CloseFrame, WebSocketConfig},
};
use tracing::{error, info};
use websocket::{Socket, Upgrade, close, reply_close};

const WRITE_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone)]
struct App {
    client: Client,
    agent_port: u16,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
                let directives = if cfg!(debug_assertions) {
                    concat!("info,", env!("CARGO_CRATE_NAME"), "=debug")
                } else {
                    "info"
                };
                tracing_subscriber::EnvFilter::new(directives)
            }),
        )
        .with_timer(tracing_subscriber::fmt::time::ChronoLocal::new(
            "%Y-%m-%d %H:%M:%S".to_owned(),
        ))
        .init();
    // 다른 PC에서 포트 매핑해 쓸 때는 고정 Agent 포트 지정, 기본은 임의 포트
    let addresses: [IpAddr; 2] = [Ipv4Addr::UNSPECIFIED.into(), Ipv6Addr::LOCALHOST.into()];
    let mut agent_port = match std::env::var("SOOP_AGENT_PORT") {
        Ok(port) => port.parse().context("Invalid SOOP_AGENT_PORT")?,
        Err(_) => 0,
    };
    let mut package_listeners = Vec::with_capacity(addresses.len());
    let mut agent_listeners = Vec::with_capacity(addresses.len());
    for &address in &addresses {
        package_listeners.push(TcpListener::bind((address, 21201)).await.with_context(|| {
            format!("Port 21201 on {address} is occupied; close the official SOOP Client first")
        })?);
        let agent = TcpListener::bind((address, agent_port))
            .await
            .with_context(|| format!("Agent port {agent_port} on {address} is occupied"))?;
        agent_port = agent.local_addr()?.port();
        agent_listeners.push(agent);
    }
    let app = App {
        client: Client::builder().timeout(Duration::from_secs(10)).build()?,
        agent_port,
    };
    let package = Router::new()
        .route("/Websocket", get(package))
        .with_state(app.clone());
    let agent = Router::new()
        .route("/Websocket/{bjid}", get(agent))
        .with_state(app);
    info!(?addresses, agent_port, "SOOP video receiver ready");
    try_join_all(
        package_listeners
            .into_iter()
            .map(|listener| serve(listener, package.clone()))
            .chain(
                agent_listeners
                    .into_iter()
                    .map(|listener| serve(listener, agent.clone())),
            ),
    )
    .await?;
    Ok(())
}

async fn serve(listener: TcpListener, app: Router) -> std::io::Result<()> {
    axum::serve(
        listener.tap_io(|tcp| {
            if let Err(error) = tcp.set_nodelay(true) {
                error!(%error, "Setting local TCP_NODELAY failed");
            }
        }),
        app,
    )
    .await
}

fn allowed_origin(headers: &HeaderMap) -> bool {
    headers
        .get(header::ORIGIN)
        .and_then(|origin| origin.to_str().ok())
        .is_some_and(soop_origin)
}

/// LivePlayer.js 서비스 도메인 판별과 동일: `(label.)*(ext-)?(sooplive.com|sooplive.co.kr)`
fn soop_origin(origin: &str) -> bool {
    let Some(authority) = origin
        .strip_prefix("https://")
        .or_else(|| origin.strip_prefix("http://"))
    else {
        return false;
    };
    let host = authority
        .split_once(':')
        .map_or(authority, |(host, _)| host)
        .to_ascii_lowercase();
    let Some(prefix) = ["sooplive.com", "sooplive.co.kr"]
        .iter()
        .find_map(|root| host.strip_suffix(root))
    else {
        return false;
    };
    let prefix = prefix.strip_suffix("ext-").unwrap_or(prefix);
    prefix.is_empty()
        || prefix.strip_suffix('.').is_some_and(|labels| {
            labels.split('.').all(|label| {
                !label.is_empty()
                    && label
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
            })
        })
}

async fn package(State(app): State<App>, headers: HeaderMap, upgrade: Upgrade) -> Response {
    if !allowed_origin(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let config = WebSocketConfig::default()
        .max_message_size(Some(64 * 1024))
        .write_buffer_size(0);
    upgrade.on_upgrade("package", config, move |mut socket| async move {
        match package_session(&mut socket, app.agent_port).await {
            Ok(received) => reply_close(&mut socket, received).await,
            Err(error) => {
                error!(%error, "Package connection ended");
                close(&mut socket).await;
            }
        }
    })
}

/// 브라우저가 닫으면 받은 Close 프레임 반환
async fn package_session(socket: &mut Socket, agent_port: u16) -> Result<Option<CloseFrame>> {
    while let Some(message) = socket.next().await {
        match message? {
            Message::Text(text) => {
                let command: Command = serde_json::from_str(&text)?;
                let response = match command.svc.as_str() {
                    Some("CAPTION") if command.data["nCaption"] == 5 => {
                        reply("HTMLPORT", 0, json!({"HTMLPLAYER_PORT":agent_port}))
                    }
                    _ => reply("USERERROR", -1, json!({"ERRORCODE":-1})),
                };
                send(socket, response).await?;
            }
            Message::Close(frame) => return Ok(frame),
            // Ping 응답은 tungstenite 자동 처리
            Message::Ping(_) | Message::Pong(_) => {}
            Message::Binary(_) => bail!("Unsupported package message"),
            Message::Frame(_) => bail!("Unexpected raw package frame"),
        }
    }
    Ok(None)
}

async fn agent(
    State(app): State<App>,
    Path(bjid): Path<String>,
    headers: HeaderMap,
    upgrade: Upgrade,
) -> Response {
    if !allowed_origin(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if bjid.is_empty()
        || bjid.len() > 64
        || !bjid.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let config = WebSocketConfig::default()
        .max_message_size(Some(protocol::MAX_BODY))
        .write_buffer_size(0);
    upgrade.on_upgrade("agent", config, move |mut socket| async move {
        match session::run(&app.client, &mut socket, &bjid).await {
            Ok(received) => reply_close(&mut socket, received).await,
            Err(error) => {
                error!(%error, "Agent connection ended");
                close(&mut socket).await;
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::soop_origin;

    #[test]
    fn only_soop_service_origins_reach_the_local_client() {
        for allowed in [
            "https://play.sooplive.com",
            "https://play.sooplive.co.kr",
            "http://play.sooplive.com",
            "https://st-play.ext-sooplive.com",
            "https://PLAY.SOOPLIVE.COM:443",
        ] {
            assert!(soop_origin(allowed), "{allowed}");
        }
        for denied in [
            "https://evilsooplive.com",
            "https://sooplive.com.evil.com",
            "https://play..sooplive.com",
            "ftp://play.sooplive.com",
            "null",
        ] {
            assert!(!soop_origin(denied), "{denied}");
        }
    }
}
