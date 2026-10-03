mod broadcast;
mod control;
mod gateway;
mod iss;
mod protocol;
mod session;

use anyhow::{Context, Result, bail};
use axum::{
    Router,
    extract::{
        Path, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
    serve::ListenerExt,
};
use control::{Command, reply};
use reqwest::Client;
use serde_json::json;
use session::{close, send};
use std::time::Duration;
use tokio::net::TcpListener;
use tracing::{error, info};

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
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "soop=info".into()),
        )
        .init();
    let package_v4 = TcpListener::bind("127.0.0.1:21201")
        .await
        .context("Port 21201 is occupied; close the official SOOP Client first")?;
    let package_v6 = TcpListener::bind("[::1]:21201").await?;
    let agent_v4 = TcpListener::bind("127.0.0.1:0").await?;
    let agent_port = agent_v4.local_addr()?.port();
    let agent_v6 = TcpListener::bind((std::net::Ipv6Addr::LOCALHOST, agent_port)).await?;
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
    info!(
        agent_port,
        "SOOP video receiver ready; package localhost:21201; no JS patch or P2P"
    );
    tokio::try_join!(
        serve(package_v4, package.clone()),
        serve(package_v6, package),
        serve(agent_v4, agent.clone()),
        serve(agent_v6, agent),
    )?;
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
    headers.get(header::ORIGIN).and_then(|h| h.to_str().ok()) == Some("https://play.sooplive.com")
}

async fn package(
    State(app): State<App>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response {
    if !allowed_origin(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    upgrade
        .protocols(["package"])
        .max_message_size(64 * 1024)
        .write_buffer_size(0)
        .on_upgrade(move |mut socket| async move {
            if let Err(error) = package_session(&mut socket, app.agent_port).await {
                error!(%error, "Package connection ended");
            }
            close(&mut socket).await;
        })
}

async fn package_session(socket: &mut WebSocket, agent_port: u16) -> Result<()> {
    while let Some(message) = socket.recv().await {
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
            Message::Close(_) => break,
            // Ping 응답은 tungstenite 자동 처리
            Message::Ping(_) | Message::Pong(_) => {}
            Message::Binary(_) => bail!("Unsupported package message"),
        }
    }
    Ok(())
}

async fn agent(
    State(app): State<App>,
    Path(bjid): Path<String>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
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
    upgrade
        .protocols(["agent"])
        .max_message_size(protocol::MAX_BODY)
        .write_buffer_size(0)
        .on_upgrade(move |mut socket| async move {
            if let Err(error) = session::run(&app.client, &mut socket, &bjid).await {
                error!(%error, "Agent connection ended");
                let _ = send(
                    &mut socket,
                    reply(4, -39999, json!({"MSG":error.to_string()})),
                )
                .await;
            }
            close(&mut socket).await;
        })
}
