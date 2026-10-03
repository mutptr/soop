mod control;
mod protocol;

use anyhow::{Context, Result, bail, ensure};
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
use bytes::Bytes;
use bytes::BytesMut;
use control::{Command, bridge_packet, reply};
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    future::pending,
    net::{IpAddr, SocketAddr},
    time::{Duration, Instant, SystemTime},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{timeout, timeout_at},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{self, client::IntoClientRequest},
};
use tracing::{error, info};

type Bridge = WebSocketStream<MaybeTlsStream<TcpStream>>;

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
            let result: Result<()> = async {
                while let Some(message) = socket.recv().await {
                    match message? {
                        Message::Text(text) => {
                            let command: Command = serde_json::from_str(&text)?;
                            let response = match command.svc.as_str() {
                                Some("CAPTION") if command.data["nCaption"] == 5 => {
                                    reply("HTMLPORT", 0, json!({"HTMLPLAYER_PORT":app.agent_port}))
                                }
                                _ => reply("USERERROR", -1, json!({"ERRORCODE":-1})),
                            };
                            send(&mut socket, response).await?;
                        }
                        Message::Ping(data) => socket.send(Message::Pong(data)).await?,
                        Message::Close(_) => break,
                        _ => bail!("Unsupported package message"),
                    }
                }
                Ok(())
            }
            .await;
            if let Err(error) = result {
                error!(%error, "Package connection ended");
            }
            let _ = socket.send(Message::Close(None)).await;
        })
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
            if let Err(error) = receive(&app.client, &mut socket, &bjid).await {
                error!(%error, "Agent connection ended");
                let _ = send(
                    &mut socket,
                    reply(4, -39999, json!({"MSG":error.to_string()})),
                )
                .await;
            }
            let _ = socket.send(Message::Close(None)).await;
        })
}

async fn send(socket: &mut WebSocket, message: Value) -> Result<()> {
    timeout(
        Duration::from_secs(5),
        socket.send(Message::Text(message.to_string().into())),
    )
    .await??;
    Ok(())
}

struct Clock {
    time: SystemTime,
    received: Instant,
}

impl Clock {
    fn seconds(&self) -> Result<f64> {
        Ok((self.time + self.received.elapsed())
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_secs_f64())
    }
}

struct Broadcast {
    bno: u32,
    channel: Value,
    clock: Clock,
}

async fn broadcast(client: &Client, bjid: &str, bno: u32) -> Result<Broadcast> {
    let started = Instant::now();
    let response = client
        .post("https://live.sooplive.com/afreeca/player_live_api.php")
        .query(&[("bjid", bjid)])
        .form(&[
            ("bid", bjid),
            ("bno", &bno.to_string()),
            ("type", "live"),
            ("player_type", "html5"),
            ("stream_type", "common"),
            ("quality", "master"),
            ("mode", "landing"),
        ])
        .send()
        .await?
        .error_for_status()?;
    let time = httpdate::parse_http_date(
        response
            .headers()
            .get(header::DATE)
            .context("SOOP server date missing")?
            .to_str()?,
    )? + started.elapsed() / 2;
    let clock = Clock {
        time,
        received: Instant::now(),
    };
    let mut response: Value = response.json().await?;
    let channel = response["CHANNEL"].take();
    ensure!(
        channel["RESULT"] == 1
            && channel["BNO"].as_str() == Some(&bno.to_string())
            && channel["BJID"].as_str() == Some(bjid),
        "Broadcast unavailable to an anonymous viewer"
    );
    ensure!(
        channel["BPWD"] == "N"
            && channel["GRADE"] == "0"
            && channel["TIER_TYPE"] == 0
            && channel["P_MIN_TIER"] == "0",
        "Only public, unrestricted broadcasts are supported"
    );
    Ok(Broadcast {
        bno,
        channel,
        clock,
    })
}

#[derive(Deserialize)]
struct Assignment {
    result: String,
    streamer_ip: IpAddr,
    streamer_port: String,
}

struct Iss {
    tcp: TcpStream,
    buffer: BytesMut,
    key: String,
    quality: u32,
    codec: Option<u16>,
    started: bool,
    buffer_ms: u32,
    pushing: bool,
    keep_alive: Bytes,
    read_deadline: tokio::time::Instant,
}

impl Iss {
    async fn connect(client: &Client, bno: u32, quality: u32, buffer_ms: u32) -> Result<Self> {
        let (label, _) = control::quality(quality)?;
        let key = format!("{bno}-common-{label}-live");
        let assignment: Assignment = client
            .get("https://livestream-manager.sooplive.com/broad_stream_assign.html")
            .query(&[("broad_no", key.as_str()), ("return_type", "afreeca")])
            .header(header::USER_AGENT, "LiveViewer")
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        ensure!(assignment.result == "1", "ISS assignment failed");
        let address = SocketAddr::new(assignment.streamer_ip, assignment.streamer_port.parse()?);
        let mut tcp = timeout(Duration::from_secs(10), TcpStream::connect(address)).await??;
        tcp.set_nodelay(true)?;
        tcp.write_all(&protocol::join(&key, quality, buffer_ms))
            .await?;
        info!(bno, quality, buffer_ms, %address, "Connecting directly to ISS");
        let keep_alive = protocol::keep_alive(&key);
        Ok(Self {
            tcp,
            buffer: BytesMut::with_capacity(64 * 1024),
            key,
            quality,
            codec: None,
            started: false,
            buffer_ms,
            pushing: false,
            keep_alive,
            read_deadline: tokio::time::Instant::now() + Duration::from_secs(20),
        })
    }
}

fn number(value: &Value) -> Result<u32> {
    u32::try_from(value.as_u64().context("Expected an unsigned integer")?).map_err(Into::into)
}

fn buffer_ms(value: &Value) -> Result<u32> {
    let seconds = value
        .as_f64()
        .context("SSBUF must be a duration in seconds")?;
    ensure!(
        seconds.is_finite() && seconds * 1000.0 >= 1.0 && seconds * 1000.0 <= i32::MAX as f64,
        "Invalid playback buffer duration"
    );
    Ok((seconds * 1000.0).round() as u32)
}

async fn receive(client: &Client, socket: &mut WebSocket, bjid: &str) -> Result<()> {
    let mut meta: Option<Broadcast> = None;
    let mut bridge: Option<Bridge> = None;
    let mut iss: Option<Iss> = None;
    let mut channel_info = None;
    let mut joined = false;
    let mut start_pending = false;
    let mut quality = 2;
    let mut playback_buffer_ms = 2000;
    let mut heartbeat = tokio::time::interval(Duration::from_secs(60));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut control_heartbeat = tokio::time::interval(Duration::from_secs(20));
    control_heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            message = socket.recv() => {
                let Some(message) = message else { return Ok(()); };
                let text = match message? {
                    Message::Text(text) => text,
                    Message::Close(_) => return Ok(()),
                    Message::Ping(data) => { socket.send(Message::Pong(data)).await?; continue; }
                    _ => bail!("Unsupported agent message"),
                };
                let command: Command = serde_json::from_str(&text)?;
                let data = command.data;
                match number(&command.svc)? {
                    40 => {
                        ensure!(data["BJID"].as_str() == Some(bjid), "Broadcast ID mismatch");
                        let bno = number(&data["broadno"])?;
                        let broadcast = broadcast(client, bjid, bno).await?;
                        let port = broadcast.channel["MDPT"].as_str().context("Bridge port missing")?.parse::<u16>()?.checked_add(1).context("Invalid bridge port")?;
                        let mut request = format!("wss://bridge.sooplive.com:{port}/Websocket/{bjid}").into_client_request()?;
                        request.headers_mut().insert(header::SEC_WEBSOCKET_PROTOCOL, "bridge".parse()?);
                        request.headers_mut().insert(header::ORIGIN, "https://play.sooplive.com".parse()?);
                        let (mut remote, _) = timeout(Duration::from_secs(10), connect_async_with_config(request, Some(tungstenite::protocol::WebSocketConfig::default().write_buffer_size(0)), true)).await??;
                        let init = json!({
                            "gate_ip":broadcast.channel["GWIP"], "gate_port":broadcast.channel["GWPT"].as_str().context("Gateway port missing")?.parse::<u16>()?,
                            "broadno":bno, "category":data["category"], "fanticket":data["fanticket"],
                            "cookie":data["cookie"], "cli_type":data["cli_type"], "cc_cli_type":20,
                            "QUALITY":"ori", "guid":data["guid"], "BJID":bjid,
                            "addinfo":data["addinfo"], "JOINLOG":data["JOINLOG"], "update_info":data["update_info"],
                        });
                        remote.send(bridge_packet("INIT_GW", init)?).await?;
                        control_heartbeat.reset();
                        iss = None;
                        joined = false;
                        start_pending = false;
                        channel_info = None;
                        meta = Some(broadcast);
                        bridge = Some(remote);
                    }
                    4 => {
                        let broadcast = meta.as_ref().context("Gateway is not initialized")?;
                        ensure!(number(&data["BNO"])? == broadcast.bno && data["BJID"].as_str() == Some(bjid), "Broadcast mismatch");
                        ensure!(data["SPROTOCOL"] == 2, "Only WebSocket video is supported");
                        quality = number(&data["QUALITY"])?;
                        let (_, center_quality) = control::quality(quality)?;
                        playback_buffer_ms = buffer_ms(&data["SSBUF"])?;
                        let init = json!({
                            "center_ip":broadcast.channel["CTIP"], "center_port":broadcast.channel["CTPT"].as_str().context("Center port missing")?.parse::<u16>()?,
                            "passwd":data["PASSWORD"], "JOINLOG":data["JOINLOG"], "cli_type":42, "cc_cli_type":20,
                            "QUALITY":center_quality, "guid":data["GUID"], "gw_ticket":data["TICKET"], "append_data":data["APPDATA"],
                        });
                        iss = None;
                        joined = false;
                        channel_info = None;
                        bridge.as_mut().context("Gateway is not connected")?.send(bridge_packet("INIT_BROAD", init)?).await?;
                    }
                    5 => {
                        ensure!(joined, "Center has not accepted the broadcast join");
                        iss = Some(Iss::connect(client, meta.as_ref().context("Broadcast missing")?.bno, quality, playback_buffer_ms).await?);
                        heartbeat.reset();
                        start_pending = true;
                    }
                    18 => {
                        let bno = meta.as_ref().context("Broadcast missing")?.bno;
                        ensure!(joined && number(&data["BNO"])? == bno, "Broadcast mismatch");
                        quality = number(&data["QUALITY"])?;
                        drop(iss.take());
                        iss = Some(Iss::connect(client, bno, quality, playback_buffer_ms).await?);
                        heartbeat.reset();
                    }
                    49 => {
                        let bno = meta.as_ref().context("Broadcast missing")?.bno;
                        ensure!(number(&data["BNO"])? == bno, "Broadcast mismatch");
                        let requested_quality = number(&data["QUALITY"])?;
                        let connected = iss.as_ref().is_some_and(|stream| stream.codec.is_some() && stream.quality == requested_quality);
                        send(socket, reply(49, if connected { 1 } else { 0 }, Value::Null)).await?;
                    }
                    51 => {
                        if data["BUFFERING_CAUSE"] == "bufferLack" {
                            if let Some(stream) = iss.as_mut().filter(|stream| stream.started && !stream.pushing) {
                                stream.pushing = true;
                                send(socket, reply(50, 0, json!({"status":0,"quality":stream.quality}))).await?;
                            }
                        }
                    }
                    52 => {
                        let left = data["BUFFER_LEFT"].as_f64().context("Playback buffer feedback missing")?;
                        if let Some(stream) = iss.as_mut().filter(|stream| stream.pushing && left >= stream.buffer_ms as f64 / 1000.0) {
                            stream.pushing = false;
                            send(socket, reply(50, 0, json!({"status":1,"quality":stream.quality}))).await?;
                        }
                    }
                    500 => {
                        let clock = &meta.as_ref().context("Server clock unavailable")?.clock;
                        send(socket, reply(500, 0, json!({"cutc":data["cutc"],"sutc":clock.seconds()?}))).await?;
                    }
                    1 => {
                        bridge.as_mut().context("Gateway is not connected")?.send(bridge_packet("KEEPALIVE", json!({}))?).await?;
                        control_heartbeat.reset();
                    }
                    35 | 36 | 39 => {
                        let service = match command.svc.as_u64().unwrap() { 35 => "MODECHANGE", 36 => "QUERYPOSTADV", _ => "CERTTICKETEX" };
                        bridge.as_mut().context("Gateway is not connected")?.send(bridge_packet(service, data)?).await?;
                    }
                    104 | 102 => {
                        let remote = bridge.as_mut().context("Gateway is not connected")?;
                        remote.send(bridge_packet(command.svc, data)?).await?;
                        remote.send(bridge_packet("KEEPALIVE", json!({}))?).await?;
                        control_heartbeat.reset();
                    }
                    service => send(socket, reply(service, -39999, json!({"MSG":"Unsupported receiver operation"}))).await?,
                }
            }
            message = async { match &mut bridge { Some(remote) => remote.next().await, None => pending().await } } => {
                let message = message.context("SOOP control bridge closed")??;
                let text = match message {
                    tungstenite::Message::Text(text) => text,
                    tungstenite::Message::Ping(data) => { bridge.as_mut().unwrap().send(tungstenite::Message::Pong(data)).await?; continue; }
                    tungstenite::Message::Pong(_) => continue,
                    tungstenite::Message::Close(frame) => bail!("SOOP control bridge closed: {:?}", frame.map(|frame| frame.code)),
                    tungstenite::Message::Binary(data) => bail!("Unexpected binary control frame: {} bytes", data.len()),
                    _ => bail!("Unexpected SOOP control frame"),
                };
                if let Some(mut response) = control::native_reply(serde_json::from_str(&text)?) {
                    let success = response["RESULT"].as_i64().is_some_and(|result| result >= 0);
                    match response["SVC"].as_u64() {
                        Some(4) => { joined = success; send(socket, response).await?; }
                        Some(5) if success => channel_info = Some(response["DATA"].take()),
                        _ => send(socket, response).await?,
                    }
                }
            }
            data = async { match &mut iss { Some(stream) => timeout_at(stream.read_deadline, stream.tcp.read_buf(&mut stream.buffer)).await, None => pending().await } } => {
                ensure!(data.context("ISS read timed out")?? != 0, "ISS connection closed");
                let stream = iss.as_mut().unwrap();
                stream.read_deadline = tokio::time::Instant::now() + Duration::from_secs(20);
                while let Some(packet) = protocol::decode(&mut stream.buffer)? {
                    match packet.service {
                        40006 => {
                            stream.codec = Some(protocol::codec(&packet.body)?);
                            if !start_pending {
                                stream.tcp.write_all(&protocol::start(&stream.key)).await?;
                                send(socket, reply(18, 0, json!({"QUALITY":stream.quality}))).await?;
                            }
                            info!(quality=stream.quality, "ISS joined; forwarding video without peer traffic");
                        }
                        40007 => {
                            let codec = stream.codec.context("ISS media arrived before join")?;
                            if start_pending { continue; }
                            if !stream.started {
                                ensure!(packet.body.len() >= 40, "Truncated ISS media header");
                                if packet.body[4] != b'I' { continue; }
                                stream.started = true;
                                stream.pushing = true;
                                send(socket, reply(50, 0, json!({"status":0,"quality":stream.quality}))).await?;
                            }
                            let converted = protocol::live_cache(&packet.body, codec)?;
                            timeout(Duration::from_secs(5), socket.send(Message::Binary(converted))).await.context("Video consumer is too slow")??;
                        }
                        40009 | 40010 | 40012 => {}
                        service => bail!("Unexpected ISS service {service}"),
                    }
                }
            }
            _ = heartbeat.tick(), if iss.is_some() => {
                let stream = iss.as_mut().unwrap();
                stream.tcp.write_all(&stream.keep_alive).await?;
            }
            _ = control_heartbeat.tick(), if bridge.is_some() => {
                bridge.as_mut().unwrap().send(bridge_packet("KEEPALIVE", json!({}))?).await?;
            }
        }
        if start_pending && iss.as_ref().is_some_and(|stream| stream.codec.is_some()) {
            if let Some(info) = channel_info.take() {
                send(socket, reply(5, 0, info)).await?;
                send(socket, reply(23, 0, json!({"SESS":-1,"liveViewerType":"soop-receiver","liveViewerVer":env!("CARGO_PKG_VERSION")}))).await?;
                let stream = iss.as_mut().unwrap();
                send(socket, reply(18, 0, json!({"QUALITY":stream.quality}))).await?;
                stream.tcp.write_all(&protocol::start(&stream.key)).await?;
                start_pending = false;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn playback_window_uses_seconds_without_losing_fractional_milliseconds() {
        assert_eq!(buffer_ms(&json!(2)).unwrap(), 2000);
        assert_eq!(buffer_ms(&json!(0.125)).unwrap(), 125);
        assert_eq!(buffer_ms(&json!(5)).unwrap(), 5000);
        for invalid in [
            json!(0),
            json!(-1),
            json!(0.0001),
            json!(2147484),
            Value::Null,
        ] {
            assert!(buffer_ms(&invalid).is_err());
        }
    }
}
