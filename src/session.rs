use crate::{
    WRITE_TIMEOUT,
    broadcast::Broadcast,
    control::{self, Command, bridge_binary, bridge_text, reply},
    gateway::{self, Gateway},
    iss::{self, Iss},
    protocol::{self, Quality},
};
use anyhow::{Context, Result, bail, ensure};
use axum::extract::ws::{Message, WebSocket};
use reqwest::Client;
use serde_json::{Value, json};
use std::future::pending;
use tokio::time::timeout;
use tracing::info;

pub async fn send(socket: &mut WebSocket, message: Value) -> Result<()> {
    timeout(
        WRITE_TIMEOUT,
        socket.send(Message::Text(message.to_string().into())),
    )
    .await
    .context("Browser write timed out")??;
    Ok(())
}

pub async fn close(socket: &mut WebSocket) {
    let _ = timeout(WRITE_TIMEOUT, socket.send(Message::Close(None))).await;
}

async fn send_buffering(socket: &mut WebSocket, stream: &Iss) -> Result<()> {
    let status = if stream.pushing { 0 } else { 1 };
    send(
        socket,
        reply(50, 0, json!({"status":status,"quality":stream.quality.id})),
    )
    .await
}

fn number(value: &Value) -> Result<u32> {
    u32::try_from(value.as_u64().context("Expected an unsigned integer")?).map_err(Into::into)
}

fn buffer_ms(value: &Value) -> Result<u32> {
    let seconds = value
        .as_f64()
        .context("SSBUF must be a duration in seconds")?;
    ensure!(
        seconds.is_finite() && seconds * 1000.0 >= 1.0 && seconds * 1000.0 <= f64::from(i32::MAX),
        "Invalid playback buffer duration"
    );
    Ok((seconds * 1000.0).round() as u32)
}

async fn next_gateway(gateway: &mut Option<Gateway>) -> Result<gateway::Event> {
    match gateway {
        Some(gateway) => gateway.next().await,
        None => pending().await,
    }
}

async fn next_iss(stream: &mut Option<Iss>) -> Result<iss::Event> {
    match stream {
        Some(stream) => stream.next().await,
        None => pending().await,
    }
}

struct Session<'a> {
    client: &'a Client,
    bjid: &'a str,
    broadcast: Option<Broadcast>,
    gateway: Option<Gateway>,
    iss: Option<Iss>,
    channel_info: Option<Value>,
    joined: bool,
    start_pending: bool,
    quality: Quality,
    buffer_ms: u32,
}

pub async fn run(client: &Client, socket: &mut WebSocket, bjid: &str) -> Result<()> {
    let mut session = Session {
        client,
        bjid,
        broadcast: None,
        gateway: None,
        iss: None,
        channel_info: None,
        joined: false,
        start_pending: false,
        quality: Quality::ORIGINAL,
        buffer_ms: 2000,
    };
    loop {
        tokio::select! {
            message = socket.recv() => match message.transpose()? {
                Some(Message::Text(text)) => session.command(socket, serde_json::from_str(&text)?).await?,
                None | Some(Message::Close(_)) => return Ok(()),
                // Ping 응답은 tungstenite 자동 처리
                Some(Message::Ping(_) | Message::Pong(_)) => {}
                Some(Message::Binary(_)) => bail!("Unsupported agent message"),
            },
            event = next_gateway(&mut session.gateway) => session.gateway_event(socket, event?).await?,
            event = next_iss(&mut session.iss) => session.iss_event(socket, event?).await?,
        }
        session.finish_start(socket).await?;
    }
}

impl Session<'_> {
    fn broadcast(&self) -> Result<&Broadcast> {
        self.broadcast
            .as_ref()
            .context("Gateway is not initialized")
    }

    fn gateway(&mut self) -> Result<&mut Gateway> {
        self.gateway.as_mut().context("Gateway is not connected")
    }

    async fn command(&mut self, socket: &mut WebSocket, command: Command) -> Result<()> {
        let data = command.data;
        match number(&command.svc)? {
            40 => self.init_gateway(&data).await,
            4 => self.join_broadcast(&data).await,
            5 => {
                ensure!(self.joined, "Center has not accepted the broadcast join");
                let bno = self.broadcast()?.bno;
                self.iss =
                    Some(Iss::connect(self.client, bno, self.quality, self.buffer_ms).await?);
                self.start_pending = true;
                Ok(())
            }
            18 => {
                let bno = self.broadcast()?.bno;
                ensure!(
                    self.joined && number(&data["BNO"])? == bno,
                    "Broadcast mismatch"
                );
                self.quality = Quality::from_id(number(&data["QUALITY"])?)?;
                drop(self.iss.take());
                self.iss =
                    Some(Iss::connect(self.client, bno, self.quality, self.buffer_ms).await?);
                Ok(())
            }
            49 => {
                ensure!(
                    number(&data["BNO"])? == self.broadcast()?.bno,
                    "Broadcast mismatch"
                );
                let requested = number(&data["QUALITY"])?;
                let connected = self
                    .iss
                    .as_ref()
                    .is_some_and(|stream| stream.codec.is_some() && stream.quality.id == requested);
                send(socket, reply(49, i64::from(connected), Value::Null)).await
            }
            51 => match self.iss.as_mut() {
                Some(stream)
                    if data["BUFFERING_CAUSE"] == "bufferLack"
                        && stream.started
                        && !stream.pushing =>
                {
                    stream.pushing = true;
                    send_buffering(socket, stream).await
                }
                _ => Ok(()),
            },
            52 => {
                let left = data["BUFFER_LEFT"]
                    .as_f64()
                    .context("Playback buffer feedback missing")?;
                match self.iss.as_mut() {
                    Some(stream)
                        if stream.pushing && left >= f64::from(stream.buffer_ms) / 1000.0 =>
                    {
                        stream.pushing = false;
                        send_buffering(socket, stream).await
                    }
                    _ => Ok(()),
                }
            }
            500 => {
                let utc = self
                    .broadcast
                    .as_ref()
                    .context("Server clock unavailable")?
                    .clock
                    .seconds()?;
                send(
                    socket,
                    reply(500, 0, json!({"cutc":data["cutc"],"sutc":utc})),
                )
                .await
            }
            1 => self.gateway()?.keep_alive().await,
            35 => self.gateway()?.send(bridge_text("MODECHANGE", data)).await,
            36 => {
                self.gateway()?
                    .send(bridge_text("QUERYPOSTADV", data))
                    .await
            }
            39 => {
                self.gateway()?
                    .send(bridge_text("CERTTICKETEX", data))
                    .await
            }
            svc @ (102 | 104) => {
                let gateway = self.gateway()?;
                gateway.send(bridge_binary(svc, &data)?).await?;
                gateway.keep_alive().await
            }
            svc => {
                send(
                    socket,
                    reply(svc, -39999, json!({"MSG":"Unsupported receiver operation"})),
                )
                .await
            }
        }
    }

    async fn init_gateway(&mut self, data: &Value) -> Result<()> {
        ensure!(
            data["BJID"].as_str() == Some(self.bjid),
            "Broadcast ID mismatch"
        );
        let bno = number(&data["broadno"])?;
        let broadcast = Broadcast::fetch(self.client, self.bjid, bno).await?;
        let init = json!({
            "gate_ip":broadcast.channel["GWIP"], "gate_port":broadcast.port("GWPT")?,
            "broadno":bno, "category":data["category"], "fanticket":data["fanticket"],
            "cookie":data["cookie"], "cli_type":data["cli_type"], "cc_cli_type":20,
            "QUALITY":"ori", "guid":data["guid"], "BJID":self.bjid,
            "addinfo":data["addinfo"], "JOINLOG":data["JOINLOG"], "update_info":data["update_info"],
        });
        let gateway = Gateway::connect(self.bjid, &broadcast, init).await?;
        self.iss = None;
        self.joined = false;
        self.start_pending = false;
        self.channel_info = None;
        self.broadcast = Some(broadcast);
        self.gateway = Some(gateway);
        Ok(())
    }

    async fn join_broadcast(&mut self, data: &Value) -> Result<()> {
        let broadcast = self.broadcast()?;
        ensure!(
            number(&data["BNO"])? == broadcast.bno && data["BJID"].as_str() == Some(self.bjid),
            "Broadcast mismatch"
        );
        ensure!(data["SPROTOCOL"] == 2, "Only WebSocket video is supported");
        let quality = Quality::from_id(number(&data["QUALITY"])?)?;
        let buffer_ms = buffer_ms(&data["SSBUF"])?;
        let init = json!({
            "center_ip":broadcast.channel["CTIP"], "center_port":broadcast.port("CTPT")?,
            "passwd":data["PASSWORD"], "JOINLOG":data["JOINLOG"], "cli_type":42, "cc_cli_type":20,
            "QUALITY":quality.center, "guid":data["GUID"], "gw_ticket":data["TICKET"], "append_data":data["APPDATA"],
        });
        self.quality = quality;
        self.buffer_ms = buffer_ms;
        self.iss = None;
        self.joined = false;
        self.channel_info = None;
        self.gateway()?.send(bridge_text("INIT_BROAD", init)).await
    }

    async fn gateway_event(&mut self, socket: &mut WebSocket, event: gateway::Event) -> Result<()> {
        let text = match event {
            gateway::Event::Text(text) => text,
            gateway::Event::KeepAlive => return self.gateway()?.keep_alive().await,
        };
        let Some(mut response) = control::native_reply(serde_json::from_str(&text)?) else {
            return Ok(());
        };
        let success = response["RESULT"]
            .as_i64()
            .is_some_and(|result| result >= 0);
        match response["SVC"].as_u64() {
            Some(4) => {
                self.joined = success;
                send(socket, response).await
            }
            Some(5) if success => {
                self.channel_info = response.get_mut("DATA").map(Value::take);
                Ok(())
            }
            _ => send(socket, response).await,
        }
    }

    async fn iss_event(&mut self, socket: &mut WebSocket, event: iss::Event) -> Result<()> {
        let stream = self.iss.as_mut().context("ISS is not connected")?;
        let packet = match event {
            iss::Event::Packet(packet) => packet,
            iss::Event::KeepAlive => return stream.keep_alive().await,
        };
        match packet.service {
            40006 => {
                stream.codec = Some(protocol::codec(&packet.body)?);
                if !self.start_pending {
                    stream.start().await?;
                    send(socket, reply(18, 0, json!({"QUALITY":stream.quality.id}))).await?;
                }
                info!(
                    quality = stream.quality.id,
                    "ISS joined; forwarding video without peer traffic"
                );
            }
            40007 => {
                let codec = stream.codec.context("ISS media arrived before join")?;
                if self.start_pending {
                    return Ok(());
                }
                if !stream.started {
                    ensure!(packet.body.len() >= 40, "Truncated ISS media header");
                    if packet.body[4] != b'I' {
                        return Ok(());
                    }
                    stream.started = true;
                    stream.pushing = true;
                    send_buffering(socket, stream).await?;
                }
                let converted = protocol::live_cache(&packet.body, codec)?;
                timeout(WRITE_TIMEOUT, socket.send(Message::Binary(converted)))
                    .await
                    .context("Video consumer is too slow")??;
            }
            40009 | 40010 | 40012 => {}
            service => bail!("Unexpected ISS service {service}"),
        }
        Ok(())
    }

    async fn finish_start(&mut self, socket: &mut WebSocket) -> Result<()> {
        if !self.start_pending {
            return Ok(());
        }
        let Some(stream) = self.iss.as_mut().filter(|stream| stream.codec.is_some()) else {
            return Ok(());
        };
        let Some(info) = self.channel_info.take() else {
            return Ok(());
        };
        send(socket, reply(5, 0, info)).await?;
        send(
            socket,
            reply(23, 0, json!({"SESS":-1,"liveViewerType":"soop-receiver","liveViewerVer":env!("CARGO_PKG_VERSION")})),
        )
        .await?;
        send(socket, reply(18, 0, json!({"QUALITY":stream.quality.id}))).await?;
        stream.start().await?;
        self.start_pending = false;
        Ok(())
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
            json!(2_147_484),
            Value::Null,
        ] {
            assert!(buffer_ms(&invalid).is_err());
        }
    }
}
