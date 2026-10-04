use crate::{
    WRITE_TIMEOUT,
    broadcast::Broadcast,
    control::{self, Command, bridge_binary, bridge_text, reply},
    gateway::{self, Gateway},
    iss::{self, Iss},
    protocol::{self, Quality},
    websocket::Socket,
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde_json::{Value, json};
use std::{fmt, future::pending};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::{Message, protocol::CloseFrame};
use tracing::{debug, info, warn};

/// 공식 에이전트처럼 로그만 남기고 세션 유지
#[derive(Debug)]
struct Invalid(String);

impl fmt::Display for Invalid {
    fn fmt(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for Invalid {}

fn invalid(message: impl Into<String>) -> anyhow::Error {
    Invalid(message.into()).into()
}

fn check(condition: bool, message: &str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(invalid(message))
    }
}

pub async fn send(socket: &mut Socket, message: Value) -> Result<()> {
    timeout(
        WRITE_TIMEOUT,
        socket.send(Message::Text(message.to_string().into())),
    )
    .await
    .context("Browser write timed out")??;
    Ok(())
}

async fn send_buffering(socket: &mut Socket, stream: &Iss) -> Result<()> {
    let status = if stream.pushing { 0 } else { 1 };
    send(
        socket,
        reply(50, 0, json!({"status":status,"quality":stream.quality.id})),
    )
    .await
}

fn number(value: &Value) -> Result<u32> {
    value
        .as_u64()
        .and_then(|number| u32::try_from(number).ok())
        .ok_or_else(|| invalid("Expected an unsigned integer"))
}

fn quality(value: &Value) -> Result<Quality> {
    let id = number(value)?;
    Quality::from_id(id).ok_or_else(|| invalid(format!("Unsupported stream quality {id}")))
}

fn buffer_ms(value: &Value) -> Result<u32> {
    let seconds = value
        .as_f64()
        .ok_or_else(|| invalid("SSBUF must be a duration in seconds"))?;
    check(
        seconds.is_finite() && seconds * 1000.0 >= 1.0 && seconds * 1000.0 <= f64::from(i32::MAX),
        "Invalid playback buffer duration",
    )?;
    Ok((seconds * 1000.0).round() as u32)
}

async fn next_gateway(gateway: &mut Option<Gateway>) -> Result<gateway::Event> {
    match gateway {
        Some(gateway) => gateway.next().await,
        None => pending().await,
    }
}

async fn next_iss(stream: &mut Option<Iss>) -> iss::Event {
    match stream {
        Some(stream) => stream.next().await,
        None => pending().await,
    }
}

/// 공식 클라이언트는 PC 스튜디오 방송(DEVTYPE 0·30·미분류)만 3초 무수신 시 재연결
fn rejoins_on_stall(devtype: &Value) -> bool {
    let devtype = match devtype {
        Value::String(devtype) => devtype.parse().ok(),
        devtype => devtype.as_u64(),
    };
    !matches!(
        devtype,
        Some(1 | 2 | 3 | 6 | 11 | 12 | 13 | 20 | 21 | 22 | 31 | 51 | 52)
    )
}

struct Session<'a> {
    client: &'a Client,
    bjid: &'a str,
    broadcast: Option<Broadcast>,
    gateway: Option<Gateway>,
    iss: Option<Iss>,
    channel_info: Option<Value>,
    cli_type: Value,
    joined: bool,
    start_pending: bool,
    quality: Quality,
    buffer_ms: u32,
    /// 화질과 무관한 방송 공통 미디어 인덱스, 재연결 시 다음부터 이어받기
    last_index: u64,
    rejoin_on_stall: bool,
}

/// 브라우저가 닫으면 받은 Close 프레임 반환
pub async fn run(client: &Client, socket: &mut Socket, bjid: &str) -> Result<Option<CloseFrame>> {
    let mut session = Session {
        client,
        bjid,
        broadcast: None,
        gateway: None,
        iss: None,
        channel_info: None,
        cli_type: Value::Null,
        joined: false,
        start_pending: false,
        quality: Quality::ORIGINAL,
        buffer_ms: 2000,
        last_index: 0,
        rejoin_on_stall: true,
    };
    loop {
        tokio::select! {
            message = socket.next() => match message.transpose()? {
                Some(Message::Text(text)) => match session.command(socket, &text).await {
                    Err(error) if error.is::<Invalid>() => warn!(%error, "Ignoring agent command"),
                    result => result?,
                },
                Some(Message::Close(frame)) => return Ok(frame),
                None => return Ok(None),
                // Ping 응답은 tungstenite 자동 처리
                Some(Message::Ping(_) | Message::Pong(_)) => {}
                Some(Message::Binary(_)) => warn!("Ignoring binary agent message"),
                Some(Message::Frame(_)) => bail!("Unexpected raw agent frame"),
            },
            event = next_gateway(&mut session.gateway) => session.gateway_event(socket, event?).await?,
            event = next_iss(&mut session.iss) => session.iss_event(socket, event).await?,
        }
        session.finish_start(socket).await?;
    }
}

impl Session<'_> {
    fn broadcast(&self) -> Result<&Broadcast> {
        self.broadcast
            .as_ref()
            .ok_or_else(|| invalid("Gateway is not initialized"))
    }

    fn gateway(&mut self) -> Result<&mut Gateway> {
        self.gateway
            .as_mut()
            .ok_or_else(|| invalid("Gateway is not connected"))
    }

    async fn command(&mut self, socket: &mut Socket, text: &str) -> Result<()> {
        let Command { svc, data } =
            serde_json::from_str(text).map_err(|error| invalid(error.to_string()))?;
        match number(&svc)? {
            40 => self.init_gateway(&data).await,
            4 => self.join_broadcast(&data).await,
            5 => {
                check(self.joined, "Center has not accepted the broadcast join")?;
                if self.connect_iss(socket, 0).await? {
                    self.start_pending = true;
                }
                Ok(())
            }
            18 => {
                let bno = self.broadcast()?.bno;
                check(
                    self.joined && number(&data["BNO"])? == bno,
                    "Broadcast mismatch",
                )?;
                self.quality = quality(&data["QUALITY"])?;
                drop(self.iss.take());
                if self.connect_iss(socket, 0).await?
                    && let Some(stream) = self.iss.as_mut()
                {
                    stream.announce_quality = true;
                }
                Ok(())
            }
            30 => {
                check(data["UID"].is_string(), "User ID missing")?;
                send(socket, reply(45, 0, json!({"CHECK":1}))).await
            }
            49 => {
                check(
                    number(&data["BNO"])? == self.broadcast()?.bno,
                    "Broadcast mismatch",
                )?;
                let requested = number(&data["QUALITY"])?;
                let connected = self
                    .iss
                    .as_ref()
                    .is_some_and(|stream| stream.codec.is_some() && stream.quality.id == requested);
                send(socket, reply(49, i64::from(connected), Value::Null)).await
            }
            52 => {
                let left = data["BUFFER_LEFT"]
                    .as_f64()
                    .ok_or_else(|| invalid("Playback buffer feedback missing"))?;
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
                let utc = self.broadcast()?.clock.seconds()?;
                send(
                    socket,
                    reply(500, 0, json!({"cutc":data["cutc"],"sutc":utc})),
                )
                .await
            }
            35 => self.gateway()?.send(bridge_text("MODECHANGE", data)).await,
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
            // 공식 에이전트도 무시: 1 브라우저 keepalive, 51 버퍼 부족 통계
            1 | 51 => Ok(()),
            svc => Err(invalid(format!("Unsupported agent service {svc}"))),
        }
    }

    async fn init_gateway(&mut self, data: &Value) -> Result<()> {
        check(
            data["BJID"].as_str() == Some(self.bjid),
            "Broadcast ID mismatch",
        )?;
        let bno = number(&data["broadno"])?;
        let init = json!({
            "gate_ip":data["gate_ip"], "gate_port":data["gate_port"],
            "broadno":bno, "category":data["category"], "fanticket":data["fanticket"],
            "cookie":data["cookie"], "cli_type":data["cli_type"], "cc_cli_type":20,
            "QUALITY":"ori", "guid":data["guid"], "BJID":self.bjid,
            "addinfo":data["addinfo"], "JOINLOG":data["JOINLOG"], "update_info":data["update_info"],
        });
        self.cli_type = data["cli_type"].clone();
        // 시청 중 로그인은 기존 브리지에 INIT_GW 재전송, 영상 유지
        let same_broadcast = self
            .broadcast
            .as_ref()
            .is_some_and(|broadcast| broadcast.bno == bno);
        if same_broadcast && let Some(gateway) = self.gateway.as_mut() {
            return gateway.send(bridge_text("INIT_GW", init)).await;
        }
        let broadcast = Broadcast::fetch(self.client, self.bjid, bno).await?;
        let gateway = Gateway::connect(self.bjid, &broadcast, init).await?;
        self.iss = None;
        self.joined = false;
        self.start_pending = false;
        self.channel_info = None;
        self.last_index = 0;
        self.rejoin_on_stall = true;
        self.broadcast = Some(broadcast);
        self.gateway = Some(gateway);
        Ok(())
    }

    async fn join_broadcast(&mut self, data: &Value) -> Result<()> {
        let bno = self.broadcast()?.bno;
        check(
            number(&data["BNO"])? == bno && data["BJID"].as_str() == Some(self.bjid),
            "Broadcast mismatch",
        )?;
        ensure!(data["SPROTOCOL"] == 2, "Only WebSocket video is supported");
        let quality = quality(&data["QUALITY"])?;
        let buffer_ms = buffer_ms(&data["SSBUF"])?;
        let init = json!({
            "center_ip":data["CIP"], "center_port":data["CPORT"],
            "passwd":data["PASSWORD"], "JOINLOG":data["JOINLOG"], "cli_type":self.cli_type, "cc_cli_type":20,
            "QUALITY":quality.center, "guid":data["GUID"], "gw_ticket":data["TICKET"], "append_data":data["APPDATA"],
        });
        self.quality = quality;
        self.buffer_ms = buffer_ms;
        self.iss = None;
        self.joined = false;
        self.channel_info = None;
        self.last_index = 0;
        self.gateway()?.send(bridge_text("INIT_BROAD", init)).await
    }

    async fn gateway_event(&mut self, socket: &mut Socket, event: gateway::Event) -> Result<()> {
        let text = match event {
            gateway::Event::Text(text) => text,
            gateway::Event::KeepAlive => return self.gateway()?.keep_alive().await,
        };
        let Ok(message) = serde_json::from_str(&text) else {
            warn!("Ignoring non-JSON control frame");
            return Ok(());
        };
        let Some(mut response) = control::native_reply(message) else {
            debug!(%text, "Ignoring untranslated control message");
            return Ok(());
        };
        let success = response["RESULT"]
            .as_i64()
            .is_some_and(|result| result >= 0);
        match response["SVC"].as_u64() {
            Some(4) => {
                // 공식 에이전트는 오류 응답으로 상태를 바꾸지 않음
                self.joined |= success;
                send(socket, response).await
            }
            Some(5) if success => {
                let info = response.get_mut("DATA").map(Value::take);
                self.rejoin_on_stall = info
                    .as_ref()
                    .is_none_or(|info| rejoins_on_stall(&info["DEVTYPE"]));
                self.channel_info = info;
                Ok(())
            }
            _ => send(socket, response).await,
        }
    }

    async fn iss_event(&mut self, socket: &mut Socket, event: iss::Event) -> Result<()> {
        let stream = self.iss.as_mut().context("ISS is not connected")?;
        let packet = match event {
            iss::Event::Packet(packet) => packet,
            iss::Event::KeepAlive => {
                return match stream.keep_alive().await {
                    Ok(()) => Ok(()),
                    Err(error) => self.rejoin(socket, error).await,
                };
            }
            iss::Event::Stall if self.rejoin_on_stall => {
                return self
                    .rejoin(socket, anyhow!("No ISS media for 3 seconds"))
                    .await;
            }
            iss::Event::Stall => {
                info!("No ISS media for 3 seconds; not a PC Studio broadcast, waiting");
                return Ok(());
            }
            iss::Event::Lost(error) => return self.rejoin(socket, error).await,
        };
        if packet.result < 0 {
            warn!(
                service = packet.service,
                result = packet.result,
                "ISS returned an error"
            );
            return self.change_cdn(socket).await;
        }
        match packet.service {
            40006 => {
                let codec = match protocol::codec(&packet.body) {
                    Ok(codec) => codec,
                    Err(error) => {
                        warn!(%error, "ISS join rejected");
                        return self.change_cdn(socket).await;
                    }
                };
                stream.codec = Some(codec);
                info!(quality = stream.quality.id, "ISS joined");
                // 공식 클라이언트는 ISS 직접 연결을 부모 세션 -98로 통지
                send(
                    socket,
                    reply(22, 0, json!({"SESS":-98,"QUALITY":stream.quality.id})),
                )
                .await?;
                if self.start_pending {
                    return Ok(());
                }
                let announce = stream.announce_quality.then_some(stream.quality.id);
                if let Err(error) = stream.start().await {
                    return self.rejoin(socket, error).await;
                }
                if let Some(quality) = announce {
                    send(socket, reply(18, 0, json!({"QUALITY":quality}))).await?;
                }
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
                if let Some(index) = protocol::media_index(&packet.body) {
                    self.last_index = self.last_index.max(index);
                }
            }
            // ISS 푸시 종료 통지
            40012 if stream.pushing => {
                stream.pushing = false;
                send_buffering(socket, stream).await?;
            }
            40010 if protocol::cdn_change_requested(&packet.body) => {
                warn!("ISS requested a CDN change");
                return self.change_cdn(socket).await;
            }
            // 40009 스트림 통계
            40009 | 40010 | 40012 => {}
            service => warn!(service, "Ignoring unknown ISS service"),
        }
        Ok(())
    }

    /// 실패 시 공식 클라이언트처럼 재시도 없이 CDN 전환 요청
    async fn connect_iss(&mut self, socket: &mut Socket, resume: u64) -> Result<bool> {
        let bno = self.broadcast()?.bno;
        match Iss::connect(self.client, bno, self.quality, self.buffer_ms, resume).await {
            Ok(stream) => {
                self.iss = Some(stream);
                Ok(true)
            }
            Err(error) => {
                warn!(%error, "ISS connection failed");
                self.change_cdn(socket).await?;
                Ok(false)
            }
        }
    }

    /// 공식 클라이언트의 부모 재요청 결과와 동일: 새 배정 후 마지막 미디어 다음부터 한 번 재입장
    async fn rejoin(&mut self, socket: &mut Socket, reason: anyhow::Error) -> Result<()> {
        let Some(previous) = self.iss.take() else {
            return Ok(());
        };
        // 입장 응답도 받지 못한 연결은 입장 실패와 같이 CDN 전환
        if previous.codec.is_none() {
            warn!(%reason, "ISS never accepted the join");
            return self.change_cdn(socket).await;
        }
        warn!(%reason, "ISS connection lost; rejoining");
        let resume = if self.last_index == 0 {
            0
        } else {
            self.last_index + 1
        };
        if self.connect_iss(socket, resume).await?
            && let Some(stream) = self.iss.as_mut()
        {
            stream.started = previous.started;
            stream.pushing = previous.pushing;
        }
        Ok(())
    }

    async fn change_cdn(&mut self, socket: &mut Socket) -> Result<()> {
        self.iss = None;
        send(
            socket,
            reply(53, 0, json!({"status":1,"quality":self.quality.id})),
        )
        .await
    }

    async fn finish_start(&mut self, socket: &mut Socket) -> Result<()> {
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
            // 공식 SOOPStreamer 2.3.32 값, 브리지에는 센터 세션 키가 없어 SESS 생략
            reply(
                23,
                0,
                json!({"liveViewerType":"integ-win","liveViewerVer":"2.3.32"}),
            ),
        )
        .await?;
        send(socket, reply(18, 0, json!({"QUALITY":stream.quality.id}))).await?;
        self.start_pending = false;
        if let Err(error) = stream.start().await {
            return self.rejoin(socket, error).await;
        }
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

    #[test]
    fn only_pc_studio_broadcasts_rejoin_after_a_stall() {
        for pc_studio in [json!("0"), json!("30"), json!(0), json!("99"), Value::Null] {
            assert!(rejoins_on_stall(&pc_studio), "{pc_studio}");
        }
        for other in [json!("21"), json!("1"), json!(52)] {
            assert!(!rejoins_on_stall(&other), "{other}");
        }
    }
}
