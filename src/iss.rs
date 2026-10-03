use crate::{
    WRITE_TIMEOUT,
    protocol::{self, Packet, Quality},
};
use anyhow::{Context, Result, anyhow, ensure};
use axum::http::header;
use bytes::{Bytes, BytesMut};
use reqwest::Client;
use serde::Deserialize;
use std::{
    net::{IpAddr, SocketAddr},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{Instant, Interval, MissedTickBehavior, interval_at, sleep_until, timeout, timeout_at},
};
use tracing::{info, warn};

const READ_TIMEOUT: Duration = Duration::from_secs(20);
const KEEP_ALIVE: Duration = Duration::from_secs(60);
/// 공식 클라이언트의 무수신 판정 기준
const STALL: Duration = Duration::from_secs(3);

#[derive(Deserialize)]
struct Assignment {
    result: String,
    streamer_ip: IpAddr,
    streamer_port: String,
}

pub enum Event {
    Packet(Packet),
    KeepAlive,
    /// START 이후 3초간 미디어 없음, 연결당 한 번
    Stall,
    Lost(anyhow::Error),
}

pub struct Iss {
    tcp: TcpStream,
    buffer: BytesMut,
    key: String,
    keep_alive: Bytes,
    keep_alive_timer: Interval,
    read_deadline: Instant,
    stall_deadline: Option<Instant>,
    pub quality: Quality,
    pub buffer_ms: u32,
    pub codec: Option<u16>,
    pub started: bool,
    pub pushing: bool,
    /// 화질 변경으로 연결되어 입장 후 SVC 18 통지 필요
    pub announce_quality: bool,
}

impl Iss {
    pub async fn connect(
        client: &Client,
        bno: u32,
        quality: Quality,
        buffer_ms: u32,
        resume: u64,
    ) -> Result<Self> {
        let key = quality.stream_key(bno);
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
        info!(bno, quality = quality.id, buffer_ms, resume, %address, "Connecting to ISS");
        Self::open(address, key, quality, buffer_ms, resume).await
    }

    async fn open(
        address: SocketAddr,
        key: String,
        quality: Quality,
        buffer_ms: u32,
        resume: u64,
    ) -> Result<Self> {
        let mut tcp = timeout(Duration::from_secs(10), TcpStream::connect(address)).await??;
        tcp.set_nodelay(true)?;
        write(&mut tcp, &protocol::join(&key, quality, buffer_ms, resume)).await?;
        let now = Instant::now();
        let mut keep_alive_timer = interval_at(now + KEEP_ALIVE, KEEP_ALIVE);
        keep_alive_timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
        Ok(Self {
            tcp,
            buffer: BytesMut::with_capacity(64 * 1024),
            keep_alive: protocol::keep_alive(&key),
            key,
            keep_alive_timer,
            read_deadline: now + READ_TIMEOUT,
            stall_deadline: None,
            quality,
            buffer_ms,
            codec: None,
            started: false,
            pushing: false,
            announce_quality: false,
        })
    }

    /// 취소 안전: 버퍼 해석·읽기·타이머만 대기하고 쓰기는 호출자 담당.
    /// 패킷마다 반환해 다른 select 분기 기아 방지
    pub async fn next(&mut self) -> Event {
        loop {
            match protocol::decode(&mut self.buffer) {
                Ok(Some(packet)) => {
                    if packet.service == 40007
                        && let Some(deadline) = self.stall_deadline.as_mut()
                    {
                        *deadline = Instant::now() + STALL;
                    }
                    return Event::Packet(packet);
                }
                Ok(None) => {}
                // 공식 클라이언트처럼 수신 버퍼만 비우고 계속
                Err(error) => {
                    warn!(%error, "Discarding corrupt ISS data");
                    self.buffer.clear();
                }
            }
            let stall = self.stall_deadline;
            tokio::select! {
                read = timeout_at(self.read_deadline, self.tcp.read_buf(&mut self.buffer)) => match read {
                    Ok(Ok(0)) => return Event::Lost(anyhow!("ISS connection closed")),
                    Ok(Ok(_)) => self.read_deadline = Instant::now() + READ_TIMEOUT,
                    Ok(Err(error)) => return Event::Lost(error.into()),
                    Err(_) => return Event::Lost(anyhow!("ISS read timed out")),
                },
                _ = self.keep_alive_timer.tick() => return Event::KeepAlive,
                _ = sleep_until(stall.unwrap_or_else(Instant::now)), if stall.is_some() => {
                    self.stall_deadline = None;
                    return Event::Stall;
                }
            }
        }
    }

    pub async fn keep_alive(&mut self) -> Result<()> {
        write(&mut self.tcp, &self.keep_alive).await
    }

    pub async fn start(&mut self) -> Result<()> {
        self.stall_deadline = Some(Instant::now() + STALL);
        write(&mut self.tcp, &protocol::start(&self.key)).await
    }
}

async fn write(tcp: &mut TcpStream, bytes: &[u8]) -> Result<()> {
    timeout(WRITE_TIMEOUT, tcp.write_all(bytes))
        .await
        .context("ISS write timed out")??;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;
    use tokio::net::TcpListener;

    async fn pair() -> (Iss, TcpStream) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (iss, server) = tokio::join!(
            Iss::open(address, "k".into(), Quality::ORIGINAL, 2000, 0),
            listener.accept()
        );
        (iss.unwrap(), server.unwrap().0)
    }

    fn media() -> Bytes {
        protocol::encode(40007, &[0; 40])
    }

    #[tokio::test(start_paused = true)]
    async fn stall_is_reported_once_three_seconds_after_the_last_media() {
        let (mut iss, mut server) = pair().await;
        iss.start().await.unwrap();
        server.write_all(&media()).await.unwrap();
        assert!(matches!(iss.next().await, Event::Packet(_)));
        let before = Instant::now();
        assert!(matches!(iss.next().await, Event::Stall));
        assert!(before.elapsed() >= STALL);
        server.write_all(&media()).await.unwrap();
        assert!(matches!(iss.next().await, Event::Packet(_)));
        drop(server);
        assert!(matches!(iss.next().await, Event::Lost(_)));
    }

    #[tokio::test(start_paused = true)]
    async fn no_stall_is_reported_before_start() {
        let (mut iss, _server) = pair().await;
        assert!(matches!(iss.next().await, Event::Lost(_)));
    }
}
