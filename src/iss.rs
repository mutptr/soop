use crate::{
    WRITE_TIMEOUT,
    protocol::{self, Packet, Quality},
};
use anyhow::{Context, Result, ensure};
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
    time::{Instant, Interval, MissedTickBehavior, interval_at, timeout, timeout_at},
};
use tracing::info;

const READ_TIMEOUT: Duration = Duration::from_secs(20);
const KEEP_ALIVE: Duration = Duration::from_secs(60);

#[derive(Deserialize)]
struct Assignment {
    result: String,
    streamer_ip: IpAddr,
    streamer_port: String,
}

pub enum Event {
    Packet(Packet),
    KeepAlive,
}

pub struct Iss {
    tcp: TcpStream,
    buffer: BytesMut,
    key: String,
    keep_alive: Bytes,
    keep_alive_timer: Interval,
    read_deadline: Instant,
    pub quality: Quality,
    pub buffer_ms: u32,
    pub codec: Option<u16>,
    pub started: bool,
    pub pushing: bool,
}

impl Iss {
    pub async fn connect(
        client: &Client,
        bno: u32,
        quality: Quality,
        buffer_ms: u32,
    ) -> Result<Self> {
        let key = format!("{bno}-common-{}-live", quality.stream);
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
        write(&mut tcp, &protocol::join(&key, quality, buffer_ms)).await?;
        info!(bno, quality = quality.id, buffer_ms, %address, "Connecting directly to ISS");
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
            quality,
            buffer_ms,
            codec: None,
            started: false,
            pushing: false,
        })
    }

    /// 취소 안전: 버퍼 해석·읽기·타이머만 대기하고 쓰기는 호출자 담당.
    /// 패킷마다 반환해 다른 select 분기 기아 방지
    pub async fn next(&mut self) -> Result<Event> {
        loop {
            if let Some(packet) = protocol::decode(&mut self.buffer)? {
                return Ok(Event::Packet(packet));
            }
            tokio::select! {
                read = timeout_at(self.read_deadline, self.tcp.read_buf(&mut self.buffer)) => {
                    ensure!(read.context("ISS read timed out")?? != 0, "ISS connection closed");
                    self.read_deadline = Instant::now() + READ_TIMEOUT;
                }
                _ = self.keep_alive_timer.tick() => return Ok(Event::KeepAlive),
            }
        }
    }

    pub async fn keep_alive(&mut self) -> Result<()> {
        write(&mut self.tcp, &self.keep_alive).await
    }

    pub async fn start(&mut self) -> Result<()> {
        write(&mut self.tcp, &protocol::start(&self.key)).await
    }
}

async fn write(tcp: &mut TcpStream, bytes: &[u8]) -> Result<()> {
    timeout(WRITE_TIMEOUT, tcp.write_all(bytes))
        .await
        .context("ISS write timed out")??;
    Ok(())
}
