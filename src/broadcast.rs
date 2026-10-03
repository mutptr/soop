use anyhow::{Context, Result, ensure};
use axum::http::header;
use reqwest::Client;
use serde_json::Value;
use std::time::{Instant, SystemTime};

pub struct Clock {
    time: SystemTime,
    received: Instant,
}

impl Clock {
    pub fn seconds(&self) -> Result<f64> {
        Ok((self.time + self.received.elapsed())
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_secs_f64())
    }
}

pub struct Broadcast {
    pub bno: u32,
    pub channel: Value,
    pub clock: Clock,
}

impl Broadcast {
    pub async fn fetch(client: &Client, bjid: &str, bno: u32) -> Result<Self> {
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
        // Date 헤더 시각은 응답 송신 시점이므로 RTT 절반만큼 보정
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
        let channel = response
            .get_mut("CHANNEL")
            .map(Value::take)
            .unwrap_or_default();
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
        Ok(Self {
            bno,
            channel,
            clock,
        })
    }

    /// LivePlayer.js와 동일: MDIP가 있으면 10040, 없으면 MDPT(기본 4576), wss는 +1
    pub fn bridge_port(&self) -> Result<u16> {
        let field = |name: &str| {
            self.channel[name]
                .as_str()
                .filter(|value| !value.is_empty())
        };
        let port: u16 = if field("MDIP").is_some() {
            10040
        } else if let Some(port) = field("MDPT") {
            port.parse().context("Invalid MDPT port")?
        } else {
            4576
        };
        port.checked_add(1).context("Invalid bridge port")
    }
}
