use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, Method, StatusCode, header, uri::Authority},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use reqwest::{
    Client,
    header::{self as reqwest_header, HeaderValue},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    net::{Ipv4Addr, SocketAddrV4},
    sync::Arc,
    time::Duration,
};
use tokio::net::TcpListener;
use tower_http::cors::{AllowOrigin, CorsLayer};

const LISTEN_ADDR: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 3000);
const MOBILE_API: &str = "https://api.m.sooplive.com/broad/a/watch";
const APP_VERSION: &str = "8.36.2";
const RUNTIME: &str = include_str!("runtime.js");

#[derive(Clone)]
struct App {
    client: Client,
    device_id: Arc<str>,
}

#[derive(Deserialize)]
struct WatchRequest {
    bjid: String,
    bno: u32,
}

#[derive(Deserialize)]
struct WatchResponse {
    result: i32,
    data: Option<Playback>,
}

#[derive(Deserialize, Serialize)]
struct Playback {
    broad_no: u32,
    bj_id: String,
    resource_manager_url: String,
    cdn: String,
    hls_authentication_key: BTreeMap<String, String>,
    #[serde(skip_serializing)]
    is_adult: bool,
    #[serde(skip_serializing)]
    subscription_only: u32,
    #[serde(skip_serializing)]
    ppv_id: u32,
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

    let state = mobile_app()?;
    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::predicate(|origin, _| {
            origin.to_str().is_ok_and(soop_origin)
        }))
        .allow_methods([Method::GET, Method::POST])
        .allow_headers([header::CONTENT_TYPE])
        .allow_private_network(true)
        .max_age(Duration::from_secs(600));
    let app = Router::new()
        .route("/api/watch", post(watch))
        .route("/LivePlayer.js", get(loader))
        .layer(cors)
        .with_state(state);
    let listener = TcpListener::bind(LISTEN_ADDR).await?;
    tracing::info!(address = %listener.local_addr()?, "SOOP direct HLS patch server ready");
    axum::serve(listener, app).await?;
    Ok(())
}

// Android 앱 8.36.2의 비로그인 API 요청과 같은 헤더(cqr·wpl·jun). device_id는 프로세스마다 새로 생성.
fn mobile_app() -> Result<App> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes)?;
    let device_id = format!("{:032x}", u128::from_be_bytes(bytes));
    let user_agent = format!(
        "kr.co.nowcom.mobile.afreeca/{APP_VERSION} (Android 14; Pixel 8) Sooplive API/{APP_VERSION} device_id={device_id}; store/P;"
    );
    let headers = reqwest_header::HeaderMap::from_iter([
        (
            reqwest_header::REFERER,
            HeaderValue::from_static("https://android.sooplive.com"),
        ),
        (
            reqwest_header::ACCEPT_LANGUAGE,
            HeaderValue::from_static("ko_KR"),
        ),
        (
            reqwest_header::COOKIE,
            HeaderValue::from_str(&format!(
                "__uuid={device_id};theme=white;_lang=ko_KR;_nation=KR"
            ))?,
        ),
    ]);
    let client = Client::builder()
        .timeout(Duration::from_secs(10))
        .user_agent(user_agent)
        .default_headers(headers)
        .build()?;
    Ok(App {
        client,
        device_id: device_id.into(),
    })
}

async fn loader(headers: HeaderMap) -> Result<Response, AppError> {
    let host: Authority = headers
        .get(header::HOST)
        .context("Missing Host header")?
        .to_str()?
        .parse()?;
    let scheme = if headers
        .get("x-forwarded-proto")
        .is_some_and(|value| value == "https")
    {
        "https"
    } else {
        "http"
    };
    let api_url = serde_json::to_string(&format!("{scheme}://{host}/api/watch"))?;
    let body = format!("((apiUrl) => {{\n{RUNTIME}\n}})({api_url});\n");
    Ok((
        [
            (
                header::CONTENT_TYPE,
                "application/javascript; charset=utf-8",
            ),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        body,
    )
        .into_response())
}

async fn watch(
    State(app): State<App>,
    Json(request): Json<WatchRequest>,
) -> Result<Response, AppError> {
    if request.bjid.is_empty() || request.bno == 0 {
        return Ok((StatusCode::BAD_REQUEST, "Invalid broadcast").into_response());
    }
    let response: WatchResponse = app
        .client
        .post(MOBILE_API)
        .form(&[
            ("broad_no", request.bno.to_string().as_str()),
            ("bj_id", request.bjid.as_str()),
            ("password", ""),
            ("confirm_adult", "1"),
            ("device_id", &*app.device_id),
        ])
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    if response.result != 1 {
        tracing::info!(
            bjid = request.bjid,
            bno = request.bno,
            result = response.result,
            "Anonymous mobile playback unavailable"
        );
        return Ok((
            StatusCode::FORBIDDEN,
            "Only public, unrestricted broadcasts are supported",
        )
            .into_response());
    }
    let playback = response.data.context("Mobile playback data missing")?;
    if playback.broad_no != request.bno || playback.bj_id != request.bjid {
        return Err(anyhow::anyhow!("Mobile playback broadcast mismatch").into());
    }
    if playback.is_adult || playback.subscription_only != 0 || playback.ppv_id != 0 {
        return Ok((
            StatusCode::FORBIDDEN,
            "Only public, unrestricted broadcasts are supported",
        )
            .into_response());
    }
    if !playback
        .hls_authentication_key
        .get("auto")
        .is_some_and(|token| !token.is_empty())
    {
        return Err(anyhow::anyhow!("Mobile HLS auto credential missing").into());
    }
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(playback)).into_response())
}

fn soop_origin(origin: &str) -> bool {
    let Some(authority) = origin
        .strip_prefix("https://")
        .or_else(|| origin.strip_prefix("http://"))
    else {
        return false;
    };
    let Ok(authority) = authority.parse::<Authority>() else {
        return false;
    };
    if authority.as_str().contains('@') {
        return false;
    }
    let host = authority.host();
    [
        "sooplive.com",
        "sooplive.co.kr",
        "ext-sooplive.com",
        "ext-sooplive.co.kr",
    ]
    .iter()
    .any(|domain| {
        host.eq_ignore_ascii_case(domain)
            || host
                .get(..host.len().saturating_sub(domain.len()))
                .is_some_and(|prefix| {
                    !prefix.is_empty()
                        && prefix.ends_with('.')
                        && host[prefix.len()..].eq_ignore_ascii_case(domain)
                        && prefix[..prefix.len() - 1].split('.').all(|label| {
                            !label.is_empty()
                                && label
                                    .bytes()
                                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
                        })
                })
    })
}

struct AppError(anyhow::Error);

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        tracing::error!(error = ?self.0, "SOOP upstream or player contract failure");
        (
            StatusCode::BAD_GATEWAY,
            "SOOP upstream or player contract failure",
        )
            .into_response()
    }
}

impl<E: Into<anyhow::Error>> From<E> for AppError {
    fn from(error: E) -> Self {
        Self(error.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cors_accepts_soop_origins_without_accepting_lookalike_hosts() {
        for origin in [
            "https://play.sooplive.com",
            "https://play.sooplive.co.kr",
            "http://play.sooplive.com",
            "https://st-play.ext-sooplive.com",
            "https://PLAY.SOOPLIVE.COM:443",
        ] {
            assert!(soop_origin(origin), "{origin}");
        }
        for origin in [
            "https://evilsooplive.com",
            "https://sooplive.com.evil.com",
            "https://play..sooplive.com",
            "https://evil@play.sooplive.com",
            "https://play.sooplive.com/path",
            "ftp://play.sooplive.com",
            "null",
        ] {
            assert!(!soop_origin(origin), "{origin}");
        }
    }
}
