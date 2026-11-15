use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Path, RawQuery, State},
    http::{HeaderMap, Method, StatusCode, header, uri::Authority},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use bytes::Bytes;
use lru::LruCache;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    net::{Ipv4Addr, SocketAddrV4},
    num::NonZeroUsize,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::net::TcpListener;
use tower_http::cors::{AllowOrigin, CorsLayer};

const LISTEN_ADDR: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 3000);
const UPSTREAM: &str = "https://static.sooplive.com/asset/app/liveplayer/player/dist/";
const MOBILE_API: &str = "https://api.m.sooplive.com/broad/a/watch";
const APP_USER_AGENT: &str = "kr.co.nowcom.mobile.afreeca/8.33.0 (Android 14; Pixel 8) Sooplive API/8.33.0 device_id=; store/google;";
const RUNTIME: &str = include_str!("runtime.js");

#[derive(Clone)]
struct App {
    client: Client,
    bundles: Arc<Mutex<LruCache<String, Bytes>>>,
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

    let state = App {
        client: Client::builder().timeout(Duration::from_secs(10)).build()?,
        bundles: Arc::new(Mutex::new(LruCache::new(NonZeroUsize::new(32).unwrap()))),
    };
    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::predicate(|origin, _| {
            origin.to_str().is_ok_and(soop_origin)
        }))
        .allow_methods([Method::GET, Method::POST])
        .allow_headers([header::CONTENT_TYPE, header::CACHE_CONTROL])
        .allow_private_network(true)
        .max_age(Duration::from_secs(600));
    let app = Router::new()
        .route("/api/watch", post(watch))
        .route("/{file}", get(bundle))
        .layer(cors)
        .with_state(state);
    let listener = TcpListener::bind(LISTEN_ADDR).await?;
    tracing::info!(address = %listener.local_addr()?, "SOOP direct HLS patch server ready");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn bundle(
    State(app): State<App>,
    Path(file): Path<String>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
) -> Result<Response, AppError> {
    if !file.ends_with(".js")
        || !file
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
    {
        return Ok((StatusCode::NOT_FOUND, "Unknown player bundle").into_response());
    }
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
    let suffix = query.map_or_else(|| file.clone(), |query| format!("{file}?{query}"));
    let cache_key = format!("{scheme}://{host}/{suffix}");
    let bypass_cache = headers
        .get(header::CACHE_CONTROL)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(',')
                .any(|directive| matches!(directive.trim(), "no-cache" | "no-store" | "max-age=0"))
        });
    let cached = if bypass_cache {
        None
    } else {
        app.bundles.lock().unwrap().get(&cache_key).cloned()
    };
    let body = match cached {
        Some(body) => body,
        None => {
            let response = app.client.get(format!("{UPSTREAM}{suffix}")).send().await?;
            let status = response.status();
            if !status.is_success() {
                return Ok((status, "SOOP player bundle unavailable").into_response());
            }
            let body = response.bytes().await?;
            let body = if file == "LivePlayer.js" {
                patch_bundle(&body, &format!("{scheme}://{host}/api/watch"))?
            } else {
                body
            };
            app.bundles.lock().unwrap().put(cache_key, body.clone());
            body
        }
    };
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

fn patch_bundle(body: &[u8], api_url: &str) -> Result<Bytes> {
    let text = std::str::from_utf8(body)?;
    // 두 플레이어 버전에서 확인한 webpack 모듈 계약. 변경 시 원본 P2P 코드로 조용히 복귀하지 않음.
    for marker in [
        "webpackChunklivetest",
        "4683:(",
        "7437:(",
        "WARNING_shouldConnectToAgentForHighQuality",
        "getIsSdkHls",
    ] {
        ensure!(text.contains(marker), "Unsupported SOOP bundle: {marker}");
    }
    let api_url = serde_json::to_string(api_url)?;
    let mut patched = String::with_capacity(text.len() + RUNTIME.len() + api_url.len() + 64);
    patched.push_str(text);
    patched.push_str("\n;((apiUrl)=>{\n");
    patched.push_str(RUNTIME);
    patched.push_str("\n})(");
    patched.push_str(&api_url);
    patched.push_str(");\n");
    Ok(patched.into())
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
        .header(header::USER_AGENT, APP_USER_AGENT)
        .header(header::REFERER, "https://android.sooplive.com")
        .header(header::ACCEPT_LANGUAGE, "ko")
        .form(&[
            ("bj_id", request.bjid.as_str()),
            ("broad_no", &request.bno.to_string()),
            ("password", ""),
            ("confirm_adult", ""),
            ("device_id", ""),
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
