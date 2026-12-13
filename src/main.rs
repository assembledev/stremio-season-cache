mod cache;
mod season;

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, Method, StatusCode, header},
    response::Response,
    routing::get,
};
use cache::{Cache, Failure, STALL, Target};
use futures_util::TryStreamExt;
use librqbit::{
    ConnectionOptions, DhtSessionConfig, PeerConnectionOptions, Session, SessionOptions,
};
use season::{Catalog, episode, valid_hash};
use serde_json::{Value, json};
use std::{env, fs, sync::Arc, time::Duration};
use tower_http::cors::CorsLayer;

struct App {
    cache: Cache,
    catalog: Catalog,
    url: String,
}
type Shared = Arc<App>;

async fn lookup(
    catalog: &Catalog,
    season: &str,
    wait: Duration,
) -> Result<Vec<season::Pack>, StatusCode> {
    match tokio::time::timeout(wait, catalog.get(season)).await {
        Ok(Ok(new)) => Ok(new),
        Ok(Err(_)) => {
            eprintln!("Season provider lookup failed");
            Err(StatusCode::BAD_GATEWAY)
        }
        Err(_) => {
            eprintln!("Season provider lookup timed out");
            Err(StatusCode::GATEWAY_TIMEOUT)
        }
    }
}

async fn streams(
    State(app): State<Shared>,
    Path(id): Path<String>,
) -> Result<Json<Value>, StatusCode> {
    let Some((season, ep)) = id.strip_suffix(".json").and_then(episode) else {
        return Ok(Json(json!({"streams":[]})));
    };
    let mut options = app.cache.cached(season);
    // Local playback must still work when either upstream catalogue is down.
    let wait = Duration::from_secs(if options.is_empty() { 12 } else { 2 });
    match lookup(&app.catalog, season, wait).await {
        Ok(new) => options.extend(new.into_iter().map(|p| (p, vec![]))),
        Err(e) if !options.iter().any(|(p, _)| ep < p.files.len()) => return Err(e),
        Err(_) => (),
    }
    app.catalog.rank(&mut options, ep);
    let mut streams = Vec::new();
    for (pack, progress) in options {
        let video = &pack.files[ep];
        let ready = progress.get(video.idx) == Some(&video.length) && video.length > 0;
        let mut description = if ready {
            "Ready on disk"
        } else {
            "Play & save season"
        }
        .to_owned();
        if pack.files.iter().all(|f| f.length > 0) {
            description.push_str(&format!(
                " · {:.1} GiB",
                pack.size() as f64 / (1u64 << 30) as f64
            ));
        }
        let mut hints = json!({
            "filename": video.filename,
            "notWebReady": true,
            "bingeGroup": format!("season-cache-{season}-{}", pack.quality)
        });
        if !progress.is_empty() {
            hints["videoSize"] = json!(video.length);
        }
        streams.push(json!({
            "name": format!("Season Cache\n{}", pack.quality),
            "description": description,
            "url": format!("{}/play/{}/{}:{}", app.url, pack.hash, season, ep+1),
            "behaviorHints": hints
        }));
    }
    Ok(Json(json!({"streams": streams})))
}

// One byte range, inclusive. Browsers and mpv use open-ended ranges for seeks.
fn range(raw: &str, len: u64) -> Option<(u64, u64)> {
    let (a, b) = raw.strip_prefix("bytes=")?.split_once('-')?;
    if a.is_empty() {
        let count = b.parse::<u64>().ok()?;
        return (count > 0).then(|| (len.saturating_sub(count), len - 1));
    }
    let start = a.parse().ok()?;
    let end = if b.is_empty() {
        len - 1
    } else {
        b.parse::<u64>().ok()?.min(len - 1)
    };
    (start <= end).then_some((start, end))
}

fn failure(app: &App, hash: &str, cause: Failure) -> StatusCode {
    match cause {
        Failure::Missing => StatusCode::NOT_FOUND,
        Failure::Busy => StatusCode::SERVICE_UNAVAILABLE,
        Failure::Full => StatusCode::INSUFFICIENT_STORAGE,
        Failure::TooLarge => {
            app.catalog.failed(hash);
            StatusCode::INSUFFICIENT_STORAGE
        }
        Failure::Storage => {
            eprintln!("Cache I/O or torrent initialization failed for {hash}");
            StatusCode::INTERNAL_SERVER_ERROR
        }
        Failure::Unavailable | Failure::Timeout => {
            app.catalog.failed(hash);
            eprintln!("Release {hash} failed ({cause:?})");
            if cause == Failure::Timeout {
                StatusCode::GATEWAY_TIMEOUT
            } else {
                StatusCode::BAD_GATEWAY
            }
        }
    }
}

async fn play(
    State(app): State<Shared>,
    Path((hash, id)): Path<(String, String)>,
    method: Method,
    headers: HeaderMap,
) -> Result<Response, StatusCode> {
    let (season, ep) = episode(&id).ok_or(StatusCode::NOT_FOUND)?;
    if !valid_hash(&hash) {
        return Err(StatusCode::NOT_FOUND);
    }
    if let Some(hit) = app.cache.get(&hash, season, ep) {
        return respond(app, Target::Cached(hit), method, &headers, STALL).await;
    }
    let mut packs = lookup(&app.catalog, season, Duration::from_secs(12)).await?;
    let pos = packs
        .iter()
        .position(|p| p.hash == hash && ep < p.files.len())
        .ok_or(StatusCode::NOT_FOUND)?;
    let pack = packs.remove(pos);
    let quality = pack.quality.clone();
    let initial = method == Method::GET
        && !headers.contains_key(header::IF_RANGE)
        && headers.get(header::RANGE).is_none_or(|raw| {
            raw.to_str()
                .is_ok_and(|s| s.starts_with("bytes=0-") && range(s, u64::MAX).is_some())
        });
    let result = attempt(&app, pack, ep, method, &headers).await;
    if initial
        && matches!(
            result,
            Err(StatusCode::BAD_GATEWAY | StatusCode::GATEWAY_TIMEOUT)
        )
        && app.cache.get(&hash, season, ep).is_none()
        && let Some(next) = app.catalog.alternative(&packs, &quality, ep)
    {
        let response = attempt(&app, next.clone(), ep, Method::GET, &headers).await?;
        if response.status().is_success() {
            app.cache
                .bind(&hash, season, &next.hash)
                .map_err(|e| failure(&app, &hash, e))?;
        }
        return Ok(response);
    }
    result
}

async fn attempt(
    app: &Shared,
    pack: season::Pack,
    ep: usize,
    method: Method,
    headers: &HeaderMap,
) -> Result<Response, StatusCode> {
    let hash = pack.hash.clone();
    let target = app
        .cache
        .prepare(pack, ep, app.cache.source(&hash))
        .await
        .map_err(|e| failure(app, &hash, e))?;
    respond(app.clone(), target, method, headers, STALL).await
}

async fn respond(
    app: Shared,
    target: Target,
    method: Method,
    headers: &HeaderMap,
    limit: Duration,
) -> Result<Response, StatusCode> {
    let hash = target.hash();
    let v = target.video();
    let len = v.length;
    let mut res = Response::builder()
        .header(header::ACCEPT_RANGES, "bytes")
        .header(
            header::CONTENT_TYPE,
            mime_guess::from_path(&v.filename)
                .first_or_octet_stream()
                .as_ref(),
        );
    let (start, end) = if let Some(raw) = headers.get(header::RANGE) {
        let Some((a, b)) = raw.to_str().ok().and_then(|s| range(s, len)) else {
            return Ok(res
                .status(416)
                .header(header::CONTENT_RANGE, format!("bytes */{len}"))
                .body(Body::empty())
                .unwrap());
        };
        res = res
            .status(206)
            .header(header::CONTENT_RANGE, format!("bytes {a}-{b}/{len}"));
        (a, b)
    } else {
        (0, len - 1)
    };
    res = res.header(header::CONTENT_LENGTH, end - start + 1);
    if method == Method::HEAD {
        return Ok(res.body(Body::empty()).unwrap());
    }

    let count = end - start + 1;
    let body = match target {
        Target::Cached(hit) => hit
            .read(start, count, limit)
            .await
            .map_err(|e| failure(&app, &hash, e))?,
        Target::New(plan) => {
            // Finish or roll back the mutation even if the player disconnects.
            let service = app.clone();
            let key = hash.clone();
            tokio::spawn(async move {
                service
                    .cache
                    .admit(*plan, start, count, limit)
                    .await
                    .map_err(|e| failure(&service, &key, e))
            })
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)??
        }
    };
    app.cache.played(&hash);
    let stream = body.inspect_err(move |_| {
        eprintln!("Playback interrupted for {hash}");
        app.catalog.failed(&hash);
    });
    Ok(res.body(Body::from_stream(stream)).unwrap())
}

fn routes(prefix: &str, app: Shared) -> Router {
    let addon = Router::new()
        .route(
            "/manifest.json",
            get(|| async {
                Json(json!({
                    "id":"community.season-cache","version":env!("CARGO_PKG_VERSION"),"name":"Season Cache",
                    "description":"Play an episode and cache the rest of the season",
                    "types":["series"],"idPrefixes":["tt"],"resources":["stream"],"catalogs":[]
                }))
            }),
        )
        .route("/stream/series/{id}", get(streams))
        .route("/play/{hash}/{id}", get(play))
        .layer(CorsLayer::permissive())
        .with_state(app);
    Router::new()
        .route("/health", get(|| async { StatusCode::NO_CONTENT }))
        .nest(prefix, addon)
}

fn access(root: &std::path::Path, origin: &str) -> Result<String> {
    let file = root.join("access");
    if !file.exists() {
        let key = getrandom::u64()
            .and_then(|a| getrandom::u64().map(|b| format!("{a:016x}{b:016x}")))
            .ok()
            .context("local key generation")?;
        fs::write(root.join("access.tmp"), key)?;
        fs::rename(root.join("access.tmp"), &file)?;
    }
    let key = fs::read_to_string(file)?;
    ensure!(
        key.len() == 32 && key.bytes().all(|c| c.is_ascii_hexdigit()),
        "invalid local key"
    );
    fs::write(
        root.join("manifest-url"),
        format!("{origin}/{key}/manifest.json\n"),
    )?;
    Ok(format!("/{key}"))
}

#[tokio::main(worker_threads = 3)]
async fn main() -> Result<()> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    const USAGE: &str = "Usage: CACHE_GIB=<GiB> stremio-season-cache DIRECTORY
  PORT    Local HTTP and DHT port (default 17741)
  ORIGIN  Client-facing URL (default http://127.0.0.1:<PORT>)";
    let mut args = env::args_os().skip(1);
    let path = args.next().context(USAGE)?;
    if path == "--help" || path == "-h" {
        println!("{USAGE}");
        return Ok(());
    }
    ensure!(args.next().is_none(), USAGE);
    let port = env::var("PORT")
        .unwrap_or_else(|_| "17741".into())
        .parse::<u16>()?;
    ensure!(port > 0, "invalid port");
    let origin = env::var("ORIGIN").unwrap_or_else(|_| format!("http://127.0.0.1:{port}"));
    let origin = origin.trim_end_matches('/');
    let parsed = reqwest::Url::parse(origin)?;
    ensure!(
        matches!(parsed.scheme(), "http" | "https")
            && parsed.host_str().is_some()
            && parsed.path() == "/"
            && parsed.query().is_none()
            && parsed.fragment().is_none()
            && parsed.username().is_empty()
            && parsed.password().is_none(),
        "ORIGIN must be an HTTP(S) origin"
    );
    let budget = env::var("CACHE_GIB")
        .context(USAGE)?
        .parse::<u64>()?
        .checked_mul(1 << 30)
        .context("cache size")?;
    ensure!(budget > 0, "CACHE_GIB must be positive");
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&path)?;
    let root = fs::canonicalize(path)?;
    ensure!(
        fs::metadata(&root)?.permissions().mode() & 0o077 == 0,
        "use a dedicated private cache directory (mode 0700)"
    );
    let directory = fs::File::open(&root)?;
    directory
        .try_lock()
        .context("cache directory is already in use")?;
    let socket = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    let prefix = access(&root, origin)?;
    let opts = SessionOptions {
        dht: Some(DhtSessionConfig {
            port: Some(port),
            persistence: None,
            ..Default::default()
        }),
        disable_trackers: true,
        disable_local_service_discovery: true,
        disable_upload: true,
        ipv4_only: true,
        peer_limit: Some(32),
        // Unreachable addresses must not occupy all peer slots during startup.
        connect: Some(ConnectionOptions {
            peer_opts: Some(PeerConnectionOptions {
                connect_timeout: Some(Duration::from_secs(3)),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let session = Session::new_with_opts(root.clone(), opts).await?;
    let app = Arc::new(App {
        cache: Cache::open(root, budget, session).await?,
        catalog: Catalog::new(budget)?,
        url: format!("{origin}{prefix}"),
    });
    axum::serve(socket, routes(&prefix, app)).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn seek_ranges() {
        for (s, r) in [
            ("bytes=5-", Some((5, 9))),
            ("bytes=9-20", Some((9, 9))),
            ("bytes=-3", Some((7, 9))),
            ("bytes=4-1", None),
            ("bytes=10-", None),
            ("bytes=0-1,4-5", None),
            ("bytes=-0", None),
        ] {
            assert_eq!(super::range(s, 10), r);
        }
    }
}

#[cfg(test)]
mod integration;
