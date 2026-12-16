use super::*;
use axum::body::to_bytes;
use cache::Source;
use librqbit::{
    AddTorrent, AddTorrentOptions, ListenerOptions, create_torrent, spawn_utils::BlockingSpawner,
};
use season::{Pack, Video};
use std::{os::unix::fs::MetadataExt, path::PathBuf, time::SystemTime};
const MIB: u64 = 1 << 20;
const SEASON: &str = "tt0000000:1";

fn isolated() -> SessionOptions {
    SessionOptions {
        dht: None,
        disable_trackers: true,
        disable_local_service_discovery: true,
        ipv4_only: true,
        ..Default::default()
    }
}

struct Fixture(PathBuf);

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

impl Fixture {
    fn new() -> Result<Self> {
        let root = env::temp_dir().join(format!(
            "season-test-{}-{}",
            std::process::id(),
            getrandom::u64().unwrap()
        ));
        fs::create_dir(&root)?;
        let dir = root.join("seed");
        fs::create_dir(&dir)?;
        for i in 0..4 {
            fs::write(dir.join(format!("{i}.mp4")), vec![i + 1; MIB as usize])?;
        }
        Ok(Self(root))
    }

    async fn torrent(&self, name: &'static str) -> Result<(Pack, Source)> {
        let torrent = create_torrent(
            &self.0.join("seed"),
            librqbit::CreateTorrentOptions {
                name: Some(name),
                piece_length: Some(65536),
                ..Default::default()
            },
            &BlockingSpawner::new(1),
        )
        .await?;
        let hash = torrent.info_hash().as_string();
        let meta = torrent.as_bytes()?.to_vec();
        let files = torrent
            .meta
            .info
            .data
            .validate()?
            .iter_file_details()
            .enumerate()
            .map(|(idx, f)| Video {
                idx,
                filename: f.filename.to_pathbuf().display().to_string(),
                length: f.len,
            })
            .collect();
        let pack = Pack {
            season: SEASON.into(),
            hash,
            quality: "1080p".into(),
            files,
        };
        Ok((
            pack,
            Source {
                meta,
                peers: vec![],
            },
        ))
    }

    fn files(&self, pack: &Pack, source: &Source) -> Result<PathBuf> {
        let dir = self.0.join(&pack.hash);
        fs::create_dir_all(dir.join("files"))?;
        fs::write(dir.join("metadata.torrent"), &source.meta)?;
        for v in &pack.files {
            fs::copy(
                self.0.join("seed").join(&v.filename),
                dir.join("files").join(&v.filename),
            )?;
        }
        Ok(dir)
    }

    async fn install(&self, name: &'static str, age: u64) -> Result<(Pack, PathBuf)> {
        let (pack, source) = self.torrent(name).await?;
        let dir = self.files(&pack, &source)?;
        let path = dir.join("selection.json");
        fs::write(&path, serde_json::to_vec(&[&pack])?)?;
        fs::File::open(&path)?.set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(age))?;
        Ok((pack, dir))
    }

    async fn app(&self) -> Result<Shared> {
        let budget = 4 * MIB;
        let session = Session::new_with_opts(
            self.0.clone(),
            SessionOptions {
                disable_upload: true,
                ..isolated()
            },
        )
        .await?;
        Ok(Arc::new(App {
            cache: Cache::open(self.0.clone(), budget, session).await?,
            catalog: Catalog::new(budget)?,
            url: "http://localhost".into(),
        }))
    }
}

fn headers(range: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(header::RANGE, range.parse().unwrap());
    headers
}

async fn get(app: &Shared, pack: &Pack, ep: usize, range: &str) -> Response {
    play(
        State(app.clone()),
        Path((pack.hash.clone(), format!("{}:{ep}", pack.season))),
        Method::GET,
        headers(range),
    )
    .await
    .unwrap()
}

async fn request(
    app: &Shared,
    pack: &Pack,
    source: Source,
    method: Method,
    range: &str,
    limit: Duration,
) -> Result<Response, StatusCode> {
    let target = app
        .cache
        .prepare(pack.clone(), 0, async { Ok(source) })
        .await
        .map_err(|e| failure(app, &pack.hash, e))?;
    respond(app.clone(), target, method, &headers(range), limit).await
}

#[tokio::test]
async fn cold_start_retries_once_at_the_selected_resolution() -> Result<()> {
    let fixture = Fixture::new()?;
    let (backup, _) = fixture.install("backup", 1).await?;
    let (dead, _) = fixture.torrent("dead").await?;
    let (mut ultra, _) = fixture.torrent("ultra").await?;
    ultra.quality = "4K".into();
    let (bad, _) = fixture.torrent("failed").await?;
    let mut app = fixture.app().await?;
    app.catalog.failed(&bad.hash);
    app.catalog
        .seed(SEASON, vec![dead.clone(), ultra, bad, backup.clone()]);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}/key", listener.local_addr()?);
    Arc::get_mut(&mut app).unwrap().url = base.clone();
    let server = tokio::spawn(axum::serve(listener, routes("/key", app.clone())).into_future());
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()?;
    let url = format!("{base}/play/{}/{SEASON}:1", dead.hash);
    let res = client
        .get(&url)
        .header(header::RANGE, "bytes=0-31")
        .send()
        .await?;
    assert_eq!(res.status(), 206);
    assert_eq!(
        res.headers()[header::CONTENT_RANGE],
        format!("bytes 0-31/{MIB}")
    );
    assert_eq!(res.url().as_str(), url);
    app.catalog.seed(SEASON, vec![]);
    let data = res.bytes().await?;
    assert_eq!(data.len(), 32);
    let seek = client
        .get(&url)
        .header(header::RANGE, "bytes=4096-4127")
        .send()
        .await?;
    assert_eq!(
        seek.headers()[header::CONTENT_RANGE],
        format!("bytes 4096-4127/{MIB}")
    );
    assert_eq!(seek.bytes().await?, data);
    assert!(!fixture.0.join(&dead.hash).exists());

    // No peers in this session. A second failed release must stop the retry.
    let (another, _) = fixture.torrent("another").await?;
    let (other, _) = fixture.torrent("other").await?;
    let url = format!("{base}/play/{}/{SEASON}:1", other.hash);
    app.catalog
        .seed(SEASON, vec![other, another.clone(), backup]);
    let res = client.get(&url).send().await?;
    assert_eq!(res.status(), 502);
    assert_eq!(res.url().as_str(), url);
    // A third, healthy choice must remain untouched until another request.
    assert!(app.catalog.alternative(&[another], "1080p", 0).is_none());
    for req in [
        client.head(&url),
        client.get(&url).header(header::RANGE, "bytes=100-"),
        client.get(&url).header(header::RANGE, "bytes=-5"),
        client.get(&url).header(header::IF_RANGE, "etag"),
    ] {
        let res = req.send().await?;
        assert_eq!(res.status(), 502);
        assert_eq!(res.url().as_str(), url);
    }
    server.abort();
    Ok(())
}

#[tokio::test]
async fn health_check_does_not_need_the_addon_key() -> Result<()> {
    let fixture = Fixture::new()?;
    let router = routes("/key", fixture.app().await?);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(axum::serve(listener, router).into_future());
    let client = reqwest::Client::builder().no_proxy().build()?;
    for (path, expected) in [
        ("/health", StatusCode::NO_CONTENT),
        ("/manifest.json", StatusCode::NOT_FOUND),
        ("/key/manifest.json", StatusCode::OK),
    ] {
        let response = client.get(format!("http://{addr}{path}")).send().await?;
        assert_eq!(response.status(), expected, "{path}");
    }
    server.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_byte_selects_season_and_shared_torrent_resumes_offline() -> Result<()> {
    let fixture = Fixture::new()?;
    let dir = fixture.0.join("seed");
    let seed = Session::new_with_opts(
        dir.clone(),
        SessionOptions {
            listen: Some(ListenerOptions {
                listen_addr: "127.0.0.1:0".parse()?,
                ipv4_only: true,
                ..Default::default()
            }),
            ..isolated()
        },
    )
    .await?;
    let (mut pack, mut source) = fixture.torrent("first").await?;
    let mut next = pack.clone();
    next.season = "tt0000000:2".into();
    next.files = pack.files.split_off(2);
    let seeded = seed
        .add_torrent(
            AddTorrent::from_bytes(source.meta.clone()),
            Some(AddTorrentOptions {
                output_folder: Some(dir.display().to_string()),
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .unwrap();
    seeded.wait_until_initialized().await?;
    assert!(seeded.stats().finished);
    source.peers.push(seed.listen_addr().unwrap());
    let app = fixture.app().await?;
    let response = request(&app, &pack, source, Method::GET, "bytes=0-0", STALL)
        .await
        .unwrap();
    assert_eq!(response.status(), 206);
    assert_eq!(to_bytes(response.into_body(), 1).await?.len(), 1);
    let held = app.cache.get(&pack.hash, SEASON, 0).unwrap();
    assert_eq!(held.handle.only_files().unwrap().len(), 2);
    // Finish both episodes without issuing any further GET for this season.
    tokio::time::timeout(STALL, held.handle.wait_until_completed()).await??;
    let source = app.cache.source(&next.hash).await.unwrap();
    let response = request(&app, &next, source, Method::GET, "bytes=101-101", STALL)
        .await
        .unwrap();
    drop(response);
    assert_eq!(
        app.cache
            .get(&next.hash, &next.season, 0)
            .unwrap()
            .handle
            .id(),
        held.handle.id()
    );
    tokio::time::timeout(STALL, held.handle.wait_until_completed()).await??;
    assert_eq!(held.handle.only_files().unwrap().len(), 4);
    drop(held);
    app.cache.stop().await;
    drop(app);
    seed.stop().await;
    let app = fixture.app().await?;
    let data = to_bytes(get(&app, &next, 2, "bytes=0-").await.into_body(), 2 << 20).await?;
    assert_eq!(data, fs::read(dir.join(&next.files[1].filename))?);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restore_ignores_corruption_and_reconciles_budget_before_playback() -> Result<()> {
    let fixture = Fixture::new()?;
    let (_, old) = fixture.install("old", 1).await?;
    let (pack, new) = fixture.install("new", 2).await?;
    let (_, broken) = fixture.install("broken", 3).await?;
    fs::write(broken.join("selection.json"), "[")?;
    let (_, missing) = fixture.install("missing", 4).await?;
    fs::remove_file(missing.join("metadata.torrent"))?;
    let app = fixture.app().await?;
    assert!(!old.exists());
    assert!(broken.exists() && missing.exists() && new.exists());
    assert_eq!(app.cache.cached(SEASON).len(), 1);
    assert_eq!(get(&app, &pack, 1, "bytes=0-0").await.status(), 206);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seeks_skip_metadata_and_admission() -> Result<()> {
    let fixture = Fixture::new()?;
    let (pack, dir) = fixture.install("first", 1).await?;
    let app = fixture.app().await?;
    let path = dir.join("selection.json");
    let inode = fs::metadata(&path)?.ino();
    fs::remove_file(dir.join("metadata.torrent"))?;
    fs::create_dir(dir.join("selection.tmp"))?;
    for (n, range) in [(1, "bytes=0-0"), (2, "bytes=7-7"), (1, "bytes=-1")] {
        let res = get(&app, &pack, n, range).await;
        assert_eq!(res.status(), 206);
        assert_eq!(to_bytes(res.into_body(), 1).await?.len(), 1);
    }
    assert_eq!(inode, fs::metadata(path)?.ino());
    let hit = app
        .cache
        .prepare(pack, 0, async { panic!("duplicate metadata fetch") })
        .await
        .unwrap();
    assert!(matches!(hit, Target::Cached(_)));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn head_bad_range_and_invalid_listing_never_admit() -> Result<()> {
    let fixture = Fixture::new()?;
    let app = fixture.app().await?;
    for (method, range, status) in [
        (Method::HEAD, "bytes=0-0", 206),
        (Method::GET, "bytes=9999999-", 416),
    ] {
        let (pack, source) = fixture.torrent("first").await?;
        let res = request(&app, &pack, source, method, range, STALL)
            .await
            .unwrap();
        assert_eq!(res.status(), status);
        assert!(!fixture.0.join(&pack.hash).exists());
        assert!(app.cache.cached(SEASON).is_empty());
    }
    let (mut pack, source) = fixture.torrent("first").await?;
    pack.files[1].idx = pack.files[0].idx;
    assert_eq!(
        request(&app, &pack, source, Method::GET, "bytes=0-0", STALL)
            .await
            .unwrap_err(),
        502
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dead_peer_and_failed_persistence_spare_healthy_release() -> Result<()> {
    let fixture = Fixture::new()?;
    let (pack, old) = fixture.install("old", 1).await?;
    let app = fixture.app().await?;
    let (dead, source) = fixture.torrent("dead").await?;
    let req = request(
        &app,
        &dead,
        source,
        Method::GET,
        "bytes=0-0",
        Duration::from_millis(450),
    );
    let read = async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let hit = app.cache.get(&pack.hash, SEASON, 0).unwrap();
        let data = hit.read(0, 1, STALL).await.unwrap();
        assert_eq!(to_bytes(Body::from_stream(data), 1).await.unwrap().len(), 1);
    };
    let (err, ()) = tokio::join!(req, read);
    assert_eq!(err.unwrap_err(), 504);
    assert!(old.exists());
    assert!(!fixture.0.join(&dead.hash).exists());
    let (other, source) = fixture.torrent("other").await?;
    let new = fixture.files(&other, &source)?;
    fs::create_dir(new.join("selection.tmp"))?;
    assert_eq!(
        request(&app, &other, source, Method::GET, "bytes=0-0", STALL)
            .await
            .unwrap_err(),
        500
    );
    assert!(old.exists() && !new.join("selection.json").exists());
    assert_eq!(get(&app, &pack, 1, "bytes=0-0").await.status(), 206);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn active_body_blocks_eviction_until_drop() -> Result<()> {
    let fixture = Fixture::new()?;
    let (pack, old) = fixture.install("old", 1).await?;
    let app = fixture.app().await?;
    let stream = app
        .cache
        .get(&pack.hash, SEASON, 0)
        .unwrap()
        .read(0, MIB, STALL)
        .await
        .unwrap();
    let (other, source) = fixture.torrent("other").await?;
    let new = fixture.files(&other, &source)?;
    assert_eq!(
        request(&app, &other, source, Method::GET, "bytes=0-0", STALL)
            .await
            .unwrap_err(),
        507
    );
    assert!(old.exists());
    drop(stream);
    let (_, source) = fixture.torrent("other").await?;
    assert_eq!(
        request(&app, &other, source, Method::GET, "bytes=0-0", STALL)
            .await
            .unwrap()
            .status(),
        206
    );
    assert!(!old.exists() && new.join("selection.json").is_file());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stall_after_headers_ends_body_and_releases_reader() -> Result<()> {
    let fixture = Fixture::new()?;
    let (pack, dir) = fixture.install("partial", 1).await?;
    let path = dir.join("files").join(&pack.files[0].filename);
    fs::OpenOptions::new()
        .write(true)
        .open(path)?
        .set_len(65536)?;
    let app = fixture.app().await?;
    let hit = app.cache.get(&pack.hash, SEASON, 0).unwrap();
    hit.handle.wait_until_initialized().await?;
    let mut data = hit.read(0, MIB, Duration::from_millis(300)).await.unwrap();
    use futures_util::StreamExt;
    assert_eq!(data.next().await.unwrap()?.len(), 65536);
    let next = tokio::time::timeout(Duration::from_secs(2), data.next()).await?;
    assert_eq!(
        next.unwrap().unwrap_err().kind(),
        std::io::ErrorKind::TimedOut
    );
    drop(data);
    let (other, source) = fixture.torrent("other").await?;
    fixture.files(&other, &source)?;
    assert_eq!(
        request(&app, &other, source, Method::GET, "bytes=0-0", STALL)
            .await
            .unwrap()
            .status(),
        206
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simultaneous_requests_share_one_admission() -> Result<()> {
    let fixture = Fixture::new()?;
    let (pack, source) = fixture.torrent("first").await?;
    let dir = fixture.files(&pack, &source)?;
    let app = fixture.app().await?;
    let first = app
        .cache
        .prepare(pack.clone(), 0, async { Ok(source) })
        .await
        .unwrap();
    let another = app
        .cache
        .prepare(pack.clone(), 1, async { panic!("duplicate fetch") });
    let range = headers("bytes=7-7");
    let play = respond(app.clone(), first, Method::GET, &range, STALL);
    let (one, two) = tokio::join!(play, another);
    assert_eq!(one.unwrap().status(), 206);
    assert!(matches!(two.unwrap(), Target::Cached(_)));
    let saved: Vec<Pack> = serde_json::from_slice(&fs::read(dir.join("selection.json"))?)?;
    assert_eq!(saved.len(), 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timed_out_seek_keeps_priority_when_a_peer_returns() -> Result<()> {
    let fixture = Fixture::new()?;
    let (pack, dir) = fixture.install("partial", 1).await?;
    for v in &pack.files {
        fs::File::create(dir.join("files").join(&v.filename))?;
    }
    let session = Session::new_with_opts(
        fixture.0.clone(),
        SessionOptions {
            listen: Some(ListenerOptions {
                listen_addr: "127.0.0.1:0".parse()?,
                ipv4_only: true,
                ..Default::default()
            }),
            disable_upload: true,
            ..isolated()
        },
    )
    .await?;
    let addr = session.listen_addr().unwrap();
    let cache = Cache::open(fixture.0.clone(), 4 * MIB, session.clone()).await?;
    let ep = pack
        .files
        .iter()
        .position(|v| v.filename == "3.mp4")
        .unwrap();
    let hit = cache.get(&pack.hash, SEASON, ep).unwrap();
    hit.handle.wait_until_initialized().await?;
    let h = hit.handle.clone();
    // Let the first piece arrive alone so ordinary season order cannot mask a lost seek.
    session
        .ratelimits
        .set_download_bps(std::num::NonZeroU32::new(65536));
    assert!(matches!(
        hit.read(MIB / 2, 1, Duration::from_millis(50)).await,
        Err(cache::Failure::Timeout)
    ));
    // The player has already gone away when the only seeder connects.
    let seed = Session::new_with_opts(fixture.0.join("seed"), isolated()).await?;
    let seeded = seed
        .add_torrent(
            AddTorrent::from_bytes(fs::read(dir.join("metadata.torrent"))?),
            Some(AddTorrentOptions {
                output_folder: Some(fixture.0.join("seed").display().to_string()),
                overwrite: true,
                initial_peers: Some(vec![addr]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .unwrap();
    seeded.wait_until_initialized().await?;
    assert!(seeded.stats().finished);
    tokio::time::timeout(Duration::from_secs(8), async {
        while h.stats().progress_bytes == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert!(h.stats().file_progress[pack.files[ep].idx] > 0);
    let mut retry = cache
        .get(&pack.hash, SEASON, ep)
        .unwrap()
        .read(MIB / 2, 1, Duration::from_millis(150))
        .await
        .unwrap();
    assert_eq!(retry.try_next().await?.unwrap()[0], 4);
    seed.stop().await;
    cache.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_releases_leave_room_for_other_readers() -> Result<()> {
    let fixture = Fixture::new()?;
    let (a, first) = fixture.install("first", 1).await?;
    let (b, second) = fixture.install("second", 2).await?;
    for (pack, dir) in [(&a, first), (&b, second)] {
        fs::File::create(dir.join("files").join(&pack.files[0].filename))?;
    }
    let session = Session::new_with_opts(
        fixture.0.clone(),
        SessionOptions {
            runtime_worker_threads: Some(2),
            ..isolated()
        },
    )
    .await?;
    let cache = Cache::open(fixture.0.clone(), 8 * MIB, session).await?;
    for pack in [&a, &b] {
        let hit = cache.get(&pack.hash, SEASON, 0).unwrap();
        hit.handle.wait_until_initialized().await?;
        assert!(matches!(
            hit.read(0, 1, Duration::from_millis(50)).await,
            Err(cache::Failure::Timeout)
        ));
    }
    let hit = cache.get(&a.hash, SEASON, 1).unwrap();
    let mut local = hit.read(0, 1, Duration::from_secs(1)).await.unwrap();
    assert_eq!(local.try_next().await?.unwrap().len(), 1);
    Ok(())
}
