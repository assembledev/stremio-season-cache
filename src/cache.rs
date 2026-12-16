use crate::season::{Pack, Video, episode, valid_hash};
use anyhow::{Context, Result, ensure};
use axum::body::Bytes;
use futures_util::{StreamExt, stream, stream::BoxStream};
use librqbit::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, ManagedTorrent, Session, torrent_from_bytes,
};
use std::{
    collections::{HashMap, HashSet},
    fs,
    io::{self, SeekFrom},
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};
use tokio::{
    fs as disk,
    io::{AsyncReadExt, AsyncSeekExt},
    sync::{Mutex as Gate, OwnedMutexGuard},
    time::timeout,
};
use tokio_util::io::ReaderStream;

pub const STALL: Duration = Duration::from_secs(20);
const METADATA: Duration = Duration::from_secs(30);
type Media = BoxStream<'static, io::Result<Bytes>>;
type Evicted = (String, Release, OwnedMutexGuard<()>);

#[derive(Debug, PartialEq, Eq)]
pub enum Failure {
    Busy,
    Full,
    TooLarge,
    Unavailable,
    Timeout,
    Storage,
    Missing,
}

impl From<io::Error> for Failure {
    fn from(_: io::Error) -> Self {
        Self::Storage
    }
}

pub struct Source {
    pub meta: Vec<u8>,
    pub peers: Vec<SocketAddr>,
}

// A single torrent may contain multiple seasons. Keep one handle, reservation
// and directory per info hash, even if the viewer selected them separately.
struct Release {
    packs: Vec<Pack>,
    handle: Arc<ManagedTorrent>,
    reserved: u64,
    last_play: SystemTime,
    persisted: SystemTime,
}

// One gate per info hash. Only changes to the selection take the gate.
// A response holds a reference until its body is consumed or dropped.
#[derive(Default)]
struct Slot {
    gate: Arc<Gate<()>>,
    release: Option<Release>,
    aliases: Vec<(String, String)>,
}

impl Slot {
    fn busy(&self) -> bool {
        Arc::strong_count(&self.gate) > 1
    }
}

type Slots = HashMap<String, Slot>;

fn selected<'a>(slots: &'a Slots, hash: &str, season: &str) -> Option<(&'a String, &'a Slot)> {
    slots
        .get_key_value(hash)
        .filter(|(_, s)| {
            s.release
                .as_ref()
                .is_some_and(|r| r.packs.iter().any(|p| p.season == season))
        })
        .or_else(|| {
            slots
                .iter()
                .find(|(_, s)| s.aliases.iter().any(|(h, id)| h == hash && id == season))
        })
}

enum Start {
    Fresh,
    AdditionalSeason,
    Cached,
}

pub struct Playback {
    pub video: Video,
    pub handle: Arc<ManagedTorrent>,
    lease: Arc<Gate<()>>,
    start: Start,
    pending: Arc<Pending>,
}

pub struct Admission {
    pub video: Video,
    packs: Vec<Pack>,
    source: Source,
    reserved: u64,
    _guard: OwnedMutexGuard<()>,
}

pub enum Target {
    Cached(Playback),
    New(Box<Admission>),
}

impl Target {
    pub fn hash(&self) -> String {
        match self {
            Self::Cached(hit) => hit.handle.info_hash().as_string(),
            Self::New(plan) => plan.packs[0].hash.clone(),
        }
    }

    pub fn video(&self) -> &Video {
        match self {
            Self::Cached(c) => &c.video,
            Self::New(n) => &n.video,
        }
    }
}

pub struct Cache {
    root: PathBuf,
    budget: u64,
    session: Arc<Session>,
    slots: Mutex<Slots>,
    pending: Arc<Pending>,
}

fn indices(packs: &[Pack]) -> HashSet<usize> {
    packs
        .iter()
        .flat_map(|p| p.files.iter().map(|f| f.idx))
        .collect()
}

// Resolve every file against the torrent before admitting a release. Reserving
// entire intersecting pieces also pays for boundary data from unselected files.
fn verify(hash: &str, meta: &[u8], packs: &mut [Pack]) -> Result<u64> {
    let parsed = torrent_from_bytes(meta)?;
    ensure!(
        valid_hash(hash) && parsed.info_hash.as_string() == hash,
        "wrong torrent"
    );
    let info = parsed.info.data.validate()?;
    let files = info.iter_file_details_ext().collect::<Vec<_>>();
    ensure!(
        files.len() <= 4096 && !packs.is_empty(),
        "invalid file count"
    );
    let mut ranges = Vec::new();
    let mut used = HashSet::new();
    let mut seasons = HashSet::new();
    for pack in packs {
        ensure!(
            pack.hash == hash
                && (2..=64).contains(&pack.files.len())
                && matches!(pack.quality.as_str(), "4K" | "1080p")
                && episode(&format!("{}:1", pack.season)).is_some()
                && seasons.insert(pack.season.clone()),
            "invalid mapping"
        );
        for video in &mut pack.files {
            let f = files.get(video.idx).context("index outside torrent")?;
            let attrs = f.details.attrs();
            ensure!(
                used.insert(video.idx)
                    && !attrs.padding
                    && !attrs.symlink
                    && f.details.len > 0
                    && f.details.filename.to_pathbuf().file_name()
                        == Some(std::ffi::OsStr::new(&video.filename))
                    && mime_guess::from_path(&video.filename)
                        .first_raw()
                        .is_some_and(|s| s.starts_with("video/")),
                "torrent does not match listing"
            );
            video.length = f.details.len;
            ranges.push(f.pieces.clone());
        }
    }
    ranges.sort_unstable_by_key(|r| r.start);
    let mut end = 0;
    let mut count = 0u64;
    for r in ranges {
        count += u64::from(r.end.saturating_sub(end.max(r.start)));
        end = end.max(r.end);
    }
    Ok(count * u64::from(info.lengths().default_piece_length()))
}

fn idle(last: SystemTime, busy: bool) -> bool {
    !busy && last.elapsed().unwrap_or_default() >= Duration::from_secs(300)
}

fn victims<'a>(
    budget: u64,
    need: u64,
    others: impl Iterator<Item = (&'a String, u64, SystemTime, bool)>,
) -> Result<Vec<String>> {
    ensure!(need <= budget, "season exceeds quota");
    let mut total = need;
    let mut candidates = Vec::new();
    for (hash, size, last, busy) in others {
        total = total.checked_add(size).context("quota overflow")?;
        if idle(last, busy) {
            candidates.push((last, hash, size));
        }
    }
    candidates.sort_unstable();
    let mut remove = Vec::new();
    for (_, hash, size) in candidates {
        if total <= budget {
            break;
        }
        remove.push(hash.clone());
        total -= size;
    }
    // Choose the entire eviction set first. A blocked request deletes nothing.
    ensure!(total <= budget, "insufficient idle space");
    Ok(remove)
}

// Keep the same read pending. Restarting it would lose the piece priority.
async fn first_bytes<T>(
    read: impl Future<Output = Result<T, Failure>>,
    limit: Duration,
    receiving: impl FnOnce() -> bool,
) -> Result<T, Failure> {
    tokio::pin!(read);
    match timeout(limit, &mut read).await {
        Ok(result) => result,
        Err(_) if receiving() => timeout(limit, read).await.map_err(|_| Failure::Timeout)?,
        Err(_) => Err(Failure::Timeout),
    }
}

// rqbit gives priority only to live readers. Keep the latest stalled read
// until its first chunk arrives. Each reader holds a shared I/O permit,
// so the entire cache gets one such waiter, without an eviction lease.
#[derive(Default)]
struct Pending(Mutex<Option<(usize, tokio::task::JoinSet<()>)>>);

impl Pending {
    fn finish(&self, id: usize, read: impl Future + Send + 'static) {
        let mut task = tokio::task::JoinSet::new();
        task.spawn(async move {
            let _ = read.await;
        });
        *self.0.lock().unwrap() = Some((id, task));
    }

    fn cancel(&self, id: usize) {
        self.0.lock().unwrap().take_if(|(owner, _)| *owner == id);
    }
}

impl Playback {
    pub async fn read(self, start: u64, count: u64, limit: Duration) -> Result<Media, Failure> {
        // A successful HTTP status means there really is data at the requested offset.
        let id = self.handle.id();
        let handle = self.handle.clone();
        let mut read = Box::pin(async move {
            let mut file = handle
                .stream(self.video.idx)
                .await
                .map_err(|_| Failure::Unavailable)?;
            file.seek(SeekFrom::Start(start)).await?;
            let mut chunks = ReaderStream::with_capacity(file.take(count), 64 * 1024);
            let first = chunks.next().await.ok_or(Failure::Unavailable)??;
            Ok::<_, Failure>((first, chunks))
        });
        // A fresh torrent has no background selection yet. Its payload can
        // only come from the requested stream, even before a piece verifies.
        let result = first_bytes(&mut read, limit, || {
            matches!(self.start, Start::Fresh)
                && self
                    .handle
                    .live()
                    .is_some_and(|live| live.stats_snapshot().fetched_bytes > 0)
        })
        .await;
        if matches!(result, Err(Failure::Timeout)) && matches!(self.start, Start::Cached) {
            self.pending.finish(id, read);
        }
        let (first, chunks) = result?;
        let lease = self.lease;
        let rest = stream::try_unfold((chunks, self.pending), move |(mut chunks, pending)| {
            let _keep_alive = &lease;
            async move {
                match timeout(limit, chunks.next()).await {
                    Ok(Some(chunk)) => Ok(Some((chunk?, (chunks, pending)))),
                    Ok(None) => Ok(None),
                    Err(_) => {
                        pending.finish(id, async move { chunks.next().await });
                        Err(io::Error::from(io::ErrorKind::TimedOut))
                    }
                }
            }
        });
        Ok(stream::once(async { Ok(first) }).chain(rest).boxed())
    }
}

fn eviction_plan(
    slots: &Slots,
    hash: &str,
    budget: u64,
    need: u64,
) -> Result<Vec<String>, Failure> {
    victims(
        budget,
        need,
        slots
            .iter()
            .filter(|(k, _)| *k != hash)
            .filter_map(|(k, s)| {
                let r = s.release.as_ref()?;
                Some((k, r.reserved, r.last_play, s.busy()))
            }),
    )
    .map_err(|_| Failure::Full)
}

async fn save(dir: &Path, packs: &[Pack]) -> Result<(), Failure> {
    let bytes = serde_json::to_vec(packs).map_err(|_| Failure::Storage)?;
    disk::write(dir.join("selection.tmp"), bytes).await?;
    disk::rename(dir.join("selection.tmp"), dir.join("selection.json")).await?;
    Ok(())
}

impl Cache {
    #[cfg(test)]
    pub async fn stop(&self) {
        self.session.stop().await;
    }
    pub async fn open(root: PathBuf, budget: u64, session: Arc<Session>) -> Result<Self> {
        let cache = Self {
            root,
            budget,
            session,
            slots: Mutex::default(),
            pending: Default::default(),
        };
        let mut entries = Vec::new();
        for entry in fs::read_dir(&cache.root)? {
            let entry = entry?;
            let hash = entry.file_name().to_string_lossy().into_owned();
            if !valid_hash(&hash) || !entry.file_type()?.is_dir() {
                continue;
            }
            let path = entry.path().join("selection.json");
            match fs::metadata(path).and_then(|m| m.modified()) {
                Ok(last) => entries.push((last, hash)),
                Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                Err(_) => eprintln!("Skipping unreadable cache entry {hash}"),
            }
        }
        // Reconcile a reduced budget before starting downloads, newest first.
        entries.sort_unstable();
        let mut remaining = budget;
        for (last_play, hash) in entries.into_iter().rev() {
            match cache.restore(&hash, last_play, remaining).await {
                Ok(Some(release)) => {
                    remaining -= release.reserved;
                    cache.slots.lock().unwrap().entry(hash).or_default().release = Some(release);
                }
                Ok(None) => eprintln!("Removed cache entry {hash} to fit budget"),
                Err(_) => eprintln!("Skipping damaged or unavailable cache entry {hash}"),
            }
        }
        Ok(cache)
    }

    async fn restore(
        &self,
        hash: &str,
        last_play: SystemTime,
        remaining: u64,
    ) -> Result<Option<Release>> {
        let dir = self.root.join(hash);
        let mut packs: Vec<Pack> =
            serde_json::from_slice(&disk::read(dir.join("selection.json")).await?)?;
        let meta = disk::read(dir.join("metadata.torrent")).await?;
        let reserved = verify(hash, &meta, &mut packs)?;
        if reserved > remaining {
            disk::remove_dir_all(dir).await?;
            return Ok(None);
        }
        let handle = self
            .start(
                &dir,
                Source {
                    meta,
                    peers: Vec::new(),
                },
                &packs,
            )
            .await?;
        Ok(Some(Release {
            packs,
            handle,
            reserved,
            last_play,
            persisted: last_play,
        }))
    }

    async fn start(
        &self,
        dir: &Path,
        source: Source,
        packs: &[Pack],
    ) -> Result<Arc<ManagedTorrent>> {
        let opts = AddTorrentOptions {
            only_files: Some(indices(packs).into_iter().collect()),
            initial_peers: Some(source.peers),
            output_folder: Some(dir.join("files").display().to_string()),
            overwrite: true,
            ..Default::default()
        };
        self.session
            .add_torrent(AddTorrent::from_bytes(source.meta), Some(opts))
            .await?
            .into_handle()
            .context("torrent unavailable")
    }

    pub fn cached(&self, season: &str) -> Vec<(Pack, Vec<u64>)> {
        let local: Vec<_> = self
            .slots
            .lock()
            .unwrap()
            .values()
            .filter_map(|s| {
                let r = s.release.as_ref()?;
                let pack = r.packs.iter().find(|p| p.season == season)?;
                Some((pack.clone(), r.handle.clone()))
            })
            .collect();
        local
            .into_iter()
            .map(|(p, h)| (p, h.stats().file_progress))
            .collect()
    }

    // mpv seeks on the original URL, even after an HTTP redirect. Keep the
    // binding on the winning release so eviction also removes it.
    pub fn bind(&self, requested: &str, season: &str, actual: &str) -> Result<(), Failure> {
        let mut slots = self.slots.lock().unwrap();
        if let Some((hash, _)) = selected(&slots, requested, season) {
            return if hash == actual {
                Ok(())
            } else {
                Err(Failure::Busy)
            };
        }
        let (hash, _) = selected(&slots, actual, season).ok_or(Failure::Busy)?;
        let hash = hash.to_owned();
        slots
            .get_mut(&hash)
            .unwrap()
            .aliases
            .push((requested.into(), season.into()));
        Ok(())
    }

    // Seeks need just the in-memory file mapping and a lease on the handle.
    pub fn get(&self, hash: &str, season: &str, ep: usize) -> Option<Playback> {
        let slots = self.slots.lock().unwrap();
        let (_, slot) = selected(&slots, hash, season)?;
        let r = slot.release.as_ref()?;
        let pack = r.packs.iter().find(|p| p.season == season)?;
        Some(Playback {
            video: pack.files.get(ep)?.clone(),
            handle: r.handle.clone(),
            lease: slot.gate.clone(),
            start: Start::Cached,
            pending: self.pending.clone(),
        })
    }

    pub fn played(&self, hash: &str) {
        let mut slots = self.slots.lock().unwrap();
        let Some(r) = slots.get_mut(hash).and_then(|s| s.release.as_mut()) else {
            return;
        };
        let now = SystemTime::now();
        let persist =
            now.duration_since(r.persisted).unwrap_or_default() >= Duration::from_secs(60);
        r.last_play = now;
        if persist {
            r.persisted = now;
            let path = self.root.join(hash).join("selection.json");
            tokio::task::spawn_blocking(move || {
                if fs::File::open(path)
                    .and_then(|f| f.set_modified(now))
                    .is_err()
                {
                    eprintln!("Could not update cache access time");
                }
            });
        }
    }

    pub async fn source(&self, hash: &str) -> Result<Source, Failure> {
        let known = self
            .slots
            .lock()
            .unwrap()
            .get(hash)
            .is_some_and(|s| s.release.is_some());
        if known {
            return Ok(Source {
                meta: disk::read(self.root.join(hash).join("metadata.torrent")).await?,
                peers: vec![],
            });
        }
        let request = self.session.add_torrent(
            AddTorrent::from_url(hash),
            Some(AddTorrentOptions {
                list_only: true,
                ..Default::default()
            }),
        );
        let AddTorrentResponse::ListOnly(result) = timeout(METADATA, request)
            .await
            .map_err(|_| Failure::Timeout)?
            .map_err(|_| Failure::Unavailable)?
        else {
            return Err(Failure::Unavailable);
        };
        Ok(Source {
            meta: result.torrent_bytes.to_vec(),
            peers: result.seen_peers,
        })
    }

    pub async fn prepare(
        &self,
        pack: Pack,
        ep: usize,
        source: impl Future<Output = Result<Source, Failure>>,
    ) -> Result<Target, Failure> {
        let hash = pack.hash.clone();
        let gate = {
            let mut slots = self.slots.lock().unwrap();
            slots.retain(|_, s| s.release.is_some() || s.busy());
            slots.entry(hash.clone()).or_default().gate.clone()
        };
        let guard = timeout(METADATA + 2 * STALL, gate.lock_owned())
            .await
            .map_err(|_| Failure::Busy)?;
        // An overlapping range request may have finished admission meanwhile.
        if let Some(hit) = self.get(&hash, &pack.season, ep) {
            return Ok(Target::Cached(hit));
        }
        let source = source.await?;
        let mut packs = self.slots.lock().unwrap()[&hash]
            .release
            .as_ref()
            .map(|r| r.packs.clone())
            .unwrap_or_default();
        packs.push(pack);
        let reserved = verify(&hash, &source.meta, &mut packs).map_err(|_| Failure::Unavailable)?;
        if reserved > self.budget {
            return Err(Failure::TooLarge);
        }
        let video = packs
            .last()
            .unwrap()
            .files
            .get(ep)
            .ok_or(Failure::Missing)?
            .clone();
        Ok(Target::New(Box::new(Admission {
            video,
            packs,
            reserved,
            source,
            _guard: guard,
        })))
    }

    pub async fn admit(
        &self,
        plan: Admission,
        start: u64,
        count: u64,
        limit: Duration,
    ) -> Result<Media, Failure> {
        let Admission {
            video,
            packs,
            source,
            reserved,
            _guard,
        } = plan;
        let hash = &packs[0].hash;
        let dir = self.root.join(hash);
        let (existing, lease) = {
            let slots = self.slots.lock().unwrap();
            eviction_plan(&slots, hash, self.budget, reserved)?;
            let slot = &slots[hash];
            (
                slot.release.as_ref().map(|r| r.handle.clone()),
                slot.gate.clone(),
            )
        };

        // A stream prioritizes its own pieces even with no background files selected.
        let fresh = existing.is_none();
        let new_dir = fresh && !disk::try_exists(&dir).await?;
        let handle = match existing {
            Some(h) => h,
            None => {
                if new_dir {
                    disk::create_dir(&dir).await?;
                } else if !disk::symlink_metadata(&dir).await?.is_dir() {
                    return Err(Failure::Storage);
                }
                let start = async {
                    disk::write(dir.join("metadata.torrent"), &source.meta).await?;
                    self.start(&dir, source, &[])
                        .await
                        .map_err(|_| Failure::Storage)
                }
                .await;
                if new_dir && start.is_err() {
                    let _ = disk::remove_dir_all(&dir).await;
                }
                start?
            }
        };
        let playback = Playback {
            pending: self.pending.clone(),
            handle: handle.clone(),
            lease,
            video,
            start: if fresh {
                Start::Fresh
            } else {
                Start::AdditionalSeason
            },
        };
        let result = async {
            let body = playback.read(start, count, limit).await?;
            self.session
                .update_only_files(&handle, &indices(&packs))
                .await
                .map_err(|_| Failure::Storage)?;
            save(&dir, &packs).await?;
            let old = match self.commit(hash, reserved, &packs, &handle) {
                Ok(old) => old,
                Err(e) => {
                    // A reader may have pinned a victim while this stream was starting.
                    if fresh {
                        disk::remove_file(dir.join("selection.json")).await?;
                    } else {
                        save(&dir, &packs[..packs.len() - 1]).await?;
                    }
                    return Err(e);
                }
            };
            for (key, release, _lease) in old {
                self.pending.cancel(release.handle.id());
                if self
                    .session
                    .delete(release.handle.id().into(), false)
                    .await
                    .is_err()
                    || disk::remove_dir_all(self.root.join(&key)).await.is_err()
                {
                    eprintln!("Could not remove evicted cache entry {key}");
                }
            }
            Ok(body)
        }
        .await;
        if result.is_err() {
            if fresh {
                let _ = self.session.delete(handle.id().into(), false).await;
                if new_dir {
                    let _ = disk::remove_dir_all(&dir).await;
                }
            } else {
                let previous = indices(&packs[..packs.len() - 1]);
                if self
                    .session
                    .update_only_files(&handle, &previous)
                    .await
                    .is_err()
                {
                    eprintln!("Could not revert failed selection for {hash}");
                }
            }
        }
        result
    }

    // Recheck the budget and reader leases now that the first bytes are available.
    fn commit(
        &self,
        hash: &str,
        reserved: u64,
        packs: &[Pack],
        handle: &Arc<ManagedTorrent>,
    ) -> Result<Vec<Evicted>, Failure> {
        let mut slots = self.slots.lock().unwrap();
        if selected(&slots, hash, &packs.last().unwrap().season).is_some() {
            return Err(Failure::Busy);
        }
        let remove = eviction_plan(&slots, hash, self.budget, reserved)?;
        let now = SystemTime::now();
        slots.get_mut(hash).unwrap().release = Some(Release {
            packs: packs.to_vec(),
            handle: handle.clone(),
            reserved,
            last_play: now,
            persisted: now,
        });
        Ok(remove
            .into_iter()
            .map(|key| {
                let slot = slots.get_mut(&key).unwrap();
                let guard = slot.gate.clone().try_lock_owned().unwrap();
                slot.aliases.clear();
                (key, slot.release.take().unwrap(), guard)
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn only_an_active_startup_gets_one_extra_window() {
        let limit = Duration::from_millis(10);
        for active in [false, true] {
            let ready = tokio::sync::Notify::new();
            let result = first_bytes(
                async {
                    ready.notified().await;
                    Ok(42)
                },
                limit,
                || {
                    ready.notify_one();
                    active
                },
            )
            .await;
            assert_eq!(
                result,
                if active {
                    Ok(42)
                } else {
                    Err(Failure::Timeout)
                }
            );
        }
        let stalled = first_bytes::<()>(std::future::pending(), limit, || true);
        assert_eq!(stalled.await, Err(Failure::Timeout));
    }

    #[test]
    fn eviction_protects_active_recent_and_oversized_requests() {
        let a = "a".to_string();
        let b = "b".to_string();
        let c = "c".to_string();
        let d = "d".to_string();
        let t = SystemTime::now();
        let data = [
            (&a, 30, t - Duration::from_secs(500), false),
            (&b, 20, t - Duration::from_secs(800), false),
            (&c, 20, t - Duration::from_secs(1000), true),
            (&d, 30, t, false),
        ];
        assert_eq!(victims(100, 10, data.into_iter()).unwrap(), ["b"]);
        assert_eq!(victims(100, 50, data.into_iter()).unwrap(), ["b", "a"]);
        assert!(victims(100, 51, data.into_iter()).is_err());
        assert!(victims(100, 101, data.into_iter()).is_err());
    }
}
