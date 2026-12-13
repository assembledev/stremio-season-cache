use anyhow::{Context, Result};
use futures_util::{StreamExt, TryStreamExt, stream};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::OnceCell;

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct Video {
    pub idx: usize,
    pub filename: String,
    // Provider estimates are replaced with verified lengths before any media GET.
    pub length: u64,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct Pack {
    pub season: String,
    pub hash: String,
    pub quality: String,
    pub files: Vec<Video>,
}

impl Pack {
    pub fn size(&self) -> u64 {
        self.files
            .iter()
            .fold(0u64, |sum, f| sum.saturating_add(f.length))
    }
}

pub fn episode(id: &str) -> Option<(&str, usize)> {
    let (season, ep) = id.rsplit_once(':')?;
    let (show, n) = season.split_once(':')?;
    let digits = show.strip_prefix("tt")?;
    let positive = |s: &str| s.parse::<u16>().is_ok_and(|v| v > 0 && v.to_string() == s);
    if !(7..=10).contains(&digits.len())
        || !digits.bytes().all(|b| b.is_ascii_digit())
        || !positive(n)
        || !positive(ep)
    {
        return None;
    }
    Some((season, ep.parse::<usize>().ok()? - 1))
}

pub fn valid_hash(hash: &str) -> bool {
    hash.len() == 40 && hash.bytes().all(|b| b.is_ascii_hexdigit())
}

#[derive(Deserialize)]
struct Listing {
    streams: Vec<Stream>,
}

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct Stream {
    name: String,
    title: String,
    info_hash: Option<String>,
    file_idx: Option<usize>,
    behavior_hints: Option<Hints>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Hints {
    filename: Option<String>,
    video_size: Option<u64>,
}

impl Stream {
    fn quality(&self) -> Option<&'static str> {
        match self.name.lines().nth(1)?.split_whitespace().next()? {
            "1080p" => Some("1080p"),
            "4k" | "4K" | "2160p" => Some("4K"),
            _ => None,
        }
    }

    fn estimate(&self) -> Option<u64> {
        if let Some(size) = self.behavior_hints.as_ref()?.video_size {
            return Some(size);
        }
        let mut words = self.title.rsplit_once('💾')?.1.split_whitespace();
        let size = words.next()?.parse::<f64>().ok()?;
        let unit = match words.next()? {
            "GB" => 1 << 30,
            "MB" => 1 << 20,
            _ => return None,
        };
        Some((size * unit as f64) as u64)
    }
}

// One unambiguous provider index per episode. Never infer episode numbers from paths.
fn choices(season: &str, eps: &[Listing], budget: u64) -> Vec<Pack> {
    let mut result = Vec::new();
    let mut seen = HashSet::new();
    for stream in &eps[0].streams {
        let (Some(hash), Some(quality)) = (&stream.info_hash, stream.quality()) else {
            continue;
        };
        if !valid_hash(hash) || !seen.insert(hash.to_ascii_lowercase()) {
            continue;
        }
        let mut used = HashSet::new();
        let files = eps
            .iter()
            .map(|ep| {
                let mut candidates = ep.streams.iter().filter(|s| {
                    s.info_hash
                        .as_ref()
                        .is_some_and(|h| h.eq_ignore_ascii_case(hash))
                });
                let hit = candidates.next()?;
                let idx = hit.file_idx?;
                let filename = hit.behavior_hints.as_ref()?.filename.clone()?;
                if candidates.next().is_some()
                    || !used.insert(idx)
                    || filename.is_empty()
                    || hit.quality()? != quality
                {
                    return None;
                }
                Some(Video {
                    idx,
                    filename,
                    length: hit.estimate().unwrap_or(0),
                })
            })
            .collect::<Option<Vec<_>>>();
        let Some(files) = files else { continue };
        let pack = Pack {
            season: season.into(),
            hash: hash.to_ascii_lowercase(),
            quality: quality.into(),
            files,
        };
        if pack.size() <= budget {
            result.push(pack);
        }
    }
    result
}

type Lookup = (Instant, Arc<OnceCell<Vec<Pack>>>);

pub struct Catalog {
    http: reqwest::Client,
    recent: Mutex<HashMap<String, Lookup>>,
    failures: Mutex<HashMap<String, Instant>>,
    budget: u64,
}

impl Catalog {
    #[cfg(test)]
    pub fn seed(&self, season: &str, packs: Vec<Pack>) {
        self.recent.lock().unwrap().insert(
            season.into(),
            (Instant::now(), Arc::new(OnceCell::from(packs))),
        );
    }

    pub fn new(budget: u64) -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                // Reused connections can stall partway through the next episode listing.
                .pool_max_idle_per_host(0)
                .timeout(Duration::from_secs(8))
                .build()?,
            recent: Mutex::default(),
            failures: Mutex::default(),
            budget,
        })
    }

    // Stremio asks again for each episode, including the autoplay request.
    pub async fn get(&self, season: &str) -> Result<Vec<Pack>> {
        let entry = {
            let mut recent = self.recent.lock().unwrap();
            recent.retain(|_, (time, _)| time.elapsed() < Duration::from_secs(1800));
            recent
                .entry(season.into())
                .or_insert_with(|| (Instant::now(), Arc::default()))
                .1
                .clone()
        };
        entry.get_or_try_init(|| self.lookup(season)).await.cloned()
    }

    pub fn failed(&self, hash: &str) {
        self.failures
            .lock()
            .unwrap()
            .insert(hash.to_owned(), Instant::now());
    }

    fn recent_failures(&self) -> std::sync::MutexGuard<'_, HashMap<String, Instant>> {
        let mut failed = self.failures.lock().unwrap();
        failed.retain(|_, at| at.elapsed() < Duration::from_secs(300));
        failed
    }

    pub fn alternative<'a>(&self, packs: &'a [Pack], quality: &str, ep: usize) -> Option<&'a Pack> {
        let failed = self.recent_failures();
        packs
            .iter()
            .find(|p| p.quality == quality && ep < p.files.len() && !failed.contains_key(&p.hash))
    }

    pub fn rank(&self, options: &mut Vec<(Pack, Vec<u64>)>, ep: usize) {
        let failed = self.recent_failures();
        options.retain(|(p, _)| p.files.get(ep).is_some());
        options.sort_by_key(|(p, progress)| {
            let v = &p.files[ep];
            let ready = progress.get(v.idx) == Some(&v.length) && v.length > 0;
            (!ready, failed.contains_key(&p.hash), progress.is_empty())
        });
        let mut seen = HashSet::new();
        options.retain(|(p, _)| seen.insert(p.quality.clone()));
    }

    async fn lookup(&self, season: &str) -> Result<Vec<Pack>> {
        let (id, number) = season.split_once(':').context("season")?;
        let number = number.parse::<u16>()?;
        let catalog = self
            .http
            .get(format!(
                "https://v3-cinemeta.strem.io/meta/series/{id}.json"
            ))
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await?;
        let catalog: serde_json::Value = serde_json::from_slice(&catalog)?;
        let mut ids = catalog["meta"]["videos"]
            .as_array()
            .context("missing episodes")?
            .iter()
            .filter(|v| v["season"] == number)
            .map(|v| v["episode"].as_u64().context("episode number"))
            .collect::<Result<Vec<_>>>()?;
        ids.sort_unstable();
        if !(2..=64).contains(&ids.len()) || !ids.iter().copied().eq(1..=ids.len() as u64) {
            return Ok(vec![]);
        }
        let eps: Vec<Listing> = stream::iter(ids)
            .map(|ep| async move {
                let response = self
                    .http
                    .get(format!(
                        "https://torrentio.strem.fun/stream/series/{season}:{ep}.json"
                    ))
                    .send()
                    .await?
                    .error_for_status()?
                    .bytes()
                    .await?;
                Ok::<_, anyhow::Error>(serde_json::from_slice(&response)?)
            })
            .buffered(4)
            .try_collect()
            .await?;
        Ok(choices(season, &eps, self.budget))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, extract::ConnectInfo, routing::get};
    use serde_json::json;
    use std::net::SocketAddr;

    #[tokio::test]
    async fn episode_lookups_use_separate_connections() -> Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/", listener.local_addr()?);
        let peer = |ConnectInfo(addr): ConnectInfo<SocketAddr>| async move { addr.to_string() };
        let app = Router::new()
            .route("/", get(peer))
            .into_make_service_with_connect_info::<SocketAddr>();
        let server = tokio::spawn(axum::serve(listener, app).into_future());
        let client = Catalog::new(1 << 30)?.http;
        let first = client.get(&url).send().await?.text().await?;
        let second = client.get(&url).send().await?.text().await?;
        server.abort();
        assert_ne!(first, second);
        Ok(())
    }

    #[test]
    fn failed_release_yields_to_an_alternative_but_local_files_still_win() {
        let catalog = Catalog::new(1 << 30).unwrap();
        let pack = |id: &str| Pack {
            season: "tt0000000:1".into(),
            hash: id.repeat(40),
            quality: "1080p".into(),
            files: vec![
                Video {
                    idx: 0,
                    filename: "one.mp4".into(),
                    length: 100,
                },
                Video {
                    idx: 1,
                    filename: "two.mp4".into(),
                    length: 200,
                },
            ],
        };
        let a = pack("a");
        let b = pack("b");
        let select = |ep| {
            let mut rows = vec![
                (a.clone(), vec![100, 4]),
                (a.clone(), vec![]),
                (b.clone(), vec![]),
            ];
            catalog.rank(&mut rows, ep);
            assert_eq!(rows.len(), 1);
            rows.remove(0).0.hash
        };
        assert_eq!(select(1), a.hash);
        catalog.failed(&a.hash);
        assert_eq!(select(1), b.hash);
        assert_eq!(select(0), a.hash);
        catalog
            .failures
            .lock()
            .unwrap()
            .insert(a.hash.clone(), Instant::now() - Duration::from_secs(301));
        assert_eq!(select(1), a.hash);
        let mut shorter = a;
        shorter.files.pop();
        let mut rows = vec![(shorter, vec![100]), (b.clone(), vec![])];
        catalog.rank(&mut rows, 1);
        assert_eq!(rows[0].0.hash, b.hash);
    }

    #[test]
    fn only_complete_distinct_hd_options() {
        let ep = |i| {
            let stream = |c: &str, q: &str, idx: usize| {
                json!({
                    "name":format!("Torrentio\n{q}"),"title":"release\n👤 3 💾 1 GB",
                    "infoHash":c.repeat(40),"fileIdx":idx,"behaviorHints":{"filename":format!("{idx}.mkv")}
                })
            };
            let mut streams = vec![
                stream("a", "720p", i),
                stream("b", "1080p", 1),
                stream("c", "4k", i),
                stream("d", "4k HDR", i),
                stream("e", "1080p", i),
                stream("f", "1080p", i),
            ];
            if i == 3 {
                streams.push(stream("c", "4k", i));
            }
            Listing {
                streams: streams
                    .into_iter()
                    .map(|s| serde_json::from_value(s).unwrap())
                    .collect(),
            }
        };
        let eps = [ep(7), ep(3)];
        let packs = choices("tt0000000:1", &eps, 2 << 30);
        assert_eq!(
            packs.iter().map(|p| p.quality.as_str()).collect::<Vec<_>>(),
            ["4K", "1080p", "1080p"]
        );
        assert_eq!(packs[0].hash, "d".repeat(40));
        assert_eq!(packs[1].files[1].idx, 3);
        assert!(choices("tt0000000:1", &eps, 1 << 30).is_empty());
        assert_eq!(episode("tt0000000:2:7"), Some(("tt0000000:2", 6)));
        assert!(episode("tt0000000:2:0").is_none());
        assert!(episode("tt../a:2:3").is_none());
    }
}
