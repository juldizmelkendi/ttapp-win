use reqwest::Client;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

const UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
const MAX_BYTES: usize = 60 * 1024 * 1024;
const MIN_BYTES: usize = 100_000;
const DURATION_TOLERANCE_SEC: i32 = 6;

pub struct FullTrackOutcome {
    pub path: PathBuf,
    pub sha256: String,
    pub source: String,
    pub duration_sec: i32,
}

struct Candidate {
    id: String,
    artist: String,
    title: String,
    duration_sec: i32,
    bitrate: i32,
    download_enabled: bool,
}

fn norm(s: &str) -> String {
    s.to_lowercase()
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { ' ' })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn parse_dur(s: &str) -> i32 {
    let parts: Vec<i32> = s.trim().split(':').map(|p| p.parse().unwrap_or(0)).collect();
    match parts.len() {
        2 => parts[0] * 60 + parts[1],
        3 => parts[0] * 3600 + parts[1] * 60 + parts[2],
        _ => 0,
    }
}

fn remixish(s: &str) -> bool {
    let l = s.to_lowercase();
    [
        "speed version", "speed up", "sped up", "slowed", "reverb", "8d", "bass boosted",
        "рингтон", "ringtone", "remix", "ремикс", "дпс", "acoustic", "акустик",
        "live", "лайв", "cover", "кавер", "instrumental", "минус", "karaoke", "караоке",
    ]
    .iter()
    .any(|k| l.contains(k))
}

fn matches(c: &Candidate, artist: &str, title: &str, official_sec: i32) -> bool {
    let ct = norm(&c.title);
    let ca = norm(&c.artist);
    let qt = norm(title);
    let qa = norm(artist);
    if ct.is_empty() || qt.is_empty() {
        return false;
    }
    let title_ok = ct == qt || ct.contains(&qt) || qt.contains(&ct);
    if !title_ok {
        return false;
    }
    let artist_ok = qa.is_empty()
        || ca.is_empty()
        || ca.contains(&qa)
        || qa.contains(&ca)
        || qa.split(' ').filter(|t| t.len() > 2).any(|t| ca.contains(t));
    if !artist_ok {
        return false;
    }
    if remixish(&c.title) && !remixish(title) {
        return false;
    }
    if official_sec > 0 && c.duration_sec > 0 && (c.duration_sec - official_sec).abs() > DURATION_TOLERANCE_SEC {
        return false;
    }
    true
}

// ── Zaycev: verified JSON API chain ──────────────────────────────────────────
// 1) GET /api/external/pages/search/tracks?q=&page=&limit= -> trackIds + tracksInfo
// 2) POST /api/external/track/filezmeta {trackIds, subscription:false} -> download hash
// 3) GET /api/external/track/download/{hash} -> plain-text CDN URL (302 -> audio/mpeg)

async fn search_zaycev(http: &Client, artist: &str, title: &str) -> Result<Vec<Candidate>, String> {
    let queries = [
        format!("{} {}", artist, title).trim().to_string(),
        title.to_string(),
    ];
    let mut out = Vec::new();
    for q in queries {
        if q.is_empty() {
            continue;
        }
        let url = format!(
            "https://zaycev.net/api/external/pages/search/tracks?q={}&page=1&limit=12",
            urlencoding::encode(&q)
        );
        let resp = http
            .get(&url)
            .header("User-Agent", UA)
            .header("Accept", "application/json")
            .header("Referer", "https://zaycev.net/")
            .send()
            .await
            .map_err(|e| e.to_string())?;
        if !resp.status().is_success() {
            continue;
        }
        let root: Value = resp.json().await.map_err(|e| e.to_string())?;
        let ids = root
            .get("trackIds")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        let info = root.get("tracksInfo").cloned().unwrap_or(Value::Null);
        for idv in ids {
            let id = match idv.as_i64() {
                Some(n) => n.to_string(),
                None => continue,
            };
            let t = info.get(id.as_str()).cloned().unwrap_or(Value::Null);
            out.push(Candidate {
                id,
                artist: t.get("artistName").and_then(|v| v.as_str()).unwrap_or("").to_string(),
                title: t.get("track").and_then(|v| v.as_str()).unwrap_or("").to_string(),
                duration_sec: parse_dur(t.get("duration").and_then(|v| v.as_str()).unwrap_or("")),
                bitrate: t.get("bitrate").and_then(|v| v.as_i64()).unwrap_or(0) as i32,
                download_enabled: t.get("downloadEnabled").and_then(|v| v.as_bool()).unwrap_or(false),
            });
        }
        if !out.is_empty() {
            break;
        }
    }
    Ok(out)
}

async fn download_zaycev(
    http: &Client,
    c: &Candidate,
    dest_dir: &Path,
    job_id: &str,
    base_name: &str,
) -> Result<(PathBuf, String), String> {
    let track_id: i64 = c.id.parse().map_err(|_| "bad track id".to_string())?;
    let meta: Value = http
        .post("https://zaycev.net/api/external/track/filezmeta")
        .header("User-Agent", UA)
        .header("Accept", "application/json")
        .header("Referer", "https://zaycev.net/")
        .json(&json!({"trackIds": [track_id], "subscription": false}))
        .send()
        .await
        .map_err(|e| e.to_string())?
        .json()
        .await
        .map_err(|e| e.to_string())?;
    let hash = meta
        .get("tracks")
        .and_then(|v| v.as_array())
        .and_then(|arr| {
            arr.iter()
                .find(|o| o.get("id").and_then(|v| v.as_i64()) == Some(track_id))
                .and_then(|o| o.get("download"))
                .and_then(|v| v.as_str())
        })
        .unwrap_or("")
        .to_string();
    if hash.is_empty() {
        return Err("no download hash".to_string());
    }
    let resp = http
        .get(format!("https://zaycev.net/api/external/track/download/{}", hash))
        .header("User-Agent", UA)
        .header("Referer", "https://zaycev.net/")
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status()));
    }
    let cdn = resp.text().await.map_err(|e| e.to_string())?.trim().to_string();
    if !cdn.starts_with("http") {
        return Err("bad cdn url".to_string());
    }
    download_to_file(http, &cdn, dest_dir, job_id, "zaycev", base_name).await
}

// ── Musify / Hitmo: best-effort HTML (anti-bot may block; graceful fallback) ──

async fn search_generic(
    http: &Client,
    source: &str,
    artist: &str,
    title: &str,
) -> Result<Vec<Candidate>, String> {
    let query = format!("{} {}", artist, title);
    let q = urlencoding::encode(query.trim());
    let url = match source {
        "musify" => format!("https://musify.club/search?text={}", q),
        _ => format!("https://hitmo.me/search?q={}", q),
    };
    let resp = http
        .get(&url)
        .header("User-Agent", UA)
        .header("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
        .header("Accept-Language", "ru-RU,ru;q=0.9,en;q=0.8")
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status()));
    }
    let html = resp.text().await.map_err(|e| e.to_string())?;
    let pattern = match source {
        "musify" => r#"href="(/track/(\d+)[^"]*)"[^>]*>([^<]{2,120})</a>"#,
        _ => r#"href="(/(?:song|track)/(\d+)[^"]*)"[^>]*>([^<]{2,120})</a>"#,
    };
    let re = regex::Regex::new(pattern).map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for cap in re.captures_iter(&html) {
        let id = cap.get(2).map(|m| m.as_str().to_string()).unwrap_or_default();
        if id.is_empty() || !seen.insert(id.clone()) {
            continue;
        }
        let name = cap
            .get(3)
            .map(|m| m.as_str())
            .unwrap_or("")
            .replace("&amp;", "&")
            .replace("&#39;", "'")
            .replace("&quot;", "\"")
            .trim()
            .to_string();
        let (a, t) = match name.split_once(" - ") {
            Some((a, t)) => (a.trim().to_string(), t.trim().to_string()),
            None => (String::new(), name.clone()),
        };
        if t.is_empty() {
            continue;
        }
        out.push(Candidate {
            id,
            artist: a,
            title: t,
            duration_sec: 0,
            bitrate: 0,
            download_enabled: true,
        });
    }
    Ok(out)
}

async fn download_generic(
    http: &Client,
    source: &str,
    c: &Candidate,
    dest_dir: &Path,
    job_id: &str,
    base_name: &str,
) -> Result<(PathBuf, String), String> {
    let patterns: Vec<String> = match source {
        "musify" => vec![
            format!("https://musify.club/track/dl/{}", c.id),
            format!("https://musify.club/track/download/{}", c.id),
        ],
        _ => vec![
            format!("https://hitmo.me/song/dl/{}", c.id),
            format!("https://hitmo.me/track/dl/{}", c.id),
        ],
    };
    let mut last_err = "no download url".to_string();
    for url in patterns {
        match download_to_file(http, &url, dest_dir, job_id, source, base_name).await {
            Ok(res) => return Ok(res),
            Err(e) => last_err = e,
        }
    }
    Err(last_err)
}

fn looks_like_mp3(bytes: &[u8]) -> bool {
    if bytes.len() < 3 {
        return false;
    }
    if &bytes[0..3] == b"ID3" {
        return true;
    }
    bytes[0] == 0xFF && (bytes[1] & 0xE0) == 0xE0
}

async fn download_to_file(
    http: &Client,
    url: &str,
    dest_dir: &Path,
    job_id: &str,
    source: &str,
    base_name: &str,
) -> Result<(PathBuf, String), String> {
    let resp = http
        .get(url)
        .header("User-Agent", UA)
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status()));
    }
    if let Some(len) = resp.content_length() {
        if len > MAX_BYTES as u64 {
            return Err("too big".to_string());
        }
    }
    let bytes = resp.bytes().await.map_err(|e| e.to_string())?;
    if bytes.len() > MAX_BYTES || bytes.len() < MIN_BYTES {
        return Err("bad size".to_string());
    }
    if !looks_like_mp3(&bytes) {
        return Err("not mp3".to_string());
    }
    let hash = hex::encode(Sha256::digest(&bytes));
    std::fs::create_dir_all(dest_dir).map_err(|e| e.to_string())?;
    let base = crate::safe_filename(base_name);
    let mut dest = dest_dir.join(format!("{} (Full).mp3", base));
    let mut idx = 2;
    while dest.exists() {
        dest = dest_dir.join(format!("{} (Full {}).mp3", base, idx));
        idx += 1;
    }
    let tmp = dest_dir.join(format!("full_{}_{}.part", job_id, source));
    std::fs::write(&tmp, &bytes).map_err(|e| e.to_string())?;
    if std::fs::rename(&tmp, &dest).is_err() {
        std::fs::copy(&tmp, &dest).map_err(|e| e.to_string())?;
        let _ = std::fs::remove_file(&tmp);
    }
    Ok((dest, hash))
}

/// Provider chain: Zaycev (verified API) -> Musify -> Hitmo (best-effort).
/// Candidates are filtered by artist/title relevance, remix keywords and official duration.
pub async fn find_and_download(
    http: &Client,
    artist: &str,
    title: &str,
    official_sec: i32,
    dest_dir: &Path,
    job_id: &str,
    log: &(dyn Fn(String) + Send + Sync),
) -> Result<FullTrackOutcome, String> {
    if title.trim().is_empty() {
        return Err("no title".to_string());
    }
    let base_name = format!("{} - {}", artist, title);
    for source in ["zaycev", "musify", "hitmo"] {
        let cands = match source {
            "zaycev" => search_zaycev(http, artist, title).await,
            "musify" => search_generic(http, "musify", artist, title).await,
            _ => search_generic(http, "hitmo", artist, title).await,
        };
        let cands = match cands {
            Ok(c) => c,
            Err(e) => {
                log(format!("[#{}] Full: {} недоступен: {}", job_id, source, e));
                continue;
            }
        };
        let mut good: Vec<&Candidate> = cands
            .iter()
            .filter(|c| c.download_enabled && matches(c, artist, title, official_sec))
            .collect();
        good.sort_by(|a, b| b.bitrate.cmp(&a.bitrate).then(b.duration_sec.cmp(&a.duration_sec)));
        for c in good.into_iter().take(2) {
            let res = if source == "zaycev" {
                download_zaycev(http, c, dest_dir, job_id, &base_name).await
            } else {
                download_generic(http, source, c, dest_dir, job_id, &base_name).await
            };
            match res {
                Ok((path, sha256)) => {
                    log(format!(
                        "[#{}] Full: найден {} — {} ({}, {}kbps)",
                        job_id, c.artist, c.title, source, c.bitrate
                    ));
                    return Ok(FullTrackOutcome {
                        path,
                        sha256,
                        source: source.to_string(),
                        duration_sec: c.duration_sec,
                    });
                }
                Err(e) => log(format!("[#{}] Full: {} кандидат не скачался: {}", job_id, source, e)),
            }
        }
    }
    Err("not found".to_string())
}
