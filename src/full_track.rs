use futures_util::future::join_all;
use reqwest::Client;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::OnceLock;

const UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
const MAX_BYTES: usize = 60 * 1024 * 1024;
const MIN_BYTES: usize = 100_000;
const DURATION_TOLERANCE_SEC: i32 = 6;
/// Source priority order (also the order in the attempts string).
pub const SOURCE_ORDER: [&str; 7] = ["zaycev", "soundcloud", "archive", "musify", "hitmo", "ytdlp", "cobalt"];

pub struct FullTrackOutcome {
    pub path: PathBuf,
    pub sha256: String,
    pub source: String,
    pub duration_sec: i32,
}

pub struct FullTrackLookup {
    pub outcome: Result<FullTrackOutcome, String>,
    pub attempts: String,
}

#[derive(Clone)]
struct Candidate {
    id: String,
    artist: String,
    title: String,
    duration_sec: i32,
    bitrate: i32,
    download_enabled: bool,
    url: String,
    extra: String,
    yt: bool,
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
    if !c.yt {
        let artist_ok = qa.is_empty()
            || ca.is_empty()
            || ca.contains(&qa)
            || qa.contains(&ca)
            || qa.split(' ').filter(|t| t.len() > 2).any(|t| ca.contains(t))
            || qt.split(' ').filter(|t| t.len() > 2).any(|t| ca.contains(t));
        if !artist_ok {
            return false;
        }
    }
    if remixish(&c.title) && !remixish(title) {
        return false;
    }
    if official_sec > 0 && c.duration_sec > 0 && (c.duration_sec - official_sec).abs() > DURATION_TOLERANCE_SEC {
        return false;
    }
    true
}

fn classify_err(e: &str) -> &'static str {
    let low = e.to_lowercase();
    if low.contains("skip") {
        "skip"
    } else if low.contains("403")
        || low.contains("429")
        || low.contains("401")
        || low.contains("captcha")
        || low.contains("blocked")
    {
        "blocked"
    } else if low.contains("timed out") || low.contains("timeout") {
        "timeout"
    } else {
        "error"
    }
}

fn unescape_js(s: &str) -> String {
    let chars: Vec<char> = s.chars().collect();
    let mut out = String::with_capacity(s.len());
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '\\' && i + 1 < chars.len() {
            match chars[i + 1] {
                'u' if i + 6 <= chars.len() => {
                    let hex: String = chars[i + 2..i + 6].iter().collect();
                    if let Ok(code) = u32::from_str_radix(&hex, 16) {
                        if let Some(ch) = char::from_u32(code) {
                            out.push(ch);
                        }
                    }
                    i += 6;
                }
                'n' => {
                    out.push('\n');
                    i += 2;
                }
                't' => {
                    out.push('\t');
                    i += 2;
                }
                '"' => {
                    out.push('"');
                    i += 2;
                }
                '\\' => {
                    out.push('\\');
                    i += 2;
                }
                '/' => {
                    out.push('/');
                    i += 2;
                }
                other => {
                    out.push(other);
                    i += 2;
                }
            }
        } else {
            out.push(chars[i]);
            i += 1;
        }
    }
    out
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
            return Err(format!("HTTP {}", resp.status()));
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
                url: String::new(),
                extra: String::new(),
                yt: false,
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
    let resp = http
        .post("https://zaycev.net/api/external/track/filezmeta")
        .header("User-Agent", UA)
        .header("Accept", "application/json")
        .header("Referer", "https://zaycev.net/")
        .json(&json!({"trackIds": [track_id], "subscription": false}))
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status()));
    }
    let meta: Value = resp.json().await.map_err(|e| e.to_string())?;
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
    download_to_file(http, &cdn, dest_dir, job_id, "zaycev", base_name, &[]).await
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
            url: String::new(),
            extra: String::new(),
            yt: false,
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
        match download_to_file(http, &url, dest_dir, job_id, source, base_name, &[]).await {
            Ok(res) => return Ok(res),
            Err(e) => last_err = e,
        }
    }
    Err(last_err)
}

// ── SoundCloud: public client_id from web JS assets, no account needed ──────

async fn soundcloud_client_id(http: &Client) -> Result<String, String> {
    static CID: OnceLock<String> = OnceLock::new();
    if let Some(c) = CID.get() {
        return Ok(c.clone());
    }
    let html = http
        .get("https://soundcloud.com/")
        .header("User-Agent", UA)
        .send()
        .await
        .map_err(|e| e.to_string())?
        .text()
        .await
        .map_err(|e| e.to_string())?;
    let re_url = regex::Regex::new(r#"https://a-v2\.sndcdn\.com/assets/[^"'\s]+\.js"#)
        .map_err(|e| e.to_string())?;
    let re_cid = regex::Regex::new(r#"client_id\s*[:=]\s*"([A-Za-z0-9]{32})""#)
        .map_err(|e| e.to_string())?;
    for m in re_url.find_iter(&html).take(10) {
        let js = match http.get(m.as_str()).header("User-Agent", UA).send().await {
            Ok(r) => r.text().await.unwrap_or_default(),
            Err(_) => continue,
        };
        if let Some(cap) = re_cid.captures(&js) {
            if let Some(c) = cap.get(1) {
                let id = c.as_str().to_string();
                let _ = CID.set(id.clone());
                return Ok(id);
            }
        }
    }
    Err("client_id не найден".to_string())
}

async fn search_soundcloud(http: &Client, artist: &str, title: &str) -> Result<Vec<Candidate>, String> {
    let cid = soundcloud_client_id(http).await?;
    let query = format!("{} {}", artist, title);
    let q = urlencoding::encode(query.trim());
    let url = format!(
        "https://api-v2.soundcloud.com/search/tracks?q={}&client_id={}&limit=10",
        q, cid
    );
    let resp = http
        .get(&url)
        .header("User-Agent", UA)
        .header("Accept", "application/json")
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status()));
    }
    let root: Value = resp.json().await.map_err(|e| e.to_string())?;
    let arr = root
        .get("collection")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let mut out = Vec::new();
    for t in arr {
        let permalink = t
            .get("permalink_url")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        if permalink.is_empty() {
            continue;
        }
        let transcodings = t
            .get("media")
            .and_then(|m| m.get("transcodings"))
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        let mut stream_api = String::new();
        for tr in transcodings {
            let proto = tr
                .get("format")
                .and_then(|f| f.get("protocol"))
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let mime = tr
                .get("format")
                .and_then(|f| f.get("mime_type"))
                .and_then(|v| v.as_str())
                .unwrap_or("");
            if proto == "progressive" && mime.starts_with("audio/mpeg") {
                if let Some(u) = tr.get("url").and_then(|v| v.as_str()) {
                    if !u.is_empty() {
                        stream_api = u.to_string();
                        break;
                    }
                }
            }
        }
        if stream_api.is_empty() {
            continue;
        }
        let username = t
            .get("user")
            .and_then(|u| u.get("username"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        out.push(Candidate {
            id: permalink.clone(),
            artist: username,
            title: t.get("title").and_then(|v| v.as_str()).unwrap_or("").to_string(),
            duration_sec: (t.get("duration").and_then(|v| v.as_i64()).unwrap_or(0) / 1000) as i32,
            bitrate: 0,
            download_enabled: true,
            url: permalink,
            extra: stream_api,
            yt: false,
        });
    }
    Ok(out)
}

async fn download_soundcloud(
    http: &Client,
    c: &Candidate,
    dest_dir: &Path,
    job_id: &str,
    base_name: &str,
) -> Result<(PathBuf, String), String> {
    let cid = soundcloud_client_id(http).await?;
    let sep = if c.extra.contains('?') { "&" } else { "?" };
    let api_url = format!("{}{}client_id={}", c.extra, sep, cid);
    let resp = http
        .get(&api_url)
        .header("User-Agent", UA)
        .header("Accept", "application/json")
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status()));
    }
    let root: Value = resp.json().await.map_err(|e| e.to_string())?;
    let stream_url = root
        .get("url")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    if stream_url.is_empty() {
        return Err("empty stream url".to_string());
    }
    download_to_file(
        http,
        &stream_url,
        dest_dir,
        job_id,
        "soundcloud",
        base_name,
        &[("Accept", "audio/mpeg,*/*")],
    )
    .await
}

// ── Internet Archive: open API, no token ────────────────────────────────────

async fn search_archive(http: &Client, artist: &str, title: &str) -> Result<Vec<Candidate>, String> {
    let query = format!("{} {}", artist, title);
    let q = urlencoding::encode(query.trim());
    let url = format!(
        "https://archive.org/advancedsearch.php?q={}&fl%5B%5D=identifier&rows=8&output=json",
        q
    );
    let resp = http
        .get(&url)
        .header("User-Agent", UA)
        .header("Accept", "application/json")
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status()));
    }
    let root: Value = resp.json().await.map_err(|e| e.to_string())?;
    let docs = root
        .get("response")
        .and_then(|r| r.get("docs"))
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let mut out = Vec::new();
    for doc in docs.iter().take(5) {
        let id = doc
            .get("identifier")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        if id.is_empty() {
            continue;
        }
        let meta: Value = match http
            .get(format!("https://archive.org/metadata/{}", id))
            .header("User-Agent", UA)
            .send()
            .await
        {
            Ok(r) if r.status().is_success() => match r.json().await {
                Ok(v) => v,
                Err(_) => continue,
            },
            _ => continue,
        };
        let md = meta.get("metadata").cloned().unwrap_or(Value::Null);
        let creator = match md.get("creator") {
            Some(Value::Array(arr)) => arr
                .first()
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            Some(Value::String(s)) => s.clone(),
            _ => String::new(),
        };
        let files = meta
            .get("files")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        let mut taken = 0;
        for f in files {
            if taken >= 2 {
                break;
            }
            let name = f.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
            if !name.to_lowercase().ends_with(".mp3") {
                continue;
            }
            let f_title = f
                .get("title")
                .and_then(|v| v.as_str())
                .filter(|s| !s.trim().is_empty())
                .map(|s| s.to_string())
                .unwrap_or_else(|| {
                    name.rsplit_once('.')
                        .map(|(a, _)| a.replace('_', " "))
                        .unwrap_or_else(|| name.clone())
                });
            let dur = f
                .get("length")
                .and_then(|v| v.as_str())
                .and_then(|s| s.split('.').next())
                .and_then(|s| s.parse::<i32>().ok())
                .unwrap_or(0);
            let enc_name = urlencoding::encode(&name).replace('+', "%20");
            out.push(Candidate {
                id: format!("{}/{}", id, name),
                artist: creator.clone(),
                title: f_title,
                duration_sec: dur,
                bitrate: f.get("bitrate").and_then(|v| v.as_str()).and_then(|s| s.parse::<i32>().ok()).unwrap_or(0),
                download_enabled: true,
                url: format!("https://archive.org/download/{}/{}", id, enc_name),
                extra: String::new(),
                yt: false,
            });
            taken += 1;
        }
    }
    Ok(out)
}

// ── YouTube search scrape (used only as input for cobalt / yt-dlp) ──────────

async fn search_youtube(http: &Client, artist: &str, title: &str) -> Result<Vec<Candidate>, String> {
    let query = format!("{} {}", artist, title);
    let q = urlencoding::encode(query.trim());
    let url = format!("https://www.youtube.com/results?search_query={}", q);
    let resp = http
        .get(&url)
        .header("User-Agent", UA)
        .header("Accept-Language", "en-US,en;q=0.9,ru;q=0.8")
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status()));
    }
    let html = resp.text().await.map_err(|e| e.to_string())?;
    let re_id = regex::Regex::new(r#""videoId":"([A-Za-z0-9_-]{11})""#).map_err(|e| e.to_string())?;
    let re_title = regex::Regex::new(r#""title":\{"runs":\[\{"text":"((?:[^"\\]|\\.)*)""#)
        .map_err(|e| e.to_string())?;
    let re_dur = regex::Regex::new(r#""lengthText":\{.*?"simpleText":"([0-9:]+)""#)
        .map_err(|e| e.to_string())?;
    let re_owner = regex::Regex::new(r#""ownerText":\{"runs":\[\{"text":"((?:[^"\\]|\\.)*)""#)
        .map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for chunk in html.split("\"videoRenderer\":{").skip(1).take(8) {
        let vid = match re_id.captures(chunk).and_then(|c| c.get(1)) {
            Some(m) => m.as_str().to_string(),
            None => continue,
        };
        let vtitle = unescape_js(
            &re_title
                .captures(chunk)
                .and_then(|c| c.get(1))
                .map(|m| m.as_str().to_string())
                .unwrap_or_default(),
        );
        if vtitle.trim().is_empty() {
            continue;
        }
        let dur = re_dur
            .captures(chunk)
            .and_then(|c| c.get(1))
            .map(|m| parse_dur(m.as_str()))
            .unwrap_or(0);
        let owner = unescape_js(
            &re_owner
                .captures(chunk)
                .and_then(|c| c.get(1))
                .map(|m| m.as_str().to_string())
                .unwrap_or_default(),
        );
        out.push(Candidate {
            id: vid.clone(),
            artist: owner,
            title: vtitle.trim().to_string(),
            duration_sec: dur,
            bitrate: 0,
            download_enabled: true,
            url: format!("https://www.youtube.com/watch?v={}", vid),
            extra: String::new(),
            yt: true,
        });
        if out.len() >= 5 {
            break;
        }
    }
    Ok(out)
}

// ── Cobalt: self-hosted YouTube -> MP3 ──────────────────────────────────────

async fn download_cobalt(
    http: &Client,
    c: &Candidate,
    dest_dir: &Path,
    job_id: &str,
    base_name: &str,
    api_url: &str,
    api_key: &str,
) -> Result<(PathBuf, String), String> {
    let base = format!("{}/", api_url.trim().trim_end_matches('/'));
    let mut req = http
        .post(&base)
        .header("Accept", "application/json")
        .header("Content-Type", "application/json")
        .header("User-Agent", UA)
        .json(&json!({
            "url": c.url,
            "downloadMode": "audio",
            "audioFormat": "mp3",
            "audioBitrate": "320"
        }));
    if !api_key.trim().is_empty() {
        req = req.header("Authorization", format!("Api-Key {}", api_key.trim()));
    }
    let resp = req.send().await.map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("cobalt HTTP {}", resp.status()));
    }
    let root: Value = resp.json().await.map_err(|e| e.to_string())?;
    if root.get("status").and_then(|v| v.as_str()) == Some("error") {
        let code = root
            .get("error")
            .and_then(|e| e.get("code"))
            .and_then(|v| v.as_str())
            .unwrap_or("error");
        return Err(format!("cobalt: {}", code));
    }
    let dl_url = root.get("url").and_then(|v| v.as_str()).unwrap_or("").to_string();
    if dl_url.is_empty() {
        return Err("cobalt: пустой ответ".to_string());
    }
    download_to_file(http, &dl_url, dest_dir, job_id, "cobalt", base_name, &[("Accept", "*/*")]).await
}

// ── yt-dlp: auto-downloaded binaries, YouTube search by duration +/- ────────

fn find_exe(dir: &Path, name: &str) -> Option<PathBuf> {
    let direct = dir.join(name);
    if direct.exists() {
        return Some(direct);
    }
    let entries = std::fs::read_dir(dir).ok()?;
    for e in entries.flatten() {
        let p = e.path();
        if p.is_dir() {
            if let Some(found) = find_exe(&p, name) {
                return Some(found);
            }
        }
    }
    None
}

async fn ensure_ytdlp(http: &Client, log: &(dyn Fn(String) + Send + Sync)) -> Result<(PathBuf, PathBuf), String> {
    let bin = crate::data_dir().join("bin");
    std::fs::create_dir_all(&bin).map_err(|e| e.to_string())?;
    let ytdlp = bin.join("yt-dlp.exe");
    let ffmpeg = bin.join("ffmpeg.exe");
    if !ytdlp.exists() {
        log("Full: скачиваю yt-dlp.exe (~17 МБ, один раз)...".to_string());
        let resp = http
            .get("https://github.com/yt-dlp/yt-dlp/releases/latest/download/yt-dlp.exe")
            .header("User-Agent", UA)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        if !resp.status().is_success() {
            return Err(format!("yt-dlp download HTTP {}", resp.status()));
        }
        let bytes = resp.bytes().await.map_err(|e| e.to_string())?;
        if bytes.len() < 1_000_000 {
            return Err("yt-dlp download too small".to_string());
        }
        let tmp = bin.join("yt-dlp.exe.part");
        std::fs::write(&tmp, &bytes).map_err(|e| e.to_string())?;
        std::fs::rename(&tmp, &ytdlp).map_err(|e| e.to_string())?;
    }
    if !ffmpeg.exists() {
        log("Full: скачиваю ffmpeg (~30 МБ, один раз)...".to_string());
        let resp = http
            .get("https://www.gyan.dev/ffmpeg/builds/ffmpeg-release-essentials.zip")
            .header("User-Agent", UA)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        if !resp.status().is_success() {
            return Err(format!("ffmpeg download HTTP {}", resp.status()));
        }
        let bytes = resp.bytes().await.map_err(|e| e.to_string())?;
        let zip_path = bin.join("ffmpeg.zip");
        let unpack_dir = bin.join("ffmpeg_unpack");
        let _ = std::fs::remove_dir_all(&unpack_dir);
        std::fs::write(&zip_path, &bytes).map_err(|e| e.to_string())?;
        // Extract via PowerShell (no extra crates needed)
        let status = tokio::process::Command::new("powershell")
            .args([
                "-NoProfile",
                "-Command",
                &format!(
                    "Expand-Archive -LiteralPath '{}' -DestinationPath '{}' -Force",
                    zip_path.to_string_lossy(),
                    unpack_dir.to_string_lossy()
                ),
            ])
            .status()
            .await
            .map_err(|e| e.to_string())?;
        let _ = std::fs::remove_file(&zip_path);
        if !status.success() {
            return Err("ffmpeg unzip failed".to_string());
        }
        let found = find_exe(&unpack_dir, "ffmpeg.exe").ok_or_else(|| "ffmpeg.exe not found in archive".to_string())?;
        std::fs::copy(&found, &ffmpeg).map_err(|e| e.to_string())?;
        let _ = std::fs::remove_dir_all(&unpack_dir);
    }
    if !ytdlp.exists() || !ffmpeg.exists() {
        return Err("yt-dlp/ffmpeg не установлены".to_string());
    }
    Ok((ytdlp, ffmpeg))
}

async fn download_ytdlp(
    http: &Client,
    artist: &str,
    title: &str,
    official_sec: i32,
    dest_dir: &Path,
    job_id: &str,
    base_name: &str,
    log: &(dyn Fn(String) + Send + Sync),
) -> Result<(PathBuf, String), String> {
    let (ytdlp, ffmpeg) = ensure_ytdlp(http, log).await?;
    let tmp_dir = dest_dir.join(format!("ytdlp_{}", job_id));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).map_err(|e| e.to_string())?;
    let query = format!("ytsearch5:{} {}", artist, title);
    let out_tpl = tmp_dir.join("%(title)s.%(ext)s");
    let mut cmd = tokio::process::Command::new(&ytdlp);
    cmd.arg("-x")
        .arg("--audio-format")
        .arg("mp3")
        .arg("--audio-quality")
        .arg("0")
        .arg("--no-playlist")
        .arg("--no-warnings")
        .arg("--ffmpeg-location")
        .arg(&ffmpeg)
        .arg("-o")
        .arg(&out_tpl);
    if official_sec > 15 {
        let lo = (official_sec - 8).max(1);
        let hi = official_sec + 8;
        cmd.arg("--match-filter").arg(format!("duration > {} & duration < {}", lo, hi));
    }
    cmd.arg(&query);
    #[cfg(windows)]
    {
        cmd.creation_flags(0x08000000);
    }
    let out = cmd.output().await.map_err(|e| e.to_string())?;
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        let _ = std::fs::remove_dir_all(&tmp_dir);
        let last_line = err.lines().last().unwrap_or("ошибка").chars().take(90).collect::<String>();
        return Err(format!("yt-dlp: {}", last_line));
    }
    // Pick the resulting mp3 file
    let mut mp3: Option<PathBuf> = None;
    if let Ok(entries) = std::fs::read_dir(&tmp_dir) {
        for e in entries.flatten() {
            let p = e.path();
            if p.extension().map(|x| x.to_string_lossy().to_lowercase()) == Some("mp3".to_string()) {
                mp3 = Some(p);
                break;
            }
        }
    }
    let src_file = match mp3 {
        Some(p) => p,
        None => {
            let _ = std::fs::remove_dir_all(&tmp_dir);
            return Err("yt-dlp: mp3 не найден".to_string());
        }
    };
    let bytes = std::fs::read(&src_file).map_err(|e| e.to_string())?;
    let _ = std::fs::remove_dir_all(&tmp_dir);
    if bytes.len() > MAX_BYTES || bytes.len() < MIN_BYTES {
        return Err("bad size".to_string());
    }
    if !looks_like_mp3(&bytes) {
        return Err("not mp3".to_string());
    }
    let hash = hex::encode(Sha256::digest(&bytes));
    let dest = finalize_bytes(&bytes, dest_dir, base_name).map_err(|e| e.to_string())?;
    Ok((dest, hash))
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

fn finalize_bytes(bytes: &[u8], dest_dir: &Path, base_name: &str) -> Result<PathBuf, String> {
    std::fs::create_dir_all(dest_dir).map_err(|e| e.to_string())?;
    let base = crate::safe_filename(base_name);
    let mut dest = dest_dir.join(format!("{} (Full).mp3", base));
    let mut idx = 2;
    while dest.exists() {
        dest = dest_dir.join(format!("{} (Full {}).mp3", base, idx));
        idx += 1;
    }
    std::fs::write(&dest, bytes).map_err(|e| e.to_string())?;
    Ok(dest)
}

async fn download_to_file(
    http: &Client,
    url: &str,
    dest_dir: &Path,
    job_id: &str,
    source: &str,
    base_name: &str,
    headers: &[(&str, &str)],
) -> Result<(PathBuf, String), String> {
    let mut req = http.get(url).header("User-Agent", UA);
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let resp = req.send().await.map_err(|e| e.to_string())?;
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

type SearchFut = Pin<Box<dyn Future<Output = (String, Result<Vec<Candidate>, String>)> + Send>>;

/// v1.3: parallel search across sources, per-source status, sequential download by priority.
/// Sources: zaycev, soundcloud, archive, musify, hitmo, yt-dlp (Windows), cobalt.
pub async fn find_and_download(
    http: &Client,
    artist: &str,
    title: &str,
    official_sec: i32,
    dest_dir: &Path,
    job_id: &str,
    log: &(dyn Fn(String) + Send + Sync),
    cobalt_url: &str,
    cobalt_key: &str,
) -> FullTrackLookup {
    let mut status: HashMap<String, String> = HashMap::new();
    let attempts_of = |status: &HashMap<String, String>| -> String {
        SOURCE_ORDER
            .iter()
            .map(|s| format!("{}:{}", s, status.get(*s).map(|x| x.as_str()).unwrap_or("skip")))
            .collect::<Vec<_>>()
            .join(";")
    };
    if title.trim().is_empty() {
        return FullTrackLookup {
            outcome: Err("no title".to_string()),
            attempts: String::new(),
        };
    }
    let base_name = format!("{} - {}", artist, title);

    // Phase 1: parallel search
    let mut futs: Vec<SearchFut> = Vec::new();
    for src in SOURCE_ORDER {
        let http2 = http.clone();
        let artist_s = artist.to_string();
        let title_s = title.to_string();
        let cobalt_ready = !cobalt_url.trim().is_empty();
        futs.push(Box::pin(async move {
            let res = match src {
                "zaycev" => search_zaycev(&http2, &artist_s, &title_s).await,
                "musify" => search_generic(&http2, "musify", &artist_s, &title_s).await,
                "hitmo" => search_generic(&http2, "hitmo", &artist_s, &title_s).await,
                "soundcloud" => search_soundcloud(&http2, &artist_s, &title_s).await,
                "archive" => search_archive(&http2, &artist_s, &title_s).await,
                "cobalt" => {
                    if cobalt_ready {
                        search_youtube(&http2, &artist_s, &title_s).await
                    } else {
                        Err("skip".to_string())
                    }
                }
                "ytdlp" => Ok(Vec::new()),
                _ => Ok(Vec::new()),
            };
            (src.to_string(), res)
        }));
    }
    let results = join_all(futs).await;

    let mut found: HashMap<String, Vec<Candidate>> = HashMap::new();
    for (src, res) in results {
        if src == "ytdlp" {
            status.insert(src, "ready".to_string());
            continue;
        }
        match res {
            Err(e) => {
                let st = classify_err(&e);
                if st != "skip" {
                    log(format!("[#{}] Full: {} — {} ({})", job_id, src, st, e.chars().take(80).collect::<String>()));
                }
                status.insert(src, st.to_string());
            }
            Ok(cands) => {
                let mut good: Vec<Candidate> = cands
                    .into_iter()
                    .filter(|c| c.download_enabled && matches(c, artist, title, official_sec))
                    .collect();
                good.sort_by(|a, b| b.bitrate.cmp(&a.bitrate).then(b.duration_sec.cmp(&a.duration_sec)));
                if good.is_empty() {
                    status.insert(src, "absent".to_string());
                } else {
                    found.insert(src.clone(), good);
                    status.insert(src, "found".to_string());
                }
            }
        }
    }

    // Phase 2: download by priority order
    for src in SOURCE_ORDER {
        let st = status.get(src).map(|s| s.as_str()).unwrap_or("skip");
        if src == "ytdlp" {
            if st != "ready" {
                continue;
            }
            match download_ytdlp(http, artist, title, official_sec, dest_dir, job_id, &base_name, log).await {
                Ok((path, sha256)) => {
                    status.insert(src.to_string(), "ok".to_string());
                    log(format!("[#{}] Full: скачано через yt-dlp", job_id));
                    return FullTrackLookup {
                        outcome: Ok(FullTrackOutcome {
                            path,
                            sha256,
                            source: "ytdlp".to_string(),
                            duration_sec: official_sec,
                        }),
                        attempts: attempts_of(&status),
                    };
                }
                Err(e) => {
                    let c = classify_err(&e);
                    status.insert(src.to_string(), c.to_string());
                    log(format!("[#{}] Full: ytdlp — {} ({})", job_id, c, e.chars().take(80).collect::<String>()));
                }
            }
            continue;
        }
        if st != "found" {
            continue;
        }
        let cands = match found.get(src) {
            Some(v) => v.clone(),
            None => continue,
        };
        for c in cands.into_iter().take(2) {
            let res = match src {
                "zaycev" => download_zaycev(http, &c, dest_dir, job_id, &base_name).await,
                "musify" => download_generic(http, "musify", &c, dest_dir, job_id, &base_name).await,
                "hitmo" => download_generic(http, "hitmo", &c, dest_dir, job_id, &base_name).await,
                "soundcloud" => download_soundcloud(http, &c, dest_dir, job_id, &base_name).await,
                "archive" => download_to_file(http, &c.url, dest_dir, job_id, "archive", &base_name, &[]).await,
                "cobalt" => download_cobalt(http, &c, dest_dir, job_id, &base_name, cobalt_url, cobalt_key).await,
                _ => Err("unknown source".to_string()),
            };
            match res {
                Ok((path, sha256)) => {
                    status.insert(src.to_string(), "ok".to_string());
                    log(format!(
                        "[#{}] Full: найден {} — {} ({}, {}kbps)",
                        job_id, c.artist, c.title, src, c.bitrate
                    ));
                    return FullTrackLookup {
                        outcome: Ok(FullTrackOutcome {
                            path,
                            sha256,
                            source: src.to_string(),
                            duration_sec: c.duration_sec,
                        }),
                        attempts: attempts_of(&status),
                    };
                }
                Err(e) => {
                    let cl = classify_err(&e);
                    status.insert(src.to_string(), cl.to_string());
                    log(format!(
                        "[#{}] Full: {} кандидат не скачался: {}",
                        job_id,
                        src,
                        e.chars().take(80).collect::<String>()
                    ));
                }
            }
        }
    }

    let attempts = attempts_of(&status);
    log(format!("[#{}] Full источники: {}", job_id, attempts));
    FullTrackLookup {
        outcome: Err(format!("не найдено ({})", attempts)),
        attempts,
    }
}
