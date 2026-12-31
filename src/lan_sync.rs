use crate::{data_dir, now_ms, safe_filename, AccessMode, Backend, QueueItem, QueueStatus};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    io::{Read, Seek, SeekFrom},
    net::UdpSocket,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

pub const PROTOCOL_VERSION: u32 = 1;
pub const DEFAULT_SYNC_PORT: u16 = 17845;
pub const DISCOVERY_PORT: u16 = 17846;
const DISCOVERY_MAGIC: &str = "TIKTOK_MP3_DISCOVER_V1";
const MAX_REQUEST_BYTES: usize = 2 * 1024 * 1024; // 2 MB limit
const MAX_BLOB_BYTES: usize = 64 * 1024 * 1024; // 64 MB for MP3 uploads from phone
const STREAM_CHUNK_BYTES: usize = 64 * 1024;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SyncRequest {
    #[serde(default)]
    device_id: String,
    #[serde(default)]
    device_name: String,
    #[serde(default)]
    items: Vec<QueueItem>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct SyncResponse {
    protocol_version: u32,
    server_time_ms: i64,
    device_id: String,
    device_name: String,
    items: Vec<QueueItem>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CommandRequest {
    action: String,
    #[serde(default)]
    item_id: String,
}

/// Safe non-secret config subset synced over LAN (never exposes bot_token or audd_token).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SafeSyncConfig {
    pub queue_mode: bool,
    #[serde(default)]
    pub auto_process: bool,
    pub recognize_tracks: bool,
    pub reply_status: bool,
    pub access_mode: String,
    pub access_list: String,
    #[serde(default = "default_find_full_track")]
    pub find_full_track: bool,
}

fn default_find_full_track() -> bool {
    true
}

/// Instant local LAN IPv4 discovery (UDP route lookup, sends zero packets).
pub fn detect_lan_ip() -> String {
    if let Ok(sock) = UdpSocket::bind("0.0.0.0:0") {
        if sock.connect("8.8.8.8:80").is_ok() {
            if let Ok(addr) = sock.local_addr() {
                return addr.ip().to_string();
            }
        }
    }
    "127.0.0.1".to_string()
}

pub fn build_pairing_uri(host: &str, port: u16, token: &str, name: &str, device_id: &str) -> String {
    format!(
        "tiktokmp3://pair?host={}&port={}&token={}&name={}&id={}",
        urlencoding::encode(host),
        port,
        urlencoding::encode(token),
        urlencoding::encode(name),
        urlencoding::encode(device_id),
    )
}

/// Constant-time comparison to avoid timing leaks on the pairing token.
fn token_matches(expected: &str, got: &str) -> bool {
    let a = expected.as_bytes();
    let b = got.as_bytes();
    if a.is_empty() || a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn is_valid_sha256(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// LWW merge with tombstones (deletedAtMs > 0 wins if newer or equal).
pub fn merge_queue_items(local: &mut Vec<QueueItem>, incoming: Vec<QueueItem>) -> usize {
    let mut by_id: HashMap<String, usize> = HashMap::with_capacity(local.len());
    for (idx, it) in local.iter().enumerate() {
        by_id.insert(it.id.clone(), idx);
    }

    let mut changed = 0usize;
    for rem in incoming {
        if rem.id.is_empty() {
            continue;
        }
        if let Some(&idx) = by_id.get(&rem.id) {
            let cur = &mut local[idx];
            if rem.updated_at_ms > cur.updated_at_ms
                || (rem.updated_at_ms == cur.updated_at_ms && rem.deleted_at_ms > cur.deleted_at_ms)
            {
                let keep_local_path = if rem.local_path.is_empty() && !cur.local_path.is_empty() {
                    cur.local_path.clone()
                } else {
                    rem.local_path.clone()
                };
                let keep_full_path = if rem.full_track_path.is_empty() && !cur.full_track_path.is_empty() {
                    cur.full_track_path.clone()
                } else {
                    rem.full_track_path.clone()
                };
                *cur = rem;
                cur.local_path = keep_local_path;
                cur.full_track_path = keep_full_path;
                changed += 1;
            }
        } else {
            by_id.insert(rem.id.clone(), local.len());
            local.push(rem);
            changed += 1;
        }
    }

    local.sort_by(|a, b| b.added_at_ms.cmp(&a.added_at_ms));
    let cutoff = now_ms() - 7 * 24 * 60 * 60 * 1000;
    local.retain(|it| it.deleted_at_ms == 0 || it.deleted_at_ms >= cutoff);
    if local.len() > 200 {
        local.truncate(200);
    }
    changed
}

fn spawn_discovery_beacon(backend: Arc<Backend>, sync_port: u16) {
    std::thread::spawn(move || {
        let sock = match UdpSocket::bind(("0.0.0.0", DISCOVERY_PORT)) {
            Ok(s) => s,
            Err(_) => return,
        };
        let _ = sock.set_broadcast(true);
        let mut buf = [0u8; 256];
        loop {
            match sock.recv_from(&mut buf) {
                Ok((len, src)) => {
                    let msg = String::from_utf8_lossy(&buf[..len]);
                    if msg.trim() == DISCOVERY_MAGIC {
                        let cfg = backend.config.lock().unwrap().clone();
                        let reply = json!({
                            "app": "tiktok-mp3-bot",
                            "role": "windows",
                            "deviceId": cfg.device_id,
                            "deviceName": cfg.device_name,
                            "port": sync_port,
                            "protocol": PROTOCOL_VERSION,
                        })
                        .to_string();
                        let _ = sock.send_to(reply.as_bytes(), src);
                    }
                }
                Err(_) => {
                    std::thread::sleep(std::time::Duration::from_millis(200));
                }
            }
        }
    });
}

pub fn spawn_server(backend: Arc<Backend>, port: u16) {
    spawn_discovery_beacon(backend.clone(), port);
    let b = backend.clone();
    backend.rt.spawn(async move {
        let bind_addr = format!("0.0.0.0:{}", port);
        let listener = match TcpListener::bind(&bind_addr).await {
            Ok(l) => {
                b.log(format!("LAN Sync слушает {}:{}", detect_lan_ip(), port));
                b.snap.lock().unwrap().lan_listening = true;
                l
            }
            Err(e) => {
                b.log(format!("LAN Sync не запустился ({}): {}", bind_addr, e));
                b.snap.lock().unwrap().lan_listening = false;
                return;
            }
        };

        loop {
            match listener.accept().await {
                Ok((stream, _peer)) => {
                    let b_conn = b.clone();
                    tokio::spawn(async move {
                        let _ = handle_conn(b_conn, stream).await;
                    });
                }
                Err(_) => {
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                }
            }
        }
    });
}

async fn read_http_request(
    stream: &mut TcpStream,
) -> Option<(String, String, HashMap<String, String>, Vec<u8>)> {
    let mut buf = Vec::with_capacity(8192);
    let mut chunk = [0u8; 4096];
    let header_end: usize;

    loop {
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            header_end = pos + 4;
            break;
        }
        if buf.len() > 64 * 1024 {
            return None;
        }
    }

    let header_str = std::str::from_utf8(&buf[..header_end - 4]).ok()?;
    let mut lines = header_str.lines();
    let req_line = lines.next()?;
    let mut parts = req_line.split_whitespace();
    let method = parts.next()?.to_string();
    let path = parts.next()?.split('?').next().unwrap_or("/").to_string();

    let mut headers = HashMap::new();
    let mut content_len = 0usize;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim().to_string();
            if key == "content-length" {
                content_len = val.parse().unwrap_or(0);
            }
            headers.insert(key, val);
        }
    }

    let body_limit = if method == "POST" && path == "/api/v1/blobs" {
        MAX_BLOB_BYTES
    } else {
        MAX_REQUEST_BYTES
    };
    if content_len > body_limit {
        return None;
    }

    let mut body = buf[header_end..].to_vec();
    while body.len() < content_len {
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..n]);
        if body.len() > body_limit {
            return None;
        }
    }
    body.truncate(content_len);
    Some((method, path, headers, body))
}

async fn write_json(stream: &mut TcpStream, status: u16, status_text: &str, payload: &str) {
    let resp = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: application/json; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        status,
        status_text,
        payload.len(),
        payload
    );
    let _ = stream.write_all(resp.as_bytes()).await;
}

/// Streams a local MP3 file with optional HTTP Range (206 Partial Content) support.
async fn stream_file_with_range(
    stream: &mut TcpStream,
    file_path: &Path,
    range_header: Option<&str>,
) {
    let Ok(meta) = std::fs::metadata(file_path) else {
        write_json(stream, 404, "Not Found", r#"{"error":"file missing"}"#).await;
        return;
    };
    let total = meta.len();
    if total == 0 {
        write_json(stream, 404, "Not Found", r#"{"error":"empty file"}"#).await;
        return;
    }

    let mut start: u64 = 0;
    let mut end: u64 = total - 1;
    let mut is_partial = false;

    if let Some(rh) = range_header {
        if let Some(spec) = rh.strip_prefix("bytes=") {
            if let Some((a, b)) = spec.split_once('-') {
                if let Ok(s) = a.trim().parse::<u64>() {
                    if s < total {
                        start = s;
                        if let Ok(e) = b.trim().parse::<u64>() {
                            end = e.min(total - 1);
                        }
                        if start <= end {
                            is_partial = true;
                        }
                    }
                }
            }
        }
    }

    let content_len = end - start + 1;
    let header = if is_partial {
        format!(
            "HTTP/1.1 206 Partial Content\r\nContent-Type: audio/mpeg\r\nAccept-Ranges: bytes\r\nContent-Range: bytes {}-{}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            start, end, total, content_len
        )
    } else {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: audio/mpeg\r\nAccept-Ranges: bytes\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            total
        )
    };
    if stream.write_all(header.as_bytes()).await.is_err() {
        return;
    }

    let Ok(mut file) = std::fs::File::open(file_path) else {
        return;
    };
    if file.seek(SeekFrom::Start(start)).is_err() {
        return;
    }

    let mut remaining = content_len;
    let mut buf = vec![0u8; STREAM_CHUNK_BYTES];
    while remaining > 0 {
        let to_read = (buf.len() as u64).min(remaining) as usize;
        match file.read(&mut buf[..to_read]) {
            Ok(0) => break,
            Ok(n) => {
                if stream.write_all(&buf[..n]).await.is_err() {
                    break;
                }
                remaining -= n as u64;
            }
            Err(_) => break,
        }
    }
}

fn access_mode_to_str(m: &AccessMode) -> &'static str {
    match m {
        AccessMode::All => "ALL",
        AccessMode::Whitelist => "WHITELIST",
        AccessMode::Blacklist => "BLACKLIST",
    }
}

fn str_to_access_mode(s: &str) -> AccessMode {
    match s.to_ascii_uppercase().as_str() {
        "WHITELIST" => AccessMode::Whitelist,
        "BLACKLIST" => AccessMode::Blacklist,
        _ => AccessMode::All,
    }
}

async fn handle_conn(backend: Arc<Backend>, mut stream: TcpStream) -> Result<(), ()> {
    let Some((method, path, headers, body)) = read_http_request(&mut stream).await else {
        return Ok(());
    };

    let cfg = backend.config.lock().unwrap().clone();
    if !cfg.lan_sync_enabled {
        write_json(&mut stream, 503, "Service Unavailable", r#"{"error":"sync disabled"}"#).await;
        return Ok(());
    }

    let got_token = headers
        .get("x-sync-token")
        .map(|s| s.as_str())
        .unwrap_or("");
    if !token_matches(&cfg.lan_sync_token, got_token) {
        write_json(&mut stream, 401, "Unauthorized", r#"{"error":"invalid token"}"#).await;
        return Ok(());
    }

    if method == "GET" && path.starts_with("/api/v1/blobs/") {
        let hash = path.trim_start_matches("/api/v1/blobs/").to_lowercase();
        if !is_valid_sha256(&hash) {
            write_json(&mut stream, 400, "Bad Request", r#"{"error":"invalid sha256"}"#).await;
            return Ok(());
        }
        let local_file = backend
            .disk
            .lock()
            .unwrap()
            .saved_hashes
            .get(&hash)
            .cloned();
        match local_file {
            Some(fp) => {
                let range_hdr = headers.get("range").map(|s| s.as_str());
                stream_file_with_range(&mut stream, Path::new(&fp), range_hdr).await;
            }
            None => {
                write_json(&mut stream, 404, "Not Found", r#"{"error":"blob not found"}"#).await;
            }
        }
        return Ok(());
    }

    match (method.as_str(), path.as_str()) {
        ("GET", "/api/v1/ping") => {
            let items = backend.active_queue_items();
            let pending = items
                .iter()
                .filter(|it| it.status == QueueStatus::Queued || it.status == QueueStatus::Error)
                .count();
            let snap = backend.snap.lock().unwrap().clone();
            let out = json!({
                "protocolVersion": PROTOCOL_VERSION,
                "deviceId": cfg.device_id,
                "deviceName": cfg.device_name,
                "queueCount": items.len(),
                "pendingCount": pending,
                "running": snap.running,
                "botUsername": snap.bot_username,
            })
            .to_string();
            write_json(&mut stream, 200, "OK", &out).await;
        }
        ("GET", "/api/v1/blobs") => {
            let list: Vec<_> = backend
                .disk
                .lock()
                .unwrap()
                .saved_hashes
                .iter()
                .filter_map(|(h, fp)| {
                    let p = Path::new(fp);
                    let meta = std::fs::metadata(p).ok()?;
                    let name = p
                        .file_name()
                        .map(|n| n.to_string_lossy().to_string())
                        .unwrap_or_default();
                    Some(json!({ "sha256": h, "size": meta.len(), "fileName": name }))
                })
                .collect();
            let out = json!({ "blobs": list }).to_string();
            write_json(&mut stream, 200, "OK", &out).await;
        }
        ("GET", "/api/v1/config") => {
            let safe = SafeSyncConfig {
                queue_mode: cfg.queue_mode,
                auto_process: cfg.auto_process,
                recognize_tracks: cfg.recognize_tracks,
                reply_status: cfg.reply_status,
                access_mode: access_mode_to_str(&cfg.access_mode).to_string(),
                access_list: cfg.access_list,
                find_full_track: cfg.find_full_track,
            };
            let out = serde_json::to_string(&safe).unwrap_or_else(|_| "{}".to_string());
            write_json(&mut stream, 200, "OK", &out).await;
        }
        ("POST", "/api/v1/config") => {
            let Ok(incoming) = serde_json::from_slice::<SafeSyncConfig>(&body) else {
                write_json(&mut stream, 400, "Bad Request", r#"{"error":"invalid json"}"#).await;
                return Ok(());
            };
            let mut next = cfg.clone();
            next.queue_mode = incoming.queue_mode;
            next.auto_process = incoming.auto_process;
            next.recognize_tracks = incoming.recognize_tracks;
            next.reply_status = incoming.reply_status;
            next.access_mode = str_to_access_mode(&incoming.access_mode);
            next.access_list = incoming.access_list;
            next.find_full_track = incoming.find_full_track;
            backend.save_config(next);
            backend.log("LAN Sync: применены безопасные настройки с телефона (токены не затронуты).");
            write_json(&mut stream, 200, "OK", r#"{"ok":true}"#).await;
        }
        ("POST", "/api/v1/queue/sync") => {
            let Ok(req) = serde_json::from_slice::<SyncRequest>(&body) else {
                write_json(&mut stream, 400, "Bad Request", r#"{"error":"invalid json"}"#).await;
                return Ok(());
            };
            let peer_label = if req.device_name.is_empty() {
                req.device_id.chars().take(8).collect::<String>()
            } else {
                req.device_name.clone()
            };
            let merged_items = {
                let mut q = backend.queue.lock().unwrap();
                let changed = merge_queue_items(&mut q, req.items);
                if changed > 0 {
                    backend.log(format!("LAN Sync ({}): обновлено записей: {}", peer_label, changed));
                }
                q.clone()
            };
            backend.persist_queue();
            {
                let mut s = backend.snap.lock().unwrap();
                s.lan_last_peer = peer_label;
                s.lan_last_sync_ms = now_ms();
            }
            backend.trigger_full_track_sweep();
            let out = serde_json::to_string(&SyncResponse {
                protocol_version: PROTOCOL_VERSION,
                server_time_ms: now_ms(),
                device_id: cfg.device_id,
                device_name: cfg.device_name,
                items: merged_items,
            })
            .unwrap_or_else(|_| "{}".to_string());
            write_json(&mut stream, 200, "OK", &out).await;
        }
        ("POST", "/api/v1/blobs") => {
            let hash = headers
                .get("x-blob-sha256")
                .map(|s| s.to_lowercase())
                .unwrap_or_default();
            if !is_valid_sha256(&hash) {
                write_json(&mut stream, 400, "Bad Request", r#"{"error":"invalid sha256 header"}"#).await;
                return Ok(());
            }
            let actual = hex::encode(Sha256::digest(&body));
            if actual != hash {
                write_json(&mut stream, 400, "Bad Request", r#"{"error":"sha256 mismatch"}"#).await;
                return Ok(());
            }
            let existing = backend
                .disk
                .lock()
                .unwrap()
                .saved_hashes
                .get(&hash)
                .cloned()
                .filter(|p| Path::new(p).exists());
            let path_s = if let Some(p) = existing {
                p
            } else {
                let raw_name = headers
                    .get("x-blob-name")
                    .cloned()
                    .unwrap_or_else(|| format!("{}.mp3", &hash[..12]));
                let stem = raw_name.trim_end_matches(".mp3").to_string();
                let base = safe_filename(&stem);
                let dir = if cfg.save_dir.trim().is_empty() {
                    data_dir().join("blobs")
                } else {
                    PathBuf::from(&cfg.save_dir)
                };
                if std::fs::create_dir_all(&dir).is_err() {
                    write_json(&mut stream, 500, "Internal Server Error", r#"{"error":"cannot create dir"}"#).await;
                    return Ok(());
                }
                let mut dest = dir.join(format!("{}.mp3", base));
                let mut idx = 2;
                while dest.exists() {
                    dest = dir.join(format!("{} ({}).mp3", base, idx));
                    idx += 1;
                }
                if std::fs::write(&dest, &body).is_err() {
                    write_json(&mut stream, 500, "Internal Server Error", r#"{"error":"write failed"}"#).await;
                    return Ok(());
                }
                dest.to_string_lossy().to_string()
            };
            backend
                .disk
                .lock()
                .unwrap()
                .saved_hashes
                .insert(hash.clone(), path_s.clone());
            backend.persist_state();
            {
                let mut q = backend.queue.lock().unwrap();
                for it in q.iter_mut() {
                    if it.deleted_at_ms == 0 && it.full_track_sha256 == hash {
                        it.full_track_path = path_s.clone();
                        it.full_track_status = "done".to_string();
                        it.updated_at_ms = now_ms();
                    }
                }
            }
            backend.persist_queue();
            backend.log(format!("LAN Sync: принят MP3 с телефона ({} КБ)", body.len() / 1024));
            let out = json!({"ok": true, "sha256": hash, "path": path_s}).to_string();
            write_json(&mut stream, 200, "OK", &out).await;
        }
        ("POST", "/api/v1/command") => {
            let Ok(cmd) = serde_json::from_slice::<CommandRequest>(&body) else {
                write_json(&mut stream, 400, "Bad Request", r#"{"error":"invalid json"}"#).await;
                return Ok(());
            };
            match cmd.action.as_str() {
                "download_one" if !cmd.item_id.is_empty() => {
                    backend.log(format!(
                        "LAN команда: скачать на ПК ({})",
                        &cmd.item_id.chars().take(8).collect::<String>()
                    ));
                    backend.trigger_download_one(cmd.item_id);
                    write_json(&mut stream, 200, "OK", r#"{"ok":true,"action":"download_one"}"#).await;
                }
                "download_all" => {
                    backend.log("LAN команда: скачать всю очередь на ПК");
                    backend.trigger_download_all();
                    write_json(&mut stream, 200, "OK", r#"{"ok":true,"action":"download_all"}"#).await;
                }
                "clear_queue" => {
                    backend.log("LAN команда: очистить очередь");
                    backend.queue_clear_all();
                    write_json(&mut stream, 200, "OK", r#"{"ok":true,"action":"clear_queue"}"#).await;
                }
                "bot_start" => {
                    backend.log("LAN команда: принять эстафету Telegram-бота на ПК");
                    backend.start_bot();
                    write_json(&mut stream, 200, "OK", r#"{"ok":true,"action":"bot_start"}"#).await;
                }
                "bot_stop" => {
                    backend.log("LAN команда: остановить Telegram-бота на ПК (передача на телефон)");
                    backend.stop_bot();
                    write_json(&mut stream, 200, "OK", r#"{"ok":true,"action":"bot_stop"}"#).await;
                }
                _ => {
                    write_json(&mut stream, 400, "Bad Request", r#"{"error":"unknown action"}"#).await;
                }
            }
        }
        _ => {
            write_json(&mut stream, 404, "Not Found", r#"{"error":"not found"}"#).await;
        }
    }
    Ok(())
}
