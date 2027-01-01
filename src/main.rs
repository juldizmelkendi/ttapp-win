#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod full_track;
mod lan_sync;
mod shazam;

use chrono::Local;
use eframe::egui;
use rand::RngCore;
use regex::Regex;
use reqwest::{multipart, Client};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    fs,
    io::Read,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{watch, Mutex as TokioMutex};
use tray_icon::{
    menu::{Menu, MenuEvent, MenuItem},
    Icon, TrayIcon, TrayIconBuilder,
};

const APP_VERSION: &str = env!("CARGO_PKG_VERSION");
const DEFAULT_AUDD_TOKEN: &str = match option_env!("AUDD_DEFAULT_TOKEN") { Some(v) => v, None => "" };
const TIKWM_MIN_INTERVAL_MS: u64 = 1500;
const CDN_REFRESH_AGE_MS: i64 = 20 * 60 * 1000;
const MAX_QUEUE_PERSIST: usize = 150;
const MAX_THUMB_BYTES: usize = 200 * 1024;
const AUDD_PREFIX_BYTES: usize = 1_800_000;
const UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

// ── Дія × YouTube Dark × Google Gemini Palette ────────────────────────────────
mod palette {
    use eframe::egui::Color32;

    pub const BG: Color32 = Color32::from_rgb(9, 9, 13); // #09090D OLED
    pub const SURFACE: Color32 = Color32::from_rgb(18, 18, 24); // #121218
    pub const CARD: Color32 = Color32::from_rgb(26, 26, 35); // #1A1A23
    pub const ELEVATED: Color32 = Color32::from_rgb(36, 36, 48); // #242430
    pub const BORDER: Color32 = Color32::from_rgb(44, 44, 58); // #2C2C3A
    pub const TEXT: Color32 = Color32::from_rgb(242, 244, 248);
    pub const MUTED: Color32 = Color32::from_rgb(148, 154, 170);
    pub const GEMINI_BLUE: Color32 = Color32::from_rgb(138, 180, 248); // #8AB4F8
    pub const GEMINI_LAVENDER: Color32 = Color32::from_rgb(179, 157, 219); // #B39DDB
    pub const GREEN: Color32 = Color32::from_rgb(52, 211, 153); // #34D399
    pub const GREEN_BG: Color32 = Color32::from_rgb(18, 46, 38);
    pub const RED: Color32 = Color32::from_rgb(248, 113, 113); // #F87171
    pub const RED_BG: Color32 = Color32::from_rgb(58, 24, 28);
    pub const AMBER: Color32 = Color32::from_rgb(251, 191, 36); // #FBBF24
    pub const BLUE_BG: Color32 = Color32::from_rgb(24, 38, 66);
    pub const DARK_TEXT: Color32 = Color32::from_rgb(12, 16, 24);
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
enum AccessMode {
    All,
    Whitelist,
    Blacklist,
}

impl Default for AccessMode {
    fn default() -> Self {
        AccessMode::All
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum QueueStatus {
    Queued,
    Working,
    Done,
    Error,
}

impl Default for QueueStatus {
    fn default() -> Self {
        QueueStatus::Queued
    }
}

impl QueueStatus {
    fn label(&self) -> &'static str {
        match self {
            QueueStatus::Queued => "В очереди",
            QueueStatus::Working => "Загрузка...",
            QueueStatus::Done => "Готово",
            QueueStatus::Error => "Ошибка",
        }
    }
}

/// Sync-ready QueueItem (parity with Android QueueStore.kt + fields for LAN P2P sync).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct QueueItem {
    #[serde(default = "make_uuid")]
    id: String,
    #[serde(default)]
    job_id: String,
    #[serde(default)]
    chat_id: String,
    #[serde(default)]
    user_id: String,
    #[serde(default)]
    message_id: i64,
    #[serde(default)]
    sent_message_id: i64,
    #[serde(default)]
    tiktok_url: String,
    #[serde(default)]
    norm_url: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    artist: String,
    #[serde(default)]
    album: String,
    #[serde(default)]
    duration_sec: i32,
    #[serde(default)]
    cover_url: String,
    #[serde(default)]
    audio_url: String,
    #[serde(default)]
    video_url: String,
    #[serde(default)]
    status: QueueStatus,
    #[serde(default)]
    error_note: String,
    #[serde(default)]
    sha256: String,
    #[serde(default)]
    local_path: String,
    #[serde(default = "now_ms")]
    added_at_ms: i64,
    #[serde(default = "now_ms")]
    updated_at_ms: i64,
    #[serde(default)]
    deleted_at_ms: i64,
    #[serde(default = "default_origin_device")]
    origin_device: String,
    // v1.1 parity with Android QueueStore.kt (history fields)
    #[serde(default)]
    downloaded_at_ms: i64,
    #[serde(default)]
    file_uri: String,
    // v1.1 Full-track pipeline (camelCase parity with Android)
    #[serde(default)]
    official_duration_sec: i32,
    #[serde(default)]
    full_track_status: String,
    #[serde(default)]
    full_track_source: String,
    #[serde(default)]
    full_track_sha256: String,
    #[serde(default)]
    full_track_path: String,
    #[serde(default)]
    full_track_duration_sec: i32,
    #[serde(default)]
    full_track_note: String,
    #[serde(default)]
    recognized: bool,
    // v1.3 per-source full-track status: "zaycev:absent;soundcloud:ok;..."
    #[serde(default)]
    full_track_attempts: String,
}

fn default_origin_device() -> String {
    "windows".to_string()
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct UserRecord {
    #[serde(default)]
    user_id: String,
    #[serde(default)]
    username: String,
    #[serde(default)]
    display_name: String,
    #[serde(default)]
    links_count: u64,
    #[serde(default)]
    sent_count: u64,
    #[serde(default)]
    error_count: u64,
    #[serde(default)]
    ignored_count: u64,
    #[serde(default)]
    last_seen_ms: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct BotConfig {
    #[serde(default)]
    bot_token: String,
    #[serde(default)]
    save_dir: String,
    #[serde(default)]
    auto_start: bool,
    #[serde(default)]
    win_autostart_prompted: bool,
    #[serde(default)]
    win_autostart_enabled: bool,
    #[serde(default = "default_true")]
    minimize_to_tray: bool,
    #[serde(default = "default_true")]
    queue_mode: bool,
    #[serde(default)]
    auto_process: bool,
    #[serde(default)]
    access_mode: AccessMode,
    #[serde(default)]
    access_list: String,
    #[serde(default = "default_true")]
    recognize_tracks: bool,
    #[serde(default = "default_true")]
    find_full_track: bool,
    #[serde(default = "default_true")]
    reply_status: bool,
    #[serde(default = "default_audd_token")]
    audd_token: String,
    #[serde(default)]
    github_repo: String,
    #[serde(default = "make_uuid")]
    device_id: String,
    #[serde(default = "default_device_name")]
    device_name: String,
    #[serde(default = "default_true")]
    lan_sync_enabled: bool,
    #[serde(default = "default_sync_port")]
    lan_sync_port: u16,
    #[serde(default = "make_sync_token")]
    lan_sync_token: String,
    // v1.3: optional self-hosted cobalt instance (YouTube -> MP3 for full tracks)
    #[serde(default)]
    cobalt_api_url: String,
    #[serde(default)]
    cobalt_api_key: String,
}

fn default_sync_port() -> u16 {
    lan_sync::DEFAULT_SYNC_PORT
}

fn make_sync_token() -> String {
    let mut b = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut b);
    hex::encode(b)
}

fn default_true() -> bool {
    true
}

fn default_audd_token() -> String {
    DEFAULT_AUDD_TOKEN.to_string()
}

fn default_device_name() -> String {
    std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .unwrap_or_else(|_| "Windows PC".to_string())
}

impl Default for BotConfig {
    fn default() -> Self {
        Self {
            bot_token: String::new(),
            save_dir: String::new(),
            auto_start: false,
            win_autostart_prompted: false,
            win_autostart_enabled: false,
            minimize_to_tray: true,
            queue_mode: true,
            auto_process: false,
            access_mode: AccessMode::All,
            access_list: String::new(),
            recognize_tracks: true,
            find_full_track: true,
            reply_status: true,
            audd_token: DEFAULT_AUDD_TOKEN.to_string(),
            github_repo: String::new(),
            device_id: make_uuid(),
            device_name: default_device_name(),
            lan_sync_enabled: true,
            lan_sync_port: lan_sync::DEFAULT_SYNC_PORT,
            lan_sync_token: make_sync_token(),
            cobalt_api_url: String::new(),
            cobalt_api_key: String::new(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
struct RuntimeDiskState {
    offset: i64,
    processed_ids: Vec<i64>,
    saved_hashes: HashMap<String, String>,
    #[serde(default)]
    msg_count: u64,
    #[serde(default)]
    unique_users: HashSet<String>,
    #[serde(default)]
    sent_count: u64,
    #[serde(default)]
    recognized_hits: u64,
    #[serde(default)]
    error_count: u64,
    #[serde(default)]
    ignored_count: u64,
}

#[derive(Clone, Debug)]
struct SharedSnapshot {
    running: bool,
    bot_username: String,
    bot_name: String,
    started_at: Option<Instant>,
    msg_count: u64,
    unique_users_count: u64,
    sent_count: u64,
    recognized_hits: u64,
    error_count: u64,
    ignored_count: u64,
    pending_tasks: usize,
    last_chat_id: String,
    last_username: String,
    logs: Vec<String>,
    update_status: String,
    update_url: String,
    audd_cooldown_remaining_min: u64,
    batch_downloading: bool,
    lan_listening: bool,
    lan_last_peer: String,
    lan_last_sync_ms: i64,
}

impl Default for SharedSnapshot {
    fn default() -> Self {
        Self {
            running: false,
            bot_username: String::new(),
            bot_name: String::new(),
            started_at: None,
            msg_count: 0,
            unique_users_count: 0,
            sent_count: 0,
            recognized_hits: 0,
            error_count: 0,
            ignored_count: 0,
            pending_tasks: 0,
            last_chat_id: String::new(),
            last_username: String::new(),
            logs: Vec::new(),
            update_status: format!("Текущая версия: v{}", APP_VERSION),
            update_url: String::new(),
            audd_cooldown_remaining_min: 0,
            batch_downloading: false,
            lan_listening: false,
            lan_last_peer: String::new(),
            lan_last_sync_ms: 0,
        }
    }
}

struct TikwmMeta {
    audio_url: String,
    video_url: String,
    cover_url: String,
    title: String,
    artist: String,
    album: String,
    duration_sec: i32,
}

struct RecognizerMatch {
    artist: String,
    title: String,
    album: String,
    apple_url: String,
    spotify_url: String,
}

struct UserWorker {
    lock: Arc<TokioMutex<()>>,
    queue: Arc<Mutex<VecDeque<Box<dyn FnOnce() + Send>>>>,
}

struct Backend {
    rt: tokio::runtime::Runtime,
    http: Client,
    tiktok_re: Regex,
    config_path: PathBuf,
    state_path: PathBuf,
    queue_path: PathBuf,
    users_path: PathBuf,
    config: Mutex<BotConfig>,
    disk: Mutex<RuntimeDiskState>,
    queue: Mutex<Vec<QueueItem>>,
    users: Mutex<HashMap<String, UserRecord>>,
    queue_msg_ids: Mutex<HashMap<String, i64>>,
    snap: Mutex<SharedSnapshot>,
    stop_tx: Mutex<Option<watch::Sender<bool>>>,
    inflight: Mutex<HashSet<i64>>,
    pending_tasks: Arc<AtomicUsize>,
    tikwm_limiter: TokioMutex<Option<Instant>>,
    user_locks: Mutex<HashMap<String, Arc<TokioMutex<()>>>>,
    audd_cooldown_until: Mutex<f64>,
    batch_lock: Arc<TokioMutex<()>>,
    full_sweep_busy: Arc<AtomicBool>,
}

pub(crate) fn data_dir() -> PathBuf {
    let base = std::env::var_os("USERPROFILE")
        .or_else(|| std::env::var_os("HOME"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    base.join(".tiktok_mp3_bot_native")
}

fn atomic_write_json<T: Serialize>(path: &Path, val: &T) {
    if let Some(parent) = path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let tmp = path.with_extension("json.tmp");
    if let Ok(bytes) = serde_json::to_vec_pretty(val) {
        if fs::write(&tmp, bytes).is_ok() {
            let _ = fs::rename(&tmp, path);
        }
    }
}

fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn make_job_id() -> String {
    let mut b = [0u8; 2];
    rand::thread_rng().fill_bytes(&mut b);
    hex::encode_upper(b)
}

fn make_uuid() -> String {
    let mut b = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut b);
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    format!(
        "{}-{}-{}-{}-{}",
        hex::encode(&b[0..4]),
        hex::encode(&b[4..6]),
        hex::encode(&b[6..8]),
        hex::encode(&b[8..10]),
        hex::encode(&b[10..16]),
    )
}

fn normalize_tiktok_url(url: &str) -> String {
    let trimmed = url.trim();
    let without_query = trimmed.split('?').next().unwrap_or(trimmed);
    without_query.trim_end_matches('/').to_lowercase()
}

fn format_duration(sec: i32) -> String {
    if sec <= 0 {
        return String::new();
    }
    format!("{}:{:02}", sec / 60, sec % 60)
}

fn dedupe_access_list(raw: &str) -> String {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for tok in raw.split(|c: char| c.is_whitespace() || c == ',' || c == ';') {
        let t = tok.trim();
        if t.is_empty() {
            continue;
        }
        let key = if t.chars().all(|c| c.is_ascii_digit() || c == '-') {
            t.to_string()
        } else {
            t.trim_start_matches('@').to_lowercase()
        };
        if seen.insert(key) {
            out.push(t.to_string());
        }
    }
    out.join("\n")
}

fn is_allowed(cfg: &BotConfig, chat_id: &str, user_id: &str, username: &str) -> bool {
    if cfg.access_mode == AccessMode::All {
        return true;
    }
    let mut ids = HashSet::new();
    let mut users = HashSet::new();
    for tok in cfg
        .access_list
        .split(|c: char| c.is_whitespace() || c == ',' || c == ';')
    {
        let t = tok.trim();
        if t.is_empty() {
            continue;
        }
        if let Some(u) = t.strip_prefix('@') {
            if !u.is_empty() {
                users.insert(u.to_lowercase());
            }
        } else if t.chars().all(|c| c.is_ascii_digit() || c == '-') {
            ids.insert(t.to_string());
        } else {
            users.insert(t.to_lowercase());
        }
    }
    let norm_u = username.trim_start_matches('@').to_lowercase();
    let matched = (!chat_id.is_empty() && ids.contains(chat_id))
        || (!user_id.is_empty() && ids.contains(user_id))
        || (!norm_u.is_empty() && users.contains(&norm_u));
    if cfg.access_mode == AccessMode::Whitelist {
        matched
    } else {
        !matched
    }
}

fn humanize_error(err: &str) -> &'static str {
    let low = err.to_lowercase();
    if ["cloudflare", "captcha", "403", "html", "блокир"]
        .iter()
        .any(|k| low.contains(k))
    {
        "Сервис TikTok временно блокирует запросы с этого подключения. Попробуй через минуту."
    } else if ["private", "unavailable", "not available", "deleted", "404"]
        .iter()
        .any(|k| low.contains(k))
    {
        "Это видео удалено, скрыто автором или закрыто приватностью."
    } else if ["geo", "country", "region"].iter().any(|k| low.contains(k)) {
        "Ролик недоступен в этом регионе."
    } else if ["rate", "limit", "429", "1 req", "too many"]
        .iter()
        .any(|k| low.contains(k))
    {
        "Сервис TikTok временно ограничил запросы. Подожди пару секунд."
    } else if ["timeout", "connection", "dns", "ssl"]
        .iter()
        .any(|k| low.contains(k))
    {
        "Пропала связь или сайт отвечает слишком долго."
    } else if ["too big", "413"].iter().any(|k| low.contains(k)) {
        "Файл слишком большой для Telegram (лимит 50 МБ)."
    } else {
        "Не получилось достать музыку из этого ролика. Попробуй ещё раз чуть позже."
    }
}

pub(crate) fn safe_filename(name: &str) -> String {
    let cleaned: String = name
        .chars()
        .map(|c| {
            if matches!(c, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*') || c.is_control() {
                '_'
            } else {
                c
            }
        })
        .collect();
    let t = cleaned.trim().trim_matches('.');
    if t.is_empty() {
        "tiktok_audio".to_string()
    } else {
        t.chars().take(90).collect()
    }
}

fn abs_tikwm_url(raw: &str) -> String {
    let t = raw.trim();
    if t.is_empty() {
        return String::new();
    }
    if t.starts_with("http://") || t.starts_with("https://") {
        t.to_string()
    } else if t.starts_with("//") {
        format!("https:{}", t)
    } else if t.starts_with('/') {
        format!("https://www.tikwm.com{}", t)
    } else {
        t.to_string()
    }
}

fn hash_file_streaming(path: &Path) -> Result<String, String> {
    let mut file = fs::File::open(path).map_err(|e| e.to_string())?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf).map_err(|e| e.to_string())?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

fn is_generic_match(artist: &str, title: &str) -> bool {
    let s = format!("{} {}", artist, title).to_lowercase();
    [
        "sleep", "white noise", "белый шум", "для сна", "звуки дождя", "rain", "relax",
        "медитаци", "nature", "природ", "asmr", "асмр", "lofi", "лоуфай", "study",
        "focus", "концентрац", "расслаб", "океан", "waves", "прибой",
    ]
    .iter()
    .any(|k| s.contains(k))
}

fn read_prefix_bytes(path: &Path, max_bytes: usize) -> Result<Vec<u8>, String> {
    let mut file = fs::File::open(path).map_err(|e| e.to_string())?;
    let mut out = Vec::with_capacity(max_bytes.min(256 * 1024));
    let mut chunk = [0u8; 64 * 1024];
    while out.len() < max_bytes {
        let remain = max_bytes - out.len();
        let to_read = chunk.len().min(remain);
        let n = file.read(&mut chunk[..to_read]).map_err(|e| e.to_string())?;
        if n == 0 {
            break;
        }
        out.extend_from_slice(&chunk[..n]);
    }
    Ok(out)
}

fn _unused_user_worker_check(_w: &UserWorker) {}

#[cfg(target_os = "windows")]
fn set_windows_autostart(enable: bool) -> Result<(), String> {
    let key = r"HKCU\Software\Microsoft\Windows\CurrentVersion\Run";
    let name = "TikTokMp3Bot";
    if enable {
        let exe = std::env::current_exe().map_err(|e| e.to_string())?;
        let val = format!("\"{}\"", exe.to_string_lossy());
        let out = std::process::Command::new("reg")
            .args(["add", key, "/v", name, "/t", "REG_SZ", "/d", &val, "/f"])
            .output()
            .map_err(|e| e.to_string())?;
        if out.status.success() {
            Ok(())
        } else {
            Err(String::from_utf8_lossy(&out.stderr).trim().to_string())
        }
    } else {
        let _ = std::process::Command::new("reg")
            .args(["delete", key, "/v", name, "/f"])
            .output();
        Ok(())
    }
}

#[cfg(not(target_os = "windows"))]
fn set_windows_autostart(_enable: bool) -> Result<(), String> {
    Ok(())
}

fn load_window_icon() -> Option<egui::IconData> {
    let rgba = include_bytes!("../assets/app_icon_64.rgba");
    if rgba.len() == 64 * 64 * 4 {
        Some(egui::IconData {
            rgba: rgba.to_vec(),
            width: 64,
            height: 64,
        })
    } else {
        None
    }
}

fn reveal_in_explorer(path: &str) {
    #[cfg(target_os = "windows")]
    {
        let win_path = path.replace('/', "\\");
        let _ = std::process::Command::new("explorer.exe")
            .arg("/select,")
            .arg(&win_path)
            .spawn();
    }
    #[cfg(not(target_os = "windows"))]
    {
        if let Some(parent) = Path::new(path).parent() {
            let _ = open::that(parent);
        }
    }
}

fn access_list_tokens(raw: &str) -> Vec<String> {
    raw.split(|c: char| c == ',' || c == '\n' || c == '\r' || c == ';' || c.is_whitespace())
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty())
        .collect()
}

fn access_list_contains(raw: &str, user_id: &str, username: &str) -> bool {
    let uname_norm = username.trim().trim_start_matches('@').to_lowercase();
    let uid = user_id.trim();
    access_list_tokens(raw).iter().any(|tok| {
        let t = tok.trim_start_matches('@').to_lowercase();
        (!uid.is_empty() && t == uid.to_lowercase())
            || (!uname_norm.is_empty() && t == uname_norm)
    })
}

fn access_list_set(raw: &str, user_id: &str, username: &str, add: bool) -> String {
    let uname_norm = username.trim().trim_start_matches('@').to_lowercase();
    let uid = user_id.trim();
    let mut kept: Vec<String> = access_list_tokens(raw)
        .into_iter()
        .filter(|tok| {
            let t = tok.trim_start_matches('@').to_lowercase();
            let match_id = !uid.is_empty() && t == uid.to_lowercase();
            let match_uname = !uname_norm.is_empty() && t == uname_norm;
            !(match_id || match_uname)
        })
        .collect();
    if add {
        if !uid.is_empty() {
            kept.push(uid.to_string());
        } else if !uname_norm.is_empty() {
            kept.push(format!("@{}", uname_norm));
        }
    }
    dedupe_access_list(&kept.join("\n"))
}

impl Backend {
    fn new() -> Arc<Self> {
        let dir = data_dir();
        let _ = fs::create_dir_all(dir.join("tmp"));
        let config_path = dir.join("config.json");
        let state_path = dir.join("state.json");
        let queue_path = dir.join("queue.json");
        let users_path = dir.join("users.json");

        let mut config: BotConfig = fs::read_to_string(&config_path)
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();
        if config.audd_token.trim().is_empty() {
            config.audd_token = DEFAULT_AUDD_TOKEN.to_string();
        }
        if config.device_id.trim().is_empty() {
            config.device_id = make_uuid();
        }
        if config.device_name.trim().is_empty() {
            config.device_name = default_device_name();
        }
        if config.lan_sync_token.trim().is_empty() {
            config.lan_sync_token = make_sync_token();
        }
        if config.lan_sync_port == 0 {
            config.lan_sync_port = lan_sync::DEFAULT_SYNC_PORT;
        }

        let disk: RuntimeDiskState = fs::read_to_string(&state_path)
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();
        let queue: Vec<QueueItem> = fs::read_to_string(&queue_path)
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();
        let users_vec: Vec<UserRecord> = fs::read_to_string(&users_path)
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();
        let mut users_map: HashMap<String, UserRecord> = HashMap::new();
        for u in users_vec {
            if !u.user_id.is_empty() {
                users_map.insert(u.user_id.clone(), u);
            }
        }

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .expect("tokio runtime");
        let http = Client::builder()
            .timeout(Duration::from_secs(90))
            .user_agent(format!("TikTokMp3Bot-Win/{}", APP_VERSION))
            .build()
            .expect("reqwest client");
        let tiktok_re =
            Regex::new(r"https?://(?:www\.|vm\.|vt\.|m\.)?tiktok\.com/\S+").expect("regex");

        let mut snap = SharedSnapshot::default();
        snap.msg_count = disk.msg_count;
        snap.unique_users_count = disk.unique_users.len() as u64;
        snap.sent_count = disk.sent_count;
        snap.recognized_hits = disk.recognized_hits;
        snap.error_count = disk.error_count;
        snap.ignored_count = disk.ignored_count;

        Arc::new(Self {
            rt,
            http,
            tiktok_re,
            config_path,
            state_path,
            queue_path,
            users_path,
            config: Mutex::new(config),
            disk: Mutex::new(disk),
            queue: Mutex::new(queue),
            users: Mutex::new(users_map),
            queue_msg_ids: Mutex::new(HashMap::new()),
            snap: Mutex::new(snap),
            stop_tx: Mutex::new(None),
            inflight: Mutex::new(HashSet::new()),
            pending_tasks: Arc::new(AtomicUsize::new(0)),
            tikwm_limiter: TokioMutex::new(None),
            user_locks: Mutex::new(HashMap::new()),
            audd_cooldown_until: Mutex::new(0.0),
            batch_lock: Arc::new(TokioMutex::new(())),
            full_sweep_busy: Arc::new(AtomicBool::new(false)),
        })
    }

    fn log(&self, msg: impl Into<String>) {
        let line = format!("[{}] {}", Local::now().format("%H:%M:%S"), msg.into());
        let mut s = self.snap.lock().unwrap();
        s.logs.insert(0, line);
        if s.logs.len() > 250 {
            s.logs.truncate(250);
        }
    }

    fn sync_snap_stats(&self) {
        let (mc, uu, sc, rh, ec, ic) = {
            let d = self.disk.lock().unwrap();
            (
                d.msg_count,
                d.unique_users.len() as u64,
                d.sent_count,
                d.recognized_hits,
                d.error_count,
                d.ignored_count,
            )
        };
        let cooldown = *self.audd_cooldown_until.lock().unwrap();
        let rem_min = if cooldown > now_secs() {
            ((cooldown - now_secs()) / 60.0).ceil() as u64
        } else {
            0
        };
        let mut s = self.snap.lock().unwrap();
        s.msg_count = mc;
        s.unique_users_count = uu;
        s.sent_count = sc;
        s.recognized_hits = rh;
        s.error_count = ec;
        s.ignored_count = ic;
        s.pending_tasks = self.pending_tasks.load(Ordering::Relaxed);
        s.audd_cooldown_remaining_min = rem_min;
    }

    fn save_config(&self, mut cfg: BotConfig) {
        cfg.bot_token = cfg.bot_token.trim().to_string();
        cfg.save_dir = cfg.save_dir.trim().to_string();
        cfg.access_list = dedupe_access_list(&cfg.access_list);
        cfg.audd_token = {
            let t = cfg.audd_token.trim();
            if t.is_empty() {
                DEFAULT_AUDD_TOKEN.to_string()
            } else {
                t.to_string()
            }
        };
        cfg.github_repo = cfg.github_repo.trim().to_string();
        atomic_write_json(&self.config_path, &cfg);
        *self.config.lock().unwrap() = cfg;
    }

    fn persist_state(&self) {
        let mut d = self.disk.lock().unwrap();
        if d.processed_ids.len() > 400 {
            let start = d.processed_ids.len() - 400;
            d.processed_ids = d.processed_ids[start..].to_vec();
        }
        atomic_write_json(&self.state_path, &*d);
        drop(d);
        self.sync_snap_stats();
    }

    fn persist_queue(&self) {
        let items = {
            let q = self.queue.lock().unwrap();
            q.iter().take(MAX_QUEUE_PERSIST).cloned().collect::<Vec<_>>()
        };
        atomic_write_json(&self.queue_path, &items);
    }

    fn persist_users(&self) {
        let mut list: Vec<UserRecord> = self.users.lock().unwrap().values().cloned().collect();
        list.sort_by(|a, b| b.last_seen_ms.cmp(&a.last_seen_ms));
        if list.len() > 500 {
            list.truncate(500);
        }
        atomic_write_json(&self.users_path, &list);
    }

    fn user_record_seen(
        &self,
        user_id: &str,
        username: &str,
        display_name: &str,
        links_delta: u64,
        ignored_delta: u64,
    ) {
        let uid = user_id.trim();
        if uid.is_empty() {
            return;
        }
        {
            let mut map = self.users.lock().unwrap();
            let entry = map.entry(uid.to_string()).or_insert_with(|| UserRecord {
                user_id: uid.to_string(),
                ..Default::default()
            });
            if !username.trim().is_empty() {
                entry.username = username.trim().trim_start_matches('@').to_string();
            }
            if !display_name.trim().is_empty() {
                entry.display_name = display_name.trim().to_string();
            }
            entry.links_count += links_delta;
            entry.ignored_count += ignored_delta;
            entry.last_seen_ms = now_ms();
        }
        self.persist_users();
    }

    fn user_record_sent(&self, user_id: &str) {
        let uid = user_id.trim();
        if uid.is_empty() {
            return;
        }
        {
            let mut map = self.users.lock().unwrap();
            let entry = map.entry(uid.to_string()).or_insert_with(|| UserRecord {
                user_id: uid.to_string(),
                ..Default::default()
            });
            entry.sent_count += 1;
            entry.last_seen_ms = now_ms();
        }
        self.persist_users();
    }

    fn user_record_error(&self, user_id: &str) {
        let uid = user_id.trim();
        if uid.is_empty() {
            return;
        }
        {
            let mut map = self.users.lock().unwrap();
            let entry = map.entry(uid.to_string()).or_insert_with(|| UserRecord {
                user_id: uid.to_string(),
                ..Default::default()
            });
            entry.error_count += 1;
            entry.last_seen_ms = now_ms();
        }
        self.persist_users();
    }

    fn users_list(&self) -> Vec<UserRecord> {
        let mut list: Vec<UserRecord> = self.users.lock().unwrap().values().cloned().collect();
        list.sort_by(|a, b| b.last_seen_ms.cmp(&a.last_seen_ms));
        list
    }

    fn reset_counters(&self) {
        {
            let mut d = self.disk.lock().unwrap();
            d.msg_count = 0;
            d.unique_users.clear();
            d.sent_count = 0;
            d.recognized_hits = 0;
            d.error_count = 0;
            d.ignored_count = 0;
        }
        self.persist_state();
        self.log("Счётчики сброшены.");
    }

    fn user_lock(&self, user_key: &str) -> Arc<TokioMutex<()>> {
        let mut map = self.user_locks.lock().unwrap();
        map.entry(user_key.to_string())
            .or_insert_with(|| Arc::new(TokioMutex::new(())))
            .clone()
    }

    fn is_running(&self) -> bool {
        self.snap.lock().unwrap().running
    }

    fn active_queue_items(&self) -> Vec<QueueItem> {
        self.queue
            .lock()
            .unwrap()
            .iter()
            .filter(|it| it.deleted_at_ms == 0)
            .cloned()
            .collect()
    }

    fn pending_queue_count(&self) -> usize {
        self.queue
            .lock()
            .unwrap()
            .iter()
            .filter(|it| {
                it.deleted_at_ms == 0
                    && (it.status == QueueStatus::Queued || it.status == QueueStatus::Error)
            })
            .count()
    }

    fn queue_add(&self, item: QueueItem) {
        {
            let mut q = self.queue.lock().unwrap();
            q.insert(0, item);
            if q.len() > MAX_QUEUE_PERSIST {
                q.truncate(MAX_QUEUE_PERSIST);
            }
        }
        self.persist_queue();
    }

    fn queue_update<F: FnOnce(&mut QueueItem)>(&self, id: &str, f: F) {
        {
            let mut q = self.queue.lock().unwrap();
            if let Some(it) = q.iter_mut().find(|x| x.id == id) {
                f(it);
                it.updated_at_ms = now_ms();
            }
        }
        self.persist_queue();
    }

    fn queue_soft_delete(&self, id: &str) {
        let ts = now_ms();
        {
            let mut q = self.queue.lock().unwrap();
            if let Some(it) = q.iter_mut().find(|x| x.id == id) {
                it.deleted_at_ms = ts;
                it.updated_at_ms = ts;
            }
        }
        self.persist_queue();
    }

    fn queue_clear_all(&self) {
        let ts = now_ms();
        {
            let mut q = self.queue.lock().unwrap();
            for it in q.iter_mut() {
                if it.deleted_at_ms == 0 {
                    it.deleted_at_ms = ts;
                    it.updated_at_ms = ts;
                }
            }
            // Trim old tombstones while keeping recent ones for sync
            let cutoff = ts - 7 * 24 * 60 * 60 * 1000;
            q.retain(|it| it.deleted_at_ms == 0 || it.deleted_at_ms >= cutoff);
        }
        self.persist_queue();
    }

    fn queue_clear_pending_for_chat(&self, chat_id: &str) -> usize {
        let ts = now_ms();
        let mut count = 0usize;
        {
            let mut q = self.queue.lock().unwrap();
            for it in q.iter_mut() {
                if it.deleted_at_ms == 0 && it.chat_id == chat_id && it.status != QueueStatus::Done
                {
                    it.deleted_at_ms = ts;
                    it.updated_at_ms = ts;
                    count += 1;
                }
            }
        }
        self.persist_queue();
        count
    }

    fn start_bot(self: &Arc<Self>) {
        if self.is_running() {
            return;
        }
        let cfg = self.config.lock().unwrap().clone();
        if cfg.bot_token.is_empty() {
            self.log("Вставь токен от @BotFather перед запуском.");
            return;
        }
        let this = self.clone();
        let (tx, mut rx) = watch::channel(false);
        self.rt.spawn(async move {
            let me = match tg_post(&this.http, &cfg.bot_token, "getMe", json!({})).await {
                Ok(v) => v,
                Err(e) => {
                    this.log(format!("Ошибка подключения к Telegram: {}", e));
                    return;
                }
            };
            let uname = me
                .get("username")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let fname = me
                .get("first_name")
                .and_then(|v| v.as_str())
                .unwrap_or("Bot")
                .to_string();
            {
                let mut s = this.snap.lock().unwrap();
                s.running = true;
                s.bot_username = uname.clone();
                s.bot_name = fname;
                s.started_at = Some(Instant::now());
            }
            *this.stop_tx.lock().unwrap() = Some(tx);
            this.log(format!("Бот запущен: @{}", uname));

            loop {
                if *rx.borrow() {
                    break;
                }
                let cfg = this.config.lock().unwrap().clone();
                let offset = this.disk.lock().unwrap().offset;
                let poll = tg_post(
                    &this.http,
                    &cfg.bot_token,
                    "getUpdates",
                    json!({
                        "offset": offset,
                        "timeout": 15,
                        "allowed_updates": ["message", "callback_query"]
                    }),
                );
                tokio::select! {
                    _ = rx.changed() => { break; }
                    res = poll => {
                        match res {
                            Ok(val) => {
                                if let Some(arr) = val.as_array() {
                                    for upd in arr {
                                        let upd_id = upd.get("update_id").and_then(|v| v.as_i64()).unwrap_or(0);
                                        let go = {
                                            let d = this.disk.lock().unwrap();
                                            let mut inf = this.inflight.lock().unwrap();
                                            if d.processed_ids.contains(&upd_id) || inf.contains(&upd_id) {
                                                false
                                            } else {
                                                inf.insert(upd_id);
                                                true
                                            }
                                        };
                                        if !go {
                                            continue;
                                        }
                                        if let Some(cb) = upd.get("callback_query").cloned() {
                                            let me_b = this.clone();
                                            let cfg_c = cfg.clone();
                                            tokio::spawn(async move {
                                                me_b.process_callback(upd_id, cfg_c, cb).await;
                                            });
                                        } else if let Some(msg) = upd.get("message").cloned() {
                                            let user_key = msg
                                                .get("from")
                                                .and_then(|f| f.get("id"))
                                                .and_then(|v| v.as_i64())
                                                .or_else(|| {
                                                    msg.get("chat")
                                                        .and_then(|c| c.get("id"))
                                                        .and_then(|v| v.as_i64())
                                                })
                                                .map(|n| n.to_string())
                                                .unwrap_or_else(|| "default".to_string());
                                            let me_b = this.clone();
                                            let cfg_c = cfg.clone();
                                            let ulock = this.user_lock(&user_key);
                                            this.pending_tasks.fetch_add(1, Ordering::Relaxed);
                                            this.sync_snap_stats();
                                            tokio::spawn(async move {
                                                let _guard = ulock.lock().await;
                                                me_b.process_message(upd_id, cfg_c, msg).await;
                                                me_b.pending_tasks.fetch_sub(1, Ordering::Relaxed);
                                                me_b.sync_snap_stats();
                                            });
                                        } else {
                                            this.mark_processed(upd_id);
                                        }
                                    }
                                }
                            }
                            Err(e) => {
                                this.log(format!("Сбой сети Telegram: {}", e));
                                tokio::time::sleep(Duration::from_secs(3)).await;
                            }
                        }
                    }
                }
            }
            {
                let mut s = this.snap.lock().unwrap();
                s.running = false;
                s.started_at = None;
            }
            *this.stop_tx.lock().unwrap() = None;
            this.inflight.lock().unwrap().clear();
            this.log("Бот остановлен.");
        });
    }

    fn mark_processed(&self, upd_id: i64) {
        {
            let mut d = self.disk.lock().unwrap();
            if upd_id + 1 > d.offset {
                d.offset = upd_id + 1;
            }
            d.processed_ids.push(upd_id);
        }
        self.inflight.lock().unwrap().remove(&upd_id);
        self.persist_state();
    }

    fn stop_bot(&self) {
        if let Some(tx) = self.stop_tx.lock().unwrap().take() {
            let _ = tx.send(true);
        }
    }

    /// v1.3: TikTok audio chain: tikwm (2 hosts) -> direct TikTok web page -> clear reasons.
    async fn fetch_tikwm_rate_limited(&self, tiktok_url: &str, job_id: &str) -> Result<TikwmMeta, String> {
        let mut reasons: Vec<String> = Vec::new();
        for host in ["www.tikwm.com", "tikwm.com"] {
            let attempts = if host == "www.tikwm.com" { 3 } else { 2 };
            match self.fetch_tikwm_host(host, tiktok_url, job_id, attempts).await {
                Ok(meta) => {
                    if !reasons.is_empty() {
                        self.log(format!("[#{}] Аудио получено через запасной источник {}. До этого: {}", job_id, host, reasons.join("; ")));
                    }
                    return Ok(meta);
                }
                Err(e) => {
                    reasons.push(format!("{}: {}", host, e));
                    self.log(format!("[#{}] Источник {} не сработал: {}", job_id, host, e));
                }
            }
        }
        match self.fetch_tiktok_web_meta(tiktok_url).await {
            Ok(meta) => {
                self.log(format!("[#{}] Аудио получено через запасной источник tiktok-web. До этого: {}", job_id, reasons.join("; ")));
                return Ok(meta);
            }
            Err(e) => {
                reasons.push(format!("tiktok-web: {}", e));
                self.log(format!("[#{}] Источник tiktok-web не сработал: {}", job_id, e));
            }
        }
        Err(reasons.join("; "))
    }

    async fn fetch_tiktok_web_meta(&self, tiktok_url: &str) -> Result<TikwmMeta, String> {
        let resp = self
            .http
            .get(tiktok_url)
            .header("User-Agent", UA)
            .header("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
            .header("Accept-Language", "en-US,en;q=0.9,ru;q=0.8")
            .send()
            .await
            .map_err(|e| e.to_string())?;
        if !resp.status().is_success() {
            return Err(format!("HTTP {}", resp.status()));
        }
        let html = resp.text().await.map_err(|e| e.to_string())?;
        let marker = "__UNIVERSAL_DATA_FOR_REHYDRATION__";
        let marker_pos = html.find(marker).ok_or_else(|| {
            if html.to_lowercase().contains("captcha") {
                "показывает проверку (captcha)".to_string()
            } else {
                "страница без данных ролика".to_string()
            }
        })?;
        let after = &html[marker_pos..];
        let gt = after.find('>').ok_or_else(|| "нет JSON-блока".to_string())?;
        let rest = &after[gt + 1..];
        let end = rest.find("</script>").ok_or_else(|| "нет конца JSON-блока".to_string())?;
        let root: Value = serde_json::from_str(&rest[..end]).map_err(|e| format!("JSON: {}", e))?;
        let item = root
            .get("__DEFAULT_SCOPE__")
            .and_then(|v| v.get("webapp.video-detail"))
            .and_then(|v| v.get("itemInfo"))
            .and_then(|v| v.get("itemStruct"))
            .ok_or_else(|| "ролик удалён или закрыт".to_string())?;
        let music = item.get("music").cloned().unwrap_or(Value::Null);
        let video = item.get("video").cloned().unwrap_or(Value::Null);
        let author = item.get("author").cloned().unwrap_or(Value::Null);
        let play_url = music.get("playUrl").and_then(|v| v.as_str()).unwrap_or("").to_string();
        if play_url.is_empty() {
            return Err("в ролике нет дорожки музыки".to_string());
        }
        let title = music
            .get("title")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .or_else(|| item.get("desc").and_then(|v| v.as_str()).filter(|s| !s.trim().is_empty()))
            .unwrap_or("TikTok Audio")
            .to_string();
        let artist = music
            .get("authorName")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .or_else(|| author.get("nickname").and_then(|v| v.as_str()))
            .unwrap_or("TikTok")
            .to_string();
        let cover_url = video
            .get("cover")
            .and_then(|v| v.as_str())
            .or_else(|| music.get("coverLarge").and_then(|v| v.as_str()))
            .unwrap_or("")
            .to_string();
        let duration_sec = video
            .get("duration")
            .and_then(|v| v.as_i64())
            .or_else(|| music.get("duration").and_then(|v| v.as_i64()))
            .unwrap_or(0) as i32;
        Ok(TikwmMeta {
            audio_url: play_url,
            video_url: String::new(),
            cover_url,
            title,
            artist,
            album: String::new(),
            duration_sec,
        })
    }

    async fn fetch_tikwm_host(&self, host: &str, tiktok_url: &str, job_id: &str, max_attempts: usize) -> Result<TikwmMeta, String> {
        let mut last_err = "tikwm error".to_string();
        for attempt in 0..max_attempts {
            // Global rate limiter: >= 1.5s between calls
            {
                let mut last = self.tikwm_limiter.lock().await;
                if let Some(prev) = *last {
                    let elapsed = prev.elapsed();
                    let min_gap = Duration::from_millis(TIKWM_MIN_INTERVAL_MS);
                    if elapsed < min_gap {
                        tokio::time::sleep(min_gap - elapsed).await;
                    }
                }
                *last = Some(Instant::now());
            }

            let api_url = format!(
                "https://{}/api/?url={}",
                host,
                urlencoding::encode(tiktok_url)
            );
            let res: Result<TikwmMeta, String> = async {
                let resp = self
                    .http
                    .get(&api_url)
                    .header("User-Agent", "Mozilla/5.0")
                    .send()
                    .await
                    .map_err(|e| e.to_string())?;
                if resp.status().as_u16() == 403 {
                    return Err("HTTP 403 (блокировка/Cloudflare)".to_string());
                }
                let raw = resp.text().await.map_err(|e| e.to_string())?;
                if raw.trim_start().starts_with('<') {
                    return Err("вернул HTML вместо JSON (блокировка/Cloudflare)".to_string());
                }
                let root: Value = serde_json::from_str(&raw).map_err(|e| e.to_string())?;
                if root.get("code").and_then(|v| v.as_i64()).unwrap_or(-1) != 0 {
                    return Err(root
                        .get("msg")
                        .and_then(|v| v.as_str())
                        .unwrap_or("API error")
                        .to_string());
                }
                let data = root.get("data").cloned().unwrap_or(Value::Null);
                let mi = data.get("music_info").cloned().unwrap_or(Value::Null);
                let audio_url = abs_tikwm_url(
                    data.get("music")
                        .and_then(|v| v.as_str())
                        .filter(|s| !s.is_empty())
                        .or_else(|| mi.get("play").and_then(|v| v.as_str()))
                        .unwrap_or(""),
                );
                if audio_url.is_empty() {
                    return Err("no audio url".to_string());
                }
                let video_url = abs_tikwm_url(
                    data.get("play")
                        .and_then(|v| v.as_str())
                        .filter(|s| !s.is_empty())
                        .or_else(|| data.get("wmplay").and_then(|v| v.as_str()))
                        .unwrap_or(""),
                );
                let cover_url = abs_tikwm_url(
                    mi.get("cover")
                        .and_then(|v| v.as_str())
                        .filter(|s| !s.is_empty())
                        .or_else(|| data.get("cover").and_then(|v| v.as_str()))
                        .or_else(|| data.get("origin_cover").and_then(|v| v.as_str()))
                        .unwrap_or(""),
                );
                let title = mi
                    .get("title")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                    .or_else(|| data.get("title").and_then(|v| v.as_str()))
                    .unwrap_or("TikTok Audio")
                    .to_string();
                let artist = mi
                    .get("author")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                    .unwrap_or("TikTok")
                    .to_string();
                let album = mi
                    .get("album")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let duration_sec = mi
                    .get("duration")
                    .and_then(|v| v.as_i64())
                    .or_else(|| data.get("duration").and_then(|v| v.as_i64()))
                    .unwrap_or(0) as i32;

                Ok(TikwmMeta {
                    audio_url,
                    video_url,
                    cover_url,
                    title,
                    artist,
                    album,
                    duration_sec,
                })
            }
            .await;

            match res {
                Ok(meta) => return Ok(meta),
                Err(e) => {
                    last_err = e;
                    if attempt + 1 < max_attempts {
                        let backoff_ms = if attempt == 0 { 1800 } else { 3600 };
                        self.log(format!(
                            "[#{}] {} повтор {}/{} через {}мс: {}",
                            job_id,
                            host,
                            attempt + 2,
                            max_attempts,
                            backoff_ms,
                            last_err
                        ));
                        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    }
                }
            }
        }
        Err(last_err)
    }

    async fn update_chat_queue_summary(&self, cfg: &BotConfig, chat_id: &str) {
        let pending: Vec<QueueItem> = self
            .active_queue_items()
            .into_iter()
            .filter(|it| {
                it.chat_id == chat_id
                    && (it.status == QueueStatus::Queued || it.status == QueueStatus::Error)
            })
            .collect();
        if pending.is_empty() {
            return;
        }
        let preview_lines: String = pending
            .iter()
            .take(5)
            .enumerate()
            .map(|(idx, it)| {
                let dur = format_duration(it.duration_sec);
                let dur_sfx = if dur.is_empty() {
                    String::new()
                } else {
                    format!(" ({})", dur)
                };
                format!("{}. {} — {}{}", idx + 1, it.artist, it.title, dur_sfx)
            })
            .collect::<Vec<_>>()
            .join("\n");
        let more = if pending.len() > 5 {
            format!("\n…и ещё {}", pending.len() - 5)
        } else {
            String::new()
        };
        let text = format!(
            "📥 В очереди треков: {}\n\n{}{}",
            pending.len(),
            preview_lines,
            more
        );
        let markup = json!({
            "inline_keyboard": [
                [{ "text": format!("⬇ Скачать все MP3 ({})", pending.len()), "callback_data": "q:all" }],
                [
                    { "text": "▶ Последний", "callback_data": "q:last" },
                    { "text": "🗑 Очистить", "callback_data": "q:clear" }
                ]
            ]
        });

        let existing_msg = self.queue_msg_ids.lock().unwrap().get(chat_id).copied();
        if let Some(mid) = existing_msg {
            let edit = tg_post(
                &self.http,
                &cfg.bot_token,
                "editMessageText",
                json!({
                    "chat_id": chat_id,
                    "message_id": mid,
                    "text": text,
                    "reply_markup": markup
                }),
            )
            .await;
            if edit.is_ok() {
                return;
            }
        }
        if let Ok(sent) = tg_post(
            &self.http,
            &cfg.bot_token,
            "sendMessage",
            json!({
                "chat_id": chat_id,
                "text": text,
                "reply_markup": markup
            }),
        )
        .await
        {
            if let Some(mid) = sent.get("message_id").and_then(|v| v.as_i64()) {
                self.queue_msg_ids
                    .lock()
                    .unwrap()
                    .insert(chat_id.to_string(), mid);
            }
        }
    }

    async fn process_callback(self: Arc<Self>, upd_id: i64, cfg: BotConfig, cb: Value) {
        let cb_id = cb
            .get("id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let data = cb
            .get("data")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let msg = cb.get("message").cloned().unwrap_or(Value::Null);
        let chat_id = msg
            .get("chat")
            .and_then(|c| c.get("id"))
            .and_then(|v| v.as_i64())
            .map(|n| n.to_string())
            .unwrap_or_default();
        let from = cb.get("from").cloned().unwrap_or(Value::Null);
        let user_id = from
            .get("id")
            .and_then(|v| v.as_i64())
            .map(|n| n.to_string())
            .unwrap_or_else(|| chat_id.clone());
        let username = from
            .get("username")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();

        if !is_allowed(&cfg, &chat_id, &user_id, &username) {
            let _ = tg_post(
                &self.http,
                &cfg.bot_token,
                "answerCallbackQuery",
                json!({ "callback_query_id": cb_id }),
            )
            .await;
            self.mark_processed(upd_id);
            return;
        }

        match data.as_str() {
            "q:all" => {
                let _ = tg_post(
                    &self.http,
                    &cfg.bot_token,
                    "answerCallbackQuery",
                    json!({ "callback_query_id": cb_id, "text": "Начинаю загрузку очереди..." }),
                )
                .await;
                let items: Vec<QueueItem> = self
                    .active_queue_items()
                    .into_iter()
                    .filter(|it| {
                        it.chat_id == chat_id
                            && (it.status == QueueStatus::Queued || it.status == QueueStatus::Error)
                    })
                    .rev()
                    .collect();
                for it in items {
                    self.process_queue_item(it.id).await;
                }
            }
            "q:last" => {
                let _ = tg_post(
                    &self.http,
                    &cfg.bot_token,
                    "answerCallbackQuery",
                    json!({ "callback_query_id": cb_id, "text": "Скачиваю последний трек..." }),
                )
                .await;
                if let Some(last) = self.active_queue_items().into_iter().find(|it| {
                    it.chat_id == chat_id
                        && (it.status == QueueStatus::Queued || it.status == QueueStatus::Error)
                }) {
                    self.process_queue_item(last.id).await;
                }
            }
            "q:clear" => {
                let n = self.queue_clear_pending_for_chat(&chat_id);
                let _ = tg_post(
                    &self.http,
                    &cfg.bot_token,
                    "answerCallbackQuery",
                    json!({ "callback_query_id": cb_id, "text": format!("Очищено: {}", n) }),
                )
                .await;
                if let Some(mid) = msg.get("message_id").and_then(|v| v.as_i64()) {
                    let _ = tg_post(
                        &self.http,
                        &cfg.bot_token,
                        "editMessageText",
                        json!({
                            "chat_id": chat_id,
                            "message_id": mid,
                            "text": format!("🗑 Очередь очищена ({}). Пришли новые ссылки TikTok!", n)
                        }),
                    )
                    .await;
                }
                self.queue_msg_ids.lock().unwrap().remove(&chat_id);
            }
            _ => {
                let _ = tg_post(
                    &self.http,
                    &cfg.bot_token,
                    "answerCallbackQuery",
                    json!({ "callback_query_id": cb_id }),
                )
                .await;
            }
        }
        self.mark_processed(upd_id);
    }

    async fn process_message(&self, upd_id: i64, cfg: BotConfig, msg: Value) {
        let chat = msg.get("chat").cloned().unwrap_or(Value::Null);
        let sender = msg.get("from").cloned().unwrap_or(Value::Null);
        let chat_id = chat
            .get("id")
            .and_then(|v| v.as_i64())
            .map(|n| n.to_string())
            .unwrap_or_default();
        let user_id = sender
            .get("id")
            .and_then(|v| v.as_i64())
            .map(|n| n.to_string())
            .unwrap_or_else(|| chat_id.clone());
        let username = sender
            .get("username")
            .and_then(|v| v.as_str())
            .or_else(|| chat.get("username").and_then(|v| v.as_str()))
            .unwrap_or("")
            .to_string();
        let first_name = sender
            .get("first_name")
            .and_then(|v| v.as_str())
            .or_else(|| chat.get("title").and_then(|v| v.as_str()))
            .unwrap_or("");
        let last_name = sender
            .get("last_name")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let display_name = format!("{} {}", first_name, last_name).trim().to_string();
        let msg_id = msg.get("message_id").and_then(|v| v.as_i64()).unwrap_or(0);
        let text = msg
            .get("text")
            .or_else(|| msg.get("caption"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();

        if !chat_id.is_empty() && !text.is_empty() {
            {
                let mut d = self.disk.lock().unwrap();
                d.msg_count += 1;
                d.unique_users.insert(user_id.clone());
            }
            {
                let mut s = self.snap.lock().unwrap();
                s.last_chat_id = user_id.clone();
                s.last_username = username.clone();
            }

            if !is_allowed(&cfg, &chat_id, &user_id, &username) {
                self.disk.lock().unwrap().ignored_count += 1;
                self.user_record_seen(&user_id, &username, &display_name, 0, 1);
                let who = if username.is_empty() {
                    user_id.clone()
                } else {
                    format!("@{}", username)
                };
                self.log(format!("Игнор ({:?}): {}", cfg.access_mode, who));
            } else if text.starts_with("/start") {
                self.user_record_seen(&user_id, &username, &display_name, 0, 0);
                let _ = tg_post(
                    &self.http,
                    &cfg.bot_token,
                    "sendMessage",
                    json!({
                        "chat_id": chat_id,
                        "text": "Привет! Скидывай ссылки на TikTok — я сложу их в очередь, покажу список с кнопками, вытащу MP3 и подскажу название трека 🎵"
                    }),
                )
                .await;
            } else {
                let mut urls: Vec<String> = Vec::new();
                let mut seen_norm: HashSet<String> = HashSet::new();
                let mut push_url = |raw: &str| {
                    let cleaned = raw
                        .trim()
                        .trim_end_matches(|c: char| {
                            matches!(c, '.' | ',' | ';' | ')' | ']' | '!' | '?' | '>' | '"' | '\'' | '»')
                        });
                    if cleaned.is_empty() || !self.tiktok_re.is_match(cleaned) {
                        return;
                    }
                    let norm = normalize_tiktok_url(cleaned);
                    if seen_norm.insert(norm) {
                        urls.push(cleaned.to_string());
                    }
                };
                for m in self.tiktok_re.find_iter(&text) {
                    push_url(m.as_str());
                }
                for key in ["entities", "caption_entities"] {
                    if let Some(arr) = msg.get(key).and_then(|v| v.as_array()) {
                        for ent in arr {
                            if ent.get("type").and_then(|v| v.as_str()) == Some("text_link") {
                                if let Some(u) = ent.get("url").and_then(|v| v.as_str()) {
                                    push_url(u);
                                }
                            }
                        }
                    }
                }

                if urls.len() > 1 {
                    self.log(format!("Найдено ссылок в одном сообщении: {}", urls.len()));
                }

                let mut added_count = 0usize;
                let mut failed_urls: Vec<String> = Vec::new();
                for url in &urls {
                    let job_id = make_job_id();
                    self.log(format!("[#{}] Новая ссылка: {}", job_id, url));
                    match self.fetch_tikwm_rate_limited(url, &job_id).await {
                        Ok(meta) => {
                            let norm = normalize_tiktok_url(url);
                            let dup = self
                                .queue
                                .lock()
                                .unwrap()
                                .iter()
                                .find(|x| x.deleted_at_ms == 0 && x.norm_url == norm)
                                .map(|x| (x.artist.clone(), x.title.clone()));
                            if let Some((a, t)) = dup {
                                self.log(format!("[#{}] Уже в очереди: {} — {}", job_id, a, t));
                                continue;
                            }
                            let mut meta = meta;
                            let mut recognized = false;
                            let mut official_sec = 0;
                            if cfg.recognize_tracks && !meta.audio_url.is_empty() {
                                if let Some(prefix) = self.download_prefix_bytes(&meta.audio_url, AUDD_PREFIX_BYTES).await {
                                    if let Some(m) = shazam::recognize(&self.http, prefix).await {
                                        if !is_generic_match(&m.artist, &m.title) {
                                            if !m.title.is_empty() {
                                                meta.title = m.title;
                                            }
                                            if !m.artist.is_empty() {
                                                meta.artist = m.artist;
                                            }
                                            if !m.album.is_empty() {
                                                meta.album = m.album;
                                            }
                                            if !m.cover_url.is_empty() {
                                                meta.cover_url = m.cover_url;
                                            }
                                            recognized = true;
                                            official_sec = self.fetch_official_duration_sec(&meta.artist, &meta.title).await;
                                            self.log(format!(
                                                "[#{}] Распознано при сканировании: {} — {}",
                                                job_id, meta.artist, meta.title
                                            ));
                                        }
                                    }
                                }
                            }
                            let ts = now_ms();
                            let item = QueueItem {
                                id: make_uuid(),
                                job_id: job_id.clone(),
                                chat_id: chat_id.clone(),
                                user_id: user_id.clone(),
                                message_id: msg_id,
                                sent_message_id: 0,
                                tiktok_url: url.clone(),
                                norm_url: norm,
                                title: meta.title,
                                artist: meta.artist,
                                album: meta.album,
                                duration_sec: meta.duration_sec,
                                cover_url: meta.cover_url,
                                audio_url: meta.audio_url,
                                video_url: meta.video_url,
                                status: QueueStatus::Queued,
                                error_note: String::new(),
                                sha256: String::new(),
                                local_path: String::new(),
                                added_at_ms: ts,
                                updated_at_ms: ts,
                                deleted_at_ms: 0,
                                origin_device: "windows".to_string(),
                                downloaded_at_ms: 0,
                                file_uri: String::new(),
                                official_duration_sec: official_sec,
                                full_track_status: String::new(),
                                full_track_source: String::new(),
                                full_track_sha256: String::new(),
                                full_track_path: String::new(),
                                full_track_duration_sec: 0,
                                full_track_note: String::new(),
                                recognized,
                                full_track_attempts: String::new(),
                            };
                            let item_id = item.id.clone();
                            self.queue_add(item);
                            self.user_record_seen(&user_id, &username, &display_name, 1, 0);
                            added_count += 1;
                            if !cfg.queue_mode || cfg.auto_process {
                                self.process_queue_item(item_id).await;
                            }
                        }
                        Err(e) => {
                            self.disk.lock().unwrap().error_count += 1;
                            self.user_record_error(&user_id);
                            failed_urls.push(url.clone());
                            self.log(format!("[#{}] Ошибка tikwm: {}", job_id, e));
                            if urls.len() == 1 && cfg.reply_status {
                                let _ = tg_post(
                                    &self.http,
                                    &cfg.bot_token,
                                    "sendMessage",
                                    json!({
                                        "chat_id": chat_id,
                                        "text": format!(
                                            "⚠️ Не получилось прочитать ролик.\n{}\nПричина: {}\n\n🔗 {}\nКод обращения: #{}",
                                            humanize_error(&e),
                                            e.chars().take(200).collect::<String>(),
                                            url,
                                            job_id
                                        ),
                                        "reply_to_message_id": msg_id
                                    }),
                                )
                                .await;
                            }
                        }
                    }
                }
                if cfg.queue_mode && added_count > 0 {
                    self.update_chat_queue_summary(&cfg, &chat_id).await;
                }
                if urls.len() > 1 && !failed_urls.is_empty() && cfg.reply_status {
                    let note = failed_urls.iter().take(5).cloned().collect::<Vec<_>>().join("\n");
                    let _ = tg_post(
                        &self.http,
                        &cfg.bot_token,
                        "sendMessage",
                        json!({
                            "chat_id": chat_id,
                            "text": format!("⚠️ Добавлено: {} из {}. Не удалось прочитать:\n{}", added_count, urls.len(), note),
                            "reply_to_message_id": msg_id
                        }),
                    )
                    .await;
                }
            }
        }
        self.mark_processed(upd_id);
    }

    fn trigger_download_one(self: &Arc<Self>, item_id: String) {
        let this = self.clone();
        self.pending_tasks.fetch_add(1, Ordering::Relaxed);
        self.sync_snap_stats();
        self.rt.spawn(async move {
            this.process_queue_item(item_id).await;
            this.pending_tasks.fetch_sub(1, Ordering::Relaxed);
            this.sync_snap_stats();
        });
    }

    fn trigger_download_all(self: &Arc<Self>) {
        if self.snap.lock().unwrap().batch_downloading {
            return;
        }
        let this = self.clone();
        let lock = self.batch_lock.clone();
        self.rt.spawn(async move {
            let Ok(_guard) = lock.try_lock() else {
                return;
            };
            this.snap.lock().unwrap().batch_downloading = true;
            let ids: Vec<String> = this
                .active_queue_items()
                .into_iter()
                .filter(|it| it.status == QueueStatus::Queued || it.status == QueueStatus::Error)
                .rev()
                .map(|it| it.id)
                .collect();
            for id in ids {
                this.process_queue_item(id).await;
            }
            this.snap.lock().unwrap().batch_downloading = false;
        });
    }

    async fn process_queue_item(&self, item_id: String) {
        let Some(mut item) = self
            .queue
            .lock()
            .unwrap()
            .iter()
            .find(|x| x.id == item_id && x.deleted_at_ms == 0)
            .cloned()
        else {
            return;
        };
        let cfg = self.config.lock().unwrap().clone();
        if cfg.bot_token.is_empty() {
            self.log(format!("[#{}] Нет токена бота", item.job_id));
            return;
        }

        self.queue_update(&item_id, |it| {
            it.status = QueueStatus::Working;
            it.error_note.clear();
        });

        let mut status_msg_id: Option<i64> = None;
        if cfg.reply_status && !item.chat_id.is_empty() {
            let mut payload = json!({
                "chat_id": item.chat_id,
                "text": "⏳ Скачиваю звук из ролика..."
            });
            if item.message_id > 0 {
                payload["reply_to_message_id"] = json!(item.message_id);
            }
            if let Ok(r) = tg_post(&self.http, &cfg.bot_token, "sendMessage", payload).await {
                status_msg_id = r.get("message_id").and_then(|v| v.as_i64());
            }
        }

        let tmp_path = data_dir()
            .join("tmp")
            .join(format!("job_{}.mp3", item.job_id));

        let res: Result<(), String> = async {
            // Auto-refresh expired CDN URLs (>20 min)
            if item.audio_url.is_empty() || (now_ms() - item.updated_at_ms > CDN_REFRESH_AGE_MS) {
                if !item.tiktok_url.is_empty() {
                    if let Ok(meta) = self
                        .fetch_tikwm_rate_limited(&item.tiktok_url, &item.job_id)
                        .await
                    {
                        item.audio_url = meta.audio_url;
                        item.video_url = meta.video_url;
                        item.cover_url = meta.cover_url;
                        if item.album.is_empty() {
                            item.album = meta.album;
                        }
                        if item.duration_sec <= 0 {
                            item.duration_sec = meta.duration_sec;
                        }
                        self.queue_update(&item_id, |it| {
                            it.audio_url = item.audio_url.clone();
                            it.video_url = item.video_url.clone();
                            it.cover_url = item.cover_url.clone();
                            it.album = item.album.clone();
                            it.duration_sec = item.duration_sec;
                        });
                    }
                }
            }

            if item.audio_url.is_empty() {
                return Err("no audio url".to_string());
            }

            // Download audio to temp file
            let resp = self
                .http
                .get(&item.audio_url)
                .send()
                .await
                .map_err(|e| e.to_string())?;
            if !resp.status().is_success() {
                return Err(format!("HTTP {}", resp.status()));
            }
            let bytes = resp.bytes().await.map_err(|e| e.to_string())?;
            if let Some(parent) = tmp_path.parent() {
                let _ = fs::create_dir_all(parent);
            }
            fs::write(&tmp_path, &bytes).map_err(|e| e.to_string())?;
            let hash = hash_file_streaming(&tmp_path)?;

            // Recognition: Shazam (free) first, AudD fallback; skip if already recognized at scan
            let mut title = item.title.clone();
            let mut artist = item.artist.clone();
            let mut album = item.album.clone();
            let mut cover_url = item.cover_url.clone();
            let mut markup: Option<Value> = None;
            let mut recognized = item.recognized;
            let mut official_sec = item.official_duration_sec;
            let mut fragment_note = String::new();

            if cfg.recognize_tracks && !item.recognized {
                if let Some(sid) = status_msg_id {
                    let _ = tg_post(
                        &self.http,
                        &cfg.bot_token,
                        "editMessageText",
                        json!({
                            "chat_id": item.chat_id,
                            "message_id": sid,
                            "text": "🎧 Определяю название трека..."
                        }),
                    )
                    .await;
                }
                let prefix = read_prefix_bytes(&tmp_path, AUDD_PREFIX_BYTES).unwrap_or_default();
                if let Some(m) = shazam::recognize(&self.http, prefix.clone()).await {
                    if !is_generic_match(&m.artist, &m.title) {
                        if !m.artist.is_empty() {
                            artist = m.artist;
                        }
                        if !m.title.is_empty() {
                            title = m.title;
                        }
                        if !m.album.is_empty() {
                            album = m.album;
                        }
                        if !m.cover_url.is_empty() {
                            cover_url = m.cover_url;
                        }
                        markup = Some(build_buttons(&artist, &title, &m.apple_url, &m.spotify_url));
                        self.disk.lock().unwrap().recognized_hits += 1;
                        recognized = true;
                        self.log(format!(
                            "[#{}] Shazam распознал: {} — {}",
                            item.job_id, artist, title
                        ));
                    }
                }
                if !recognized {
                    let cooldown = *self.audd_cooldown_until.lock().unwrap();
                    if now_secs() >= cooldown {
                        match recognize_audd_bytes(&self.http, prefix, &cfg.audd_token).await {
                            Ok(Some(m)) => {
                                if !m.artist.is_empty() {
                                    artist = m.artist;
                                }
                                if !m.title.is_empty() {
                                    title = m.title;
                                }
                                if !m.album.is_empty() {
                                    album = m.album;
                                }
                                markup = Some(build_buttons(&artist, &title, &m.apple_url, &m.spotify_url));
                                self.disk.lock().unwrap().recognized_hits += 1;
                                recognized = true;
                                self.log(format!(
                                    "[#{}] AudD распознал: {} — {}",
                                    item.job_id, artist, title
                                ));
                            }
                            Ok(None) => {
                                self.log(format!("[#{}] AudD: совпадений не найдено", item.job_id));
                            }
                            Err(e) => {
                                self.log(format!("[#{}] AudD ошибка: {}", item.job_id, e));
                                let low = e.to_lowercase();
                                if ["limit", "quota", "daily", "invalid", "token", "901", "900"]
                                    .iter()
                                    .any(|k| low.contains(k))
                                {
                                    *self.audd_cooldown_until.lock().unwrap() = now_secs() + 3600.0;
                                    self.log(format!(
                                        "[#{}] AudD поставлен на паузу 1ч: {}",
                                        item.job_id, e
                                    ));
                                }
                            }
                        }
                    }
                }
            } else if cfg.recognize_tracks && item.recognized {
                markup = Some(build_buttons(&artist, &title, "", ""));
            }

            if recognized {
                if official_sec <= 0 {
                    official_sec = self.fetch_official_duration_sec(&artist, &title).await;
                }
                if item.duration_sec > 0 && official_sec > 0 && official_sec - item.duration_sec >= 18 {
                    fragment_note = format!(
                        "⏱ Фрагмент TikTok ({} из {})",
                        format_duration(item.duration_sec),
                        format_duration(official_sec)
                    );
                }
                let (t, a, al, cv) = (title.clone(), artist.clone(), album.clone(), cover_url.clone());
                self.queue_update(&item_id, |it| {
                    it.recognized = true;
                    it.official_duration_sec = official_sec;
                    it.title = t;
                    it.artist = a;
                    it.album = al;
                    it.cover_url = cv;
                });
            }

            // Save local copy with SHA-256 deduplication
            let mut local_saved = String::new();
            if !cfg.save_dir.is_empty() {
                let existing = self
                    .disk
                    .lock()
                    .unwrap()
                    .saved_hashes
                    .get(&hash)
                    .cloned()
                    .filter(|p| Path::new(p).exists());
                if let Some(p) = existing {
                    local_saved = p;
                    self.log(format!("[#{}] Уже на диске (SHA-256 кэш)", item.job_id));
                } else {
                    let dir = PathBuf::from(&cfg.save_dir);
                    if fs::create_dir_all(&dir).is_ok() {
                        let base = safe_filename(&format!("{} - {}", artist, title));
                        let mut dest = dir.join(format!("{}.mp3", base));
                        let mut idx = 2;
                        while dest.exists() {
                            dest = dir.join(format!("{} ({}).mp3", base, idx));
                            idx += 1;
                        }
                        if fs::copy(&tmp_path, &dest).is_ok() {
                            let s = dest.to_string_lossy().to_string();
                            self.disk
                                .lock()
                                .unwrap()
                                .saved_hashes
                                .insert(hash.clone(), s.clone());
                            local_saved = s;
                            self.log(format!("[#{}] Сохранено: {}", item.job_id, local_saved));
                        }
                    }
                }
            }

            // Optional cover thumbnail (<= 200 KB)
            let thumb_bytes = if !cover_url.is_empty() {
                match self.http.get(&cover_url).send().await {
                    Ok(r) if r.status().is_success() => r
                        .bytes()
                        .await
                        .ok()
                        .filter(|b| !b.is_empty() && b.len() <= MAX_THUMB_BYTES)
                        .map(|b| b.to_vec()),
                    _ => None,
                }
            } else {
                None
            };

            // Upload MP3 to Telegram with clean filename + album caption + thumbnail
            let clean_name = format!("{}.mp3", safe_filename(&format!("{} - {}", artist, title)));
            let mut caption = format!("🎵 <b>{}</b>\n👤 {}", esc_html(&title), esc_html(&artist));
            if !album.is_empty() {
                caption.push_str(&format!("\n💿 {}", esc_html(&album)));
            }
            if !fragment_note.is_empty() {
                caption.push_str(&format!("\n{}", esc_html(&fragment_note)));
            }

            let file_bytes = fs::read(&tmp_path).map_err(|e| e.to_string())?;
            let audio_part = multipart::Part::bytes(file_bytes)
                .file_name(clean_name)
                .mime_str("audio/mpeg")
                .map_err(|e| e.to_string())?;
            let mut form = multipart::Form::new()
                .text("chat_id", item.chat_id.clone())
                .text("title", title.clone())
                .text("performer", artist.clone())
                .text("caption", caption)
                .text("parse_mode", "HTML")
                .part("audio", audio_part);
            if item.duration_sec > 0 {
                form = form.text("duration", item.duration_sec.to_string());
            }
            if item.message_id > 0 {
                form = form.text("reply_to_message_id", item.message_id.to_string());
            }
            if let Some(mk) = markup {
                form = form.text("reply_markup", mk.to_string());
            }
            if let Some(tb) = thumb_bytes {
                let thumb_part = multipart::Part::bytes(tb)
                    .file_name("cover.jpg")
                    .mime_str("image/jpeg")
                    .map_err(|e| e.to_string())?;
                form = form.part("thumbnail", thumb_part);
            }

            let send_url = format!("https://api.telegram.org/bot{}/sendAudio", cfg.bot_token);
            let resp = self
                .http
                .post(&send_url)
                .multipart(form)
                .send()
                .await
                .map_err(|e| e.to_string())?;
            let body: Value = resp.json().await.map_err(|e| e.to_string())?;
            if !body.get("ok").and_then(|v| v.as_bool()).unwrap_or(false) {
                return Err(body
                    .get("description")
                    .and_then(|v| v.as_str())
                    .unwrap_or("sendAudio failed")
                    .to_string());
            }

            let sent_msg_id = body
                .get("result")
                .and_then(|r| r.get("message_id"))
                .and_then(|v| v.as_i64())
                .unwrap_or(0);
            self.disk.lock().unwrap().sent_count += 1;
            self.user_record_sent(&item.user_id);
            self.queue_update(&item_id, |it| {
                it.title = title;
                it.artist = artist;
                it.album = album;
                it.sha256 = hash;
                if !local_saved.is_empty() {
                    it.local_path = local_saved;
                }
                if sent_msg_id > 0 {
                    it.sent_message_id = sent_msg_id;
                }
                it.status = QueueStatus::Done;
                it.error_note.clear();
            });
            self.log(format!("[#{}] Отправлено в Telegram", item.job_id));
            if cfg.find_full_track && recognized {
                self.process_full_track(item_id.clone()).await;
            }
            Ok(())
        }
        .await;

        let _ = fs::remove_file(&tmp_path);

        if let Some(sid) = status_msg_id {
            if res.is_ok() {
                let _ = tg_post(
                    &self.http,
                    &cfg.bot_token,
                    "deleteMessage",
                    json!({ "chat_id": item.chat_id, "message_id": sid }),
                )
                .await;
            }
        }
        if let Err(e) = res {
            self.disk.lock().unwrap().error_count += 1;
            self.user_record_error(&item.user_id);
            let friendly = humanize_error(&e);
            self.queue_update(&item_id, |it| {
                it.status = QueueStatus::Error;
                it.error_note = friendly.to_string();
            });
            self.log(format!("[#{}] Ошибка: {}", item.job_id, e));
            if cfg.reply_status && !item.chat_id.is_empty() {
                let _ = tg_post(
                    &self.http,
                    &cfg.bot_token,
                    "sendMessage",
                    json!({
                        "chat_id": item.chat_id,
                        "text": format!("⚠️ {}\nПричина: {}", friendly, e.chars().take(200).collect::<String>())
                    }),
                )
                .await;
            }
        }
        self.persist_state();
    }

    async fn fetch_official_duration_sec(&self, artist: &str, title: &str) -> i32 {
        let query = format!("{} {}", artist, title).trim().to_string();
        if query.is_empty() || title.eq_ignore_ascii_case("TikTok Audio") {
            return 0;
        }
        let url = format!(
            "https://itunes.apple.com/search?term={}&media=music&limit=1",
            urlencoding::encode(&query)
        );
        let res: Result<i32, String> = async {
            let resp = self.http.get(&url).send().await.map_err(|e| e.to_string())?;
            if !resp.status().is_success() {
                return Ok(0);
            }
            let v: Value = resp.json().await.map_err(|e| e.to_string())?;
            let ms = v
                .get("results")
                .and_then(|r| r.as_array())
                .and_then(|a| a.first())
                .and_then(|t| t.get("trackTimeMillis"))
                .and_then(|m| m.as_i64())
                .unwrap_or(0);
            Ok((ms / 1000).max(0) as i32)
        }
        .await;
        res.unwrap_or(0)
    }

    async fn download_prefix_bytes(&self, url: &str, max_bytes: usize) -> Option<Vec<u8>> {
        use futures_util::StreamExt;
        let resp = self
            .http
            .get(url)
            .header("User-Agent", "Mozilla/5.0")
            .send()
            .await
            .ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let mut stream = resp.bytes_stream();
        let mut out: Vec<u8> = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.ok()?;
            let need = max_bytes.saturating_sub(out.len());
            if chunk.len() >= need {
                out.extend_from_slice(&chunk[..need]);
                break;
            }
            out.extend_from_slice(&chunk);
            if out.len() >= max_bytes {
                break;
            }
        }
        if out.is_empty() {
            None
        } else {
            Some(out)
        }
    }

    async fn process_full_track(&self, item_id: String) {
        let Some(item) = self
            .queue
            .lock()
            .unwrap()
            .iter()
            .find(|x| x.id == item_id && x.deleted_at_ms == 0)
            .cloned()
        else {
            return;
        };
        let cfg = self.config.lock().unwrap().clone();
        if !cfg.find_full_track || item.artist.trim().is_empty() || item.title.trim().is_empty() {
            return;
        }
        if item.full_track_status == "done" {
            return;
        }
        if item.full_track_status == "searching" && now_ms() - item.updated_at_ms < 10 * 60 * 1000 {
            return;
        }
        self.queue_update(&item_id, |it| {
            it.full_track_status = "searching".to_string();
            it.full_track_note.clear();
        });
        let mut official = item.official_duration_sec;
        if official <= 0 {
            official = self.fetch_official_duration_sec(&item.artist, &item.title).await;
            if official > 0 {
                self.queue_update(&item_id, |it| it.official_duration_sec = official);
            }
        }
        let dest = if cfg.save_dir.trim().is_empty() {
            data_dir().join("full")
        } else {
            PathBuf::from(&cfg.save_dir)
        };
        let logger = |m: String| self.log(m);
        let lookup = full_track::find_and_download(
            &self.http,
            &item.artist,
            &item.title,
            official,
            &dest,
            &item.job_id,
            &logger,
            &cfg.cobalt_api_url,
            &cfg.cobalt_api_key,
        )
        .await;
        let attempts = lookup.attempts.clone();
        match lookup.outcome {
            Ok(out) => {
                let path_s = out.path.to_string_lossy().to_string();
                self.disk
                    .lock()
                    .unwrap()
                    .saved_hashes
                    .insert(out.sha256.clone(), path_s.clone());
                let source = out.source.clone();
                let sha = out.sha256.clone();
                let dur = out.duration_sec;
                let path_for_q = path_s.clone();
                self.queue_update(&item_id, |it| {
                    it.full_track_status = "done".to_string();
                    it.full_track_source = source;
                    it.full_track_sha256 = sha;
                    it.full_track_path = path_for_q;
                    it.full_track_duration_sec = dur;
                    it.full_track_note.clear();
                    it.full_track_attempts = attempts;
                });
                self.log(format!(
                    "[#{}] Полная версия сохранена ({}): {}",
                    item.job_id,
                    out.source,
                    out.path.display()
                ));
            }
            Err(e) => {
                let attempts_err = attempts.clone();
                self.queue_update(&item_id, |it| {
                    it.full_track_status = "not_found".to_string();
                    it.full_track_note = e.clone();
                    it.full_track_attempts = attempts_err;
                });
                self.log(format!("[#{}] Полная версия не найдена: {}", item.job_id, e));
            }
        }
        self.persist_state();
    }

    fn trigger_full_track_one(self: &Arc<Self>, item_id: String) {
        let this = self.clone();
        self.rt.spawn(async move {
            this.process_full_track(item_id).await;
        });
    }

    fn trigger_full_track_sweep(self: &Arc<Self>) {
        if self.full_sweep_busy.swap(true, Ordering::SeqCst) {
            return;
        }
        let this = self.clone();
        self.rt.spawn(async move {
            let ids: Vec<String> = this
                .active_queue_items()
                .into_iter()
                .filter(|it| {
                    (it.full_track_status == "pending"
                        || (it.full_track_status == "searching"
                            && now_ms() - it.updated_at_ms > 10 * 60 * 1000))
                        && !it.artist.trim().is_empty()
                        && !it.title.trim().is_empty()
                })
                .map(|it| it.id)
                .collect();
            for id in ids {
                this.process_full_track(id).await;
            }
            this.full_sweep_busy.store(false, Ordering::SeqCst);
        });
    }

    fn check_updates(self: &Arc<Self>) {
        let this = self.clone();
        let repo = self.config.lock().unwrap().github_repo.clone();
        if repo.is_empty() {
            self.snap.lock().unwrap().update_status =
                "Укажи GitHub репозиторий (owner/repo)".to_string();
            return;
        }
        self.rt.spawn(async move {
            this.snap.lock().unwrap().update_status = "Проверяю обновления...".to_string();
            let url = format!("https://api.github.com/repos/{}/releases/latest", repo);
            match this.http.get(&url).send().await {
                Ok(r) => match r.json::<Value>().await {
                    Ok(v) => {
                        let tag = v
                            .get("tag_name")
                            .and_then(|x| x.as_str())
                            .unwrap_or("")
                            .trim_start_matches('v')
                            .to_string();
                        if tag.is_empty() {
                            this.snap.lock().unwrap().update_status =
                                "Релизов пока нет.".to_string();
                            return;
                        }
                        let mut exe_url = String::new();
                        if let Some(assets) = v.get("assets").and_then(|x| x.as_array()) {
                            for a in assets {
                                let name = a
                                    .get("name")
                                    .and_then(|x| x.as_str())
                                    .unwrap_or("")
                                    .to_lowercase();
                                if name.ends_with(".exe") {
                                    exe_url = a
                                        .get("browser_download_url")
                                        .and_then(|x| x.as_str())
                                        .unwrap_or("")
                                        .to_string();
                                    break;
                                }
                            }
                        }
                        let mut s = this.snap.lock().unwrap();
                        if is_newer_version(&tag, APP_VERSION) && !exe_url.is_empty() {
                            s.update_status = format!("Доступна новая версия: v{}", tag);
                            s.update_url = exe_url;
                        } else {
                            s.update_status = format!("У тебя последняя версия (v{})", APP_VERSION);
                            s.update_url.clear();
                        }
                    }
                    Err(e) => {
                        this.snap.lock().unwrap().update_status =
                            format!("Ошибка разбора ответа: {}", e);
                    }
                },
                Err(e) => {
                    this.snap.lock().unwrap().update_status = format!("Ошибка сети: {}", e);
                }
            }
        });
    }

    fn apply_update(self: &Arc<Self>, url: String) {
        if !url.starts_with("https://") {
            self.log("Обновление отклонено: нужен HTTPS URL.");
            return;
        }
        let this = self.clone();
        self.rt.spawn(async move {
            this.snap.lock().unwrap().update_status = "Скачиваю обновление...".to_string();
            let resp = match this.http.get(&url).send().await {
                Ok(r) => r,
                Err(e) => {
                    this.snap.lock().unwrap().update_status = format!("Сбой загрузки: {}", e);
                    return;
                }
            };
            let bytes = match resp.bytes().await {
                Ok(b) => b,
                Err(e) => {
                    this.snap.lock().unwrap().update_status = format!("Сбой чтения: {}", e);
                    return;
                }
            };
            let cur_exe = match std::env::current_exe() {
                Ok(p) => p,
                Err(e) => {
                    this.snap.lock().unwrap().update_status = format!("Нет пути exe: {}", e);
                    return;
                }
            };
            let new_exe = cur_exe.with_extension("new.exe");
            if let Err(e) = fs::write(&new_exe, &bytes) {
                this.snap.lock().unwrap().update_status = format!("Ошибка записи: {}", e);
                return;
            }
            let bat = cur_exe.with_extension("update.cmd");
            let script = format!(
                "@echo off\r\ntimeout /t 2 /nobreak >nul\r\nmove /y \"{}\" \"{}\"\r\nstart \"\" \"{}\"\r\ndel \"%~f0\"\r\n",
                new_exe.display(),
                cur_exe.display(),
                cur_exe.display()
            );
            if fs::write(&bat, script).is_ok() {
                let _ = std::process::Command::new("cmd")
                    .args(["/C", &bat.to_string_lossy()])
                    .spawn();
                std::process::exit(0);
            }
        });
    }
}

fn is_newer_version(latest: &str, current: &str) -> bool {
    let parse = |s: &str| -> Vec<u32> {
        s.split('.').filter_map(|p| p.parse::<u32>().ok()).collect()
    };
    let a = parse(latest);
    let b = parse(current);
    for i in 0..a.len().max(b.len()) {
        let av = *a.get(i).unwrap_or(&0);
        let bv = *b.get(i).unwrap_or(&0);
        if av != bv {
            return av > bv;
        }
    }
    false
}

fn esc_html(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

async fn tg_post(http: &Client, token: &str, method: &str, payload: Value) -> Result<Value, String> {
    let url = format!("https://api.telegram.org/bot{}/{}", token, method);
    let resp = http
        .post(&url)
        .json(&payload)
        .send()
        .await
        .map_err(|e| e.to_string())?;
    let body: Value = resp.json().await.map_err(|e| e.to_string())?;
    if body.get("ok").and_then(|v| v.as_bool()).unwrap_or(false) {
        Ok(body.get("result").cloned().unwrap_or(Value::Null))
    } else {
        Err(body
            .get("description")
            .and_then(|v| v.as_str())
            .unwrap_or("Telegram API error")
            .to_string())
    }
}

async fn recognize_audd_bytes(
    http: &Client,
    audio_bytes: Vec<u8>,
    token: &str,
) -> Result<Option<RecognizerMatch>, String> {
    if audio_bytes.is_empty() {
        return Ok(None);
    }
    let part = multipart::Part::bytes(audio_bytes)
        .file_name("sample.mp3")
        .mime_str("audio/mpeg")
        .map_err(|e| e.to_string())?;
    let mut form = multipart::Form::new()
        .text("return", "apple_music,spotify")
        .part("file", part);
    let tok = token.trim();
    if !tok.is_empty() {
        form = form.text("api_token", tok.to_string());
    }
    let resp = http
        .post("https://api.audd.io/")
        .multipart(form)
        .send()
        .await
        .map_err(|e| e.to_string())?;
    let body: Value = resp.json().await.map_err(|e| e.to_string())?;
    if body.get("status").and_then(|v| v.as_str()) != Some("success") {
        let msg = body
            .get("error")
            .and_then(|e| e.get("error_message"))
            .and_then(|v| v.as_str())
            .unwrap_or("AudD error");
        return Err(msg.to_string());
    }
    let Some(res) = body.get("result").filter(|v| v.is_object()) else {
        return Ok(None);
    };
    let title = res
        .get("title")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    if title.is_empty() {
        return Ok(None);
    }
    let artist = res
        .get("artist")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let album = res
        .get("album")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let apple_url = res
        .get("apple_music")
        .and_then(|x| x.get("url"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let spotify_url = res
        .get("spotify")
        .and_then(|x| x.get("external_urls"))
        .and_then(|x| x.get("spotify"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();

    Ok(Some(RecognizerMatch {
        artist,
        title,
        album,
        apple_url,
        spotify_url,
    }))
}

fn build_buttons(artist: &str, title: &str, apple: &str, spotify: &str) -> Value {
    let raw_q = format!("{} {}", artist, title);
    let q = urlencoding::encode(&raw_q);
    let am = if apple.is_empty() {
        format!("https://music.apple.com/search?term={}", q)
    } else {
        apple.to_string()
    };
    let sp = if spotify.is_empty() {
        format!("https://open.spotify.com/search/{}", q)
    } else {
        spotify.to_string()
    };
    let yt = format!("https://music.youtube.com/search?q={}", q);
    let sh = format!("https://www.shazam.com/search/{}", q);
    json!({
        "inline_keyboard": [
            [
                { "text": "Shazam", "url": sh },
                { "text": "Apple Music", "url": am }
            ],
            [
                { "text": "Spotify", "url": sp },
                { "text": "YouTube Music", "url": yt }
            ]
        ]
    })
}

fn make_tray_icon() -> Option<Icon> {
    let size = 16usize;
    let mut rgba = Vec::with_capacity(size * size * 4);
    for y in 0..size {
        for x in 0..size {
            let border = x == 0 || y == 0 || x == size - 1 || y == size - 1;
            if border {
                rgba.extend_from_slice(&[138, 180, 248, 255]); // Gemini Blue
            } else {
                rgba.extend_from_slice(&[18, 18, 24, 255]);
            }
        }
    }
    Icon::from_rgba(rgba, size as u32, size as u32).ok()
}

fn card_frame() -> egui::Frame {
    egui::Frame::none()
        .fill(palette::CARD)
        .stroke(egui::Stroke::new(1.0_f32, palette::BORDER))
        .rounding(egui::Rounding::same(18.0))
        .inner_margin(egui::Margin::same(14.0))
}

fn hero_frame() -> egui::Frame {
    egui::Frame::none()
        .fill(palette::SURFACE)
        .stroke(egui::Stroke::new(1.0_f32, egui::Color32::from_rgb(56, 64, 96)))
        .rounding(egui::Rounding::same(22.0))
        .inner_margin(egui::Margin::same(16.0))
}

fn stat_card(ui: &mut egui::Ui, label: &str, value: String, accent: egui::Color32) {
    egui::Frame::none()
        .fill(palette::CARD)
        .stroke(egui::Stroke::new(1.0_f32, palette::BORDER))
        .rounding(egui::Rounding::same(16.0))
        .inner_margin(egui::Margin::symmetric(12.0, 10.0))
        .show(ui, |ui| {
            ui.set_min_width(ui.available_width());
            ui.label(egui::RichText::new(label).size(11.5).color(palette::MUTED));
            ui.label(egui::RichText::new(value).size(22.0).strong().color(accent));
        });
}

fn pill_button(text: &str, fill: egui::Color32, text_color: egui::Color32) -> egui::Button<'_> {
    egui::Button::new(egui::RichText::new(text).color(text_color).strong())
        .fill(fill)
        .stroke(egui::Stroke::NONE)
        .rounding(egui::Rounding::same(999.0))
}

fn status_chip(ui: &mut egui::Ui, text: &str, bg: egui::Color32, fg: egui::Color32) {
    egui::Frame::none()
        .fill(bg)
        .rounding(egui::Rounding::same(999.0))
        .inner_margin(egui::Margin::symmetric(9.0, 3.0))
        .show(ui, |ui| {
            ui.label(egui::RichText::new(text).size(11.0).strong().color(fg));
        });
}

#[derive(PartialEq)]
enum Tab {
    Basic,
    Queue,
    Advanced,
}

struct BotApp {
    backend: Arc<Backend>,
    cfg: BotConfig,
    tab: Tab,
    show_token: bool,
    show_audd_token: bool,
    log_filter: String,
    log_errors_only: bool,
    confirm_clear_queue: bool,
    queue_user_filter: String,
    queue_search: String,
    user_search: String,
    user_filter_mode: u8,
    toast_msg: String,
    _tray: Option<TrayIcon>,
    id_show: String,
    id_toggle: String,
    id_exit: String,
    force_exit: bool,
}

impl BotApp {
    fn new(cc: &eframe::CreationContext<'_>) -> Self {
        let mut visuals = egui::Visuals::dark();
        visuals.panel_fill = palette::BG;
        visuals.window_fill = palette::SURFACE;
        visuals.override_text_color = Some(palette::TEXT);
        visuals.widgets.inactive.bg_fill = palette::ELEVATED;
        visuals.widgets.inactive.weak_bg_fill = palette::ELEVATED;
        visuals.widgets.inactive.rounding = egui::Rounding::same(12.0);
        visuals.widgets.hovered.bg_fill = egui::Color32::from_rgb(48, 50, 68);
        visuals.widgets.hovered.rounding = egui::Rounding::same(12.0);
        visuals.widgets.active.bg_fill = palette::GEMINI_BLUE;
        visuals.widgets.active.rounding = egui::Rounding::same(12.0);
        visuals.selection.bg_fill = palette::BLUE_BG;
        visuals.selection.stroke = egui::Stroke::new(1.0_f32, palette::GEMINI_BLUE);
        cc.egui_ctx.set_visuals(visuals);

        let backend = Backend::new();
        let cfg = backend.config.lock().unwrap().clone();
        if cfg.lan_sync_enabled {
            lan_sync::spawn_server(backend.clone(), cfg.lan_sync_port);
        }
        if cfg.auto_start && !cfg.bot_token.is_empty() {
            backend.start_bot();
        }
        {
            let b = backend.clone();
            backend.rt.spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(120)).await;
                    b.trigger_full_track_sweep();
                }
            });
        }

        let menu = Menu::new();
        let mi_show = MenuItem::new("Открыть окно", true, None);
        let mi_toggle = MenuItem::new("Запустить / Остановить бота", true, None);
        let mi_exit = MenuItem::new("Выход", true, None);
        let _ = menu.append(&mi_show);
        let _ = menu.append(&mi_toggle);
        let _ = menu.append(&mi_exit);

        let tray = make_tray_icon().and_then(|icon| {
            TrayIconBuilder::new()
                .with_tooltip("TikTok MP3 Bot")
                .with_menu(Box::new(menu))
                .with_icon(icon)
                .build()
                .ok()
        });

        Self {
            backend,
            cfg,
            tab: Tab::Basic,
            show_token: false,
            show_audd_token: false,
            log_filter: String::new(),
            log_errors_only: false,
            confirm_clear_queue: false,
            queue_user_filter: String::new(),
            queue_search: String::new(),
            user_search: String::new(),
            user_filter_mode: 0,
            toast_msg: String::new(),
            _tray: tray,
            id_show: mi_show.id().0.clone(),
            id_toggle: mi_toggle.id().0.clone(),
            id_exit: mi_exit.id().0.clone(),
            force_exit: false,
        }
    }
}

impl eframe::App for BotApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        ctx.request_repaint_after(Duration::from_millis(500));

        // System tray events
        while let Ok(ev) = MenuEvent::receiver().try_recv() {
            let id = ev.id.0;
            if id == self.id_show {
                ctx.send_viewport_cmd(egui::ViewportCommand::Visible(true));
                ctx.send_viewport_cmd(egui::ViewportCommand::Focus);
            } else if id == self.id_toggle {
                if self.backend.is_running() {
                    self.backend.stop_bot();
                } else {
                    self.backend.save_config(self.cfg.clone());
                    self.backend.start_bot();
                }
            } else if id == self.id_exit {
                self.force_exit = true;
                self.backend.stop_bot();
                ctx.send_viewport_cmd(egui::ViewportCommand::Close);
            }
        }

        // Minimize to tray on close
        if ctx.input(|i| i.viewport().close_requested())
            && self.cfg.minimize_to_tray
            && !self.force_exit
        {
            ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
            ctx.send_viewport_cmd(egui::ViewportCommand::Visible(false));
        }

        self.backend.sync_snap_stats();
        let snap = self.backend.snap.lock().unwrap().clone();
        let queue_items = self.backend.active_queue_items();
        let pending_count = queue_items
            .iter()
            .filter(|it| it.status == QueueStatus::Queued || it.status == QueueStatus::Error)
            .count();

        // Bottom 3-tab floating dock (matches Android!)
        egui::TopBottomPanel::bottom("dock")
            .frame(
                egui::Frame::none()
                    .fill(palette::SURFACE)
                    .stroke(egui::Stroke::new(1.0_f32, palette::BORDER))
                    .inner_margin(egui::Margin::symmetric(14.0, 10.0)),
            )
            .show(ctx, |ui| {
                ui.columns(3, |cols| {
                    let tabs = [
                        (Tab::Basic, "Основное".to_string()),
                        (Tab::Queue, format!("Очередь ({})", pending_count)),
                        (Tab::Advanced, "Продвинутое".to_string()),
                    ];
                    for (i, (t, label)) in tabs.into_iter().enumerate() {
                        let active = self.tab == t;
                        let fill = if active {
                            palette::ELEVATED
                        } else {
                            egui::Color32::TRANSPARENT
                        };
                        let fg = if active {
                            palette::GEMINI_BLUE
                        } else {
                            palette::MUTED
                        };
                        let btn = egui::Button::new(egui::RichText::new(label).color(fg).strong())
                            .fill(fill)
                            .stroke(if active {
                                egui::Stroke::new(1.0_f32, palette::BORDER)
                            } else {
                                egui::Stroke::NONE
                            })
                            .rounding(egui::Rounding::same(999.0));
                        if cols[i]
                            .add_sized([cols[i].available_width(), 34.0], btn)
                            .clicked()
                        {
                            self.tab = t;
                        }
                    }
                });
            });

        egui::CentralPanel::default()
            .frame(
                egui::Frame::none()
                    .fill(palette::BG)
                    .inner_margin(egui::Margin::same(14.0)),
            )
            .show(ctx, |ui| {
                match self.tab {
                    Tab::Basic => {
                        egui::ScrollArea::vertical().show(ui, |ui| {
                            // Hero card
                            hero_frame().show(ui, |ui| {
                                ui.horizontal(|ui| {
                                    ui.vertical(|ui| {
                                        ui.label(
                                            egui::RichText::new("TikTok MP3 Bot")
                                                .size(21.0)
                                                .strong()
                                                .color(palette::TEXT),
                                        );
                                        let sub = if snap.bot_username.is_empty() {
                                            "Windows • локальный сервис".to_string()
                                        } else {
                                            format!("@{} • локальный сервис", snap.bot_username)
                                        };
                                        ui.label(
                                            egui::RichText::new(sub)
                                                .size(12.5)
                                                .color(palette::MUTED),
                                        );
                                    });
                                    ui.with_layout(
                                        egui::Layout::right_to_left(egui::Align::Center),
                                        |ui| {
                                            if snap.running {
                                                status_chip(
                                                    ui,
                                                    "● Онлайн",
                                                    palette::GREEN_BG,
                                                    palette::GREEN,
                                                );
                                            } else {
                                                status_chip(
                                                    ui,
                                                    "○ Остановлен",
                                                    palette::ELEVATED,
                                                    palette::MUTED,
                                                );
                                            }
                                            if snap.lan_listening {
                                                let lan_lbl = if !snap.lan_last_peer.is_empty() {
                                                    format!("📱 {}", snap.lan_last_peer.chars().take(12).collect::<String>())
                                                } else {
                                                    format!("LAN :{}", self.cfg.lan_sync_port)
                                                };
                                                status_chip(
                                                    ui,
                                                    &lan_lbl,
                                                    palette::BLUE_BG,
                                                    palette::GEMINI_BLUE,
                                                );
                                            }
                                        },
                                    );
                                });
                                ui.add_space(6.0);
                                let up = snap
                                    .started_at
                                    .map(|i| {
                                        let s = i.elapsed().as_secs();
                                        format!("{:02}:{:02}", s / 60, s % 60)
                                    })
                                    .unwrap_or_else(|| "00:00".to_string());
                                ui.label(
                                    egui::RichText::new(format!(
                                        "{} • задач: {} • аптайм {}",
                                        if snap.running {
                                            "Жду ссылки TikTok"
                                        } else {
                                            "Нажми «Запустить бота»"
                                        },
                                        snap.pending_tasks,
                                        up
                                    ))
                                    .size(12.0)
                                    .color(palette::MUTED),
                                );
                                if !snap.bot_username.is_empty() {
                                    ui.add_space(8.0);
                                    ui.horizontal(|ui| {
                                        if ui
                                            .add(pill_button(
                                                &format!("✈ Открыть @{}", snap.bot_username),
                                                palette::ELEVATED,
                                                palette::TEXT,
                                            ))
                                            .clicked()
                                        {
                                            let _ = open::that(format!(
                                                "https://t.me/{}",
                                                snap.bot_username
                                            ));
                                        }
                                        if ui
                                            .add(pill_button(
                                                "Копировать ссылку",
                                                palette::ELEVATED,
                                                palette::GEMINI_BLUE,
                                            ))
                                            .clicked()
                                        {
                                            ctx.output_mut(|o| {
                                                o.copied_text = format!(
                                                    "https://t.me/{}",
                                                    snap.bot_username
                                                );
                                            });
                                        }
                                    });
                                }
                            });

                            ui.add_space(10.0);

                            // 2x2 Bento stats grid
                            ui.columns(2, |cols| {
                                stat_card(
                                    &mut cols[0],
                                    "Сообщений",
                                    snap.msg_count.to_string(),
                                    palette::TEXT,
                                );
                                stat_card(
                                    &mut cols[1],
                                    "Уникальных юзеров",
                                    snap.unique_users_count.to_string(),
                                    palette::GEMINI_BLUE,
                                );
                            });
                            ui.add_space(8.0);
                            ui.columns(2, |cols| {
                                stat_card(
                                    &mut cols[0],
                                    "MP3 отправлено",
                                    snap.sent_count.to_string(),
                                    palette::GREEN,
                                );
                                stat_card(
                                    &mut cols[1],
                                    "Ошибок",
                                    snap.error_count.to_string(),
                                    if snap.error_count > 0 {
                                        palette::RED
                                    } else {
                                        palette::MUTED
                                    },
                                );
                            });

                            ui.add_space(10.0);

                            // Token & folder card
                            card_frame().show(ui, |ui| {
                                ui.label(
                                    egui::RichText::new("Токен от @BotFather")
                                        .strong()
                                        .color(palette::TEXT),
                                );
                                ui.add_space(4.0);
                                ui.horizontal(|ui| {
                                    ui.add(
                                        egui::TextEdit::singleline(&mut self.cfg.bot_token)
                                            .password(!self.show_token)
                                            .desired_width(ui.available_width() - 44.0)
                                            .hint_text("123456:ABC-DEF..."),
                                    );
                                    if ui
                                        .button(if self.show_token { "🙈" } else { "👁" })
                                        .clicked()
                                    {
                                        self.show_token = !self.show_token;
                                    }
                                });

                                ui.add_space(10.0);
                                ui.label(
                                    egui::RichText::new("Папка для сохранения MP3 на ПК")
                                        .strong()
                                        .color(palette::TEXT),
                                );
                                ui.add_space(4.0);
                                ui.horizontal(|ui| {
                                    ui.add(
                                        egui::TextEdit::singleline(&mut self.cfg.save_dir)
                                            .desired_width(ui.available_width() - 150.0)
                                            .hint_text("Не выбрана (только Telegram)"),
                                    );
                                    if ui.button("Выбрать").clicked() {
                                        if let Some(p) = rfd::FileDialog::new().pick_folder() {
                                            self.cfg.save_dir = p.to_string_lossy().to_string();
                                            self.backend.save_config(self.cfg.clone());
                                        }
                                    }
                                    if ui.button("Открыть").clicked()
                                        && !self.cfg.save_dir.is_empty()
                                    {
                                        let _ = open::that(&self.cfg.save_dir);
                                    }
                                });

                                ui.add_space(8.0);
                                if ui
                                    .checkbox(
                                        &mut self.cfg.auto_start,
                                        "Запускать бота автоматически при открытии",
                                    )
                                    .changed()
                                {
                                    self.backend.save_config(self.cfg.clone());
                                }
                                if ui
                                    .checkbox(
                                        &mut self.cfg.win_autostart_enabled,
                                        "Добавлять программу в автозапуск Windows",
                                    )
                                    .changed()
                                {
                                    self.cfg.win_autostart_prompted = true;
                                    match set_windows_autostart(self.cfg.win_autostart_enabled) {
                                        Ok(()) => {
                                            self.toast_msg = if self.cfg.win_autostart_enabled {
                                                "Добавлено в автозапуск Windows".to_string()
                                            } else {
                                                "Удалено из автозапуска Windows".to_string()
                                            };
                                        }
                                        Err(e) => {
                                            self.backend.log(format!("Ошибка автозапуска: {}", e));
                                            self.cfg.win_autostart_enabled = false;
                                        }
                                    }
                                    self.backend.save_config(self.cfg.clone());
                                }
                                if ui
                                    .checkbox(
                                        &mut self.cfg.minimize_to_tray,
                                        "Сворачивать в трей при закрытии окна",
                                    )
                                    .changed()
                                {
                                    self.backend.save_config(self.cfg.clone());
                                }
                            });

                            ui.add_space(12.0);
                            let (btn_label, btn_bg, btn_fg) = if snap.running {
                                ("Остановить бота", palette::RED_BG, palette::RED)
                            } else {
                                (
                                    "Запустить бота",
                                    palette::GEMINI_BLUE,
                                    palette::DARK_TEXT,
                                )
                            };
                            if ui
                                .add_sized(
                                    [ui.available_width(), 44.0],
                                    pill_button(btn_label, btn_bg, btn_fg),
                                )
                                .clicked()
                            {
                                self.backend.save_config(self.cfg.clone());
                                if snap.running {
                                    self.backend.stop_bot();
                                } else {
                                    self.backend.start_bot();
                                }
                            }
                        });
                    }
                    Tab::Queue => {
                        // Pinned action row
                        ui.horizontal(|ui| {
                            let dl_label = if snap.batch_downloading {
                                "Загрузка очереди...".to_string()
                            } else {
                                format!("↓ Скачать все MP3 ({})", pending_count)
                            };
                            let dl_enabled = pending_count > 0 && !snap.batch_downloading;
                            if ui
                                .add_enabled(
                                    dl_enabled,
                                    pill_button(
                                        &dl_label,
                                        palette::GEMINI_BLUE,
                                        palette::DARK_TEXT,
                                    )
                                    .min_size(egui::vec2(ui.available_width() - 105.0, 38.0)),
                                )
                                .clicked()
                            {
                                self.backend.trigger_download_all();
                            }
                            if ui
                                .add_enabled(
                                    !queue_items.is_empty(),
                                    pill_button("Очистить", palette::ELEVATED, palette::MUTED)
                                        .min_size(egui::vec2(95.0, 38.0)),
                                )
                                .clicked()
                            {
                                self.confirm_clear_queue = true;
                            }
                        });
                        ui.add_space(6.0);
                        ui.horizontal(|ui| {
                            ui.add(
                                egui::TextEdit::singleline(&mut self.queue_search)
                                    .desired_width(ui.available_width() - 10.0)
                                    .hint_text("Поиск по треку, автору, #коду или user_id..."),
                            );
                        });
                        if !self.queue_user_filter.is_empty() {
                            ui.add_space(4.0);
                            ui.horizontal(|ui| {
                                status_chip(
                                    ui,
                                    &format!("Фильтр user_id: {}", self.queue_user_filter),
                                    palette::BLUE_BG,
                                    palette::GEMINI_BLUE,
                                );
                                if ui
                                    .add(pill_button("Сбросить ✕", palette::ELEVATED, palette::MUTED))
                                    .clicked()
                                {
                                    self.queue_user_filter.clear();
                                }
                            });
                        }
                        if !self.toast_msg.is_empty() {
                            ui.add_space(4.0);
                            ui.horizontal(|ui| {
                                ui.label(
                                    egui::RichText::new(&self.toast_msg)
                                        .size(11.5)
                                        .color(palette::GEMINI_BLUE),
                                );
                                if ui.small_button("OK").clicked() {
                                    self.toast_msg.clear();
                                }
                            });
                        }
                        ui.add_space(8.0);

                        let q_search = self.queue_search.trim().to_lowercase();
                        let q_user = self.queue_user_filter.trim().to_string();
                        let filtered_queue: Vec<&QueueItem> = queue_items
                            .iter()
                            .filter(|it| {
                                let ok_user = q_user.is_empty() || it.user_id == q_user;
                                let ok_search = q_search.is_empty()
                                    || it.title.to_lowercase().contains(&q_search)
                                    || it.artist.to_lowercase().contains(&q_search)
                                    || it.job_id.to_lowercase().contains(&q_search)
                                    || it.user_id.to_lowercase().contains(&q_search);
                                ok_user && ok_search
                            })
                            .collect();

                        if filtered_queue.is_empty() {
                            card_frame().show(ui, |ui| {
                                ui.vertical_centered(|ui| {
                                    ui.add_space(24.0);
                                    ui.label(
                                        egui::RichText::new("Очередь пуста")
                                            .size(16.0)
                                            .strong()
                                            .color(palette::TEXT),
                                    );
                                    ui.label(
                                        egui::RichText::new(
                                            "Перешли ссылки TikTok своему боту — они появятся здесь.",
                                        )
                                        .color(palette::MUTED),
                                    );
                                    ui.add_space(24.0);
                                });
                            });
                        } else {
                            egui::ScrollArea::vertical()
                                .id_salt("queue_scroll")
                                .show(ui, |ui| {
                                    for item in filtered_queue {
                                        card_frame().show(ui, |ui| {
                                            ui.horizontal(|ui| {
                                                ui.vertical(|ui| {
                                                    let dur = format_duration(item.duration_sec);
                                                    let dur_label = if item.official_duration_sec > item.duration_sec + 18 {
                                                        format!("{} / {}", dur, format_duration(item.official_duration_sec))
                                                    } else {
                                                        dur
                                                    };
                                                    let title_line = if dur_label.is_empty() {
                                                        item.title.clone()
                                                    } else {
                                                        format!("{}  ·  {}", item.title, dur_label)
                                                    };
                                                    ui.label(
                                                        egui::RichText::new(title_line)
                                                            .size(14.5)
                                                            .strong()
                                                            .color(palette::TEXT),
                                                    );
                                                    let sub = if item.album.is_empty() {
                                                        item.artist.clone()
                                                    } else {
                                                        format!("{} • {}", item.artist, item.album)
                                                    };
                                                    ui.label(
                                                        egui::RichText::new(sub)
                                                            .size(12.0)
                                                            .color(palette::MUTED),
                                                    );
                                                });
                                                ui.with_layout(
                                                    egui::Layout::right_to_left(
                                                        egui::Align::TOP,
                                                    ),
                                                    |ui| {
                                                        let (bg, fg) = match item.status {
                                                            QueueStatus::Queued => {
                                                                (palette::BLUE_BG, palette::GEMINI_BLUE)
                                                            }
                                                            QueueStatus::Working => {
                                                                (palette::ELEVATED, palette::AMBER)
                                                            }
                                                            QueueStatus::Done => {
                                                                (palette::GREEN_BG, palette::GREEN)
                                                            }
                                                            QueueStatus::Error => {
                                                                (palette::RED_BG, palette::RED)
                                                            }
                                                        };
                                                        status_chip(ui, item.status.label(), bg, fg);
                                                        if !item.local_path.is_empty()
                                                            && Path::new(&item.local_path).exists()
                                                        {
                                                            status_chip(
                                                                ui,
                                                                "На ПК",
                                                                palette::ELEVATED,
                                                                palette::GEMINI_LAVENDER,
                                                            );
                                                        }
                                                        match item.full_track_status.as_str() {
                                                            "done" => status_chip(
                                                                ui,
                                                                "Full ✓",
                                                                palette::GREEN_BG,
                                                                palette::GREEN,
                                                            ),
                                                            "pending" | "searching" => status_chip(
                                                                ui,
                                                                "Full…",
                                                                palette::BLUE_BG,
                                                                palette::GEMINI_BLUE,
                                                            ),
                                                            "failed" | "not_found" => status_chip(
                                                                ui,
                                                                "Full ✗",
                                                                palette::ELEVATED,
                                                                palette::MUTED,
                                                            ),
                                                            _ => {}
                                                        }
                                                    },
                                                );
                                            });
                                            if !item.error_note.is_empty() {
                                                ui.add_space(3.0);
                                                ui.label(
                                                    egui::RichText::new(&item.error_note)
                                                        .size(11.5)
                                                        .color(palette::RED),
                                                );
                                            }
                                            ui.add_space(8.0);
                                            ui.horizontal(|ui| {
                                                let preview_url = if !item.video_url.is_empty() {
                                                    &item.video_url
                                                } else if !item.audio_url.is_empty() {
                                                    &item.audio_url
                                                } else {
                                                    &item.tiktok_url
                                                };
                                                if ui
                                                    .add(pill_button(
                                                        "▶ Смотреть",
                                                        palette::ELEVATED,
                                                        palette::TEXT,
                                                    ))
                                                    .clicked()
                                                {
                                                    let _ = open::that(preview_url);
                                                }
                                                let can_dl = item.status != QueueStatus::Working;
                                                if ui
                                                    .add_enabled(
                                                        can_dl,
                                                        pill_button(
                                                            "↓ MP3",
                                                            palette::GEMINI_LAVENDER,
                                                            palette::DARK_TEXT,
                                                        ),
                                                    )
                                                    .clicked()
                                                {
                                                    self.backend
                                                        .trigger_download_one(item.id.clone());
                                                }
                                                if item.recognized
                                                    && (item.full_track_status == "not_found"
                                                        || item.full_track_status == "failed")
                                                    && ui
                                                        .add(pill_button(
                                                            "Full↻",
                                                            palette::ELEVATED,
                                                            palette::GEMINI_BLUE,
                                                        ))
                                                        .clicked()
                                                {
                                                    self.backend.trigger_full_track_one(item.id.clone());
                                                }
                                                if !item.local_path.is_empty()
                                                    && Path::new(&item.local_path).exists()
                                                {
                                                    if ui
                                                        .add(pill_button(
                                                            "📂",
                                                            palette::ELEVATED,
                                                            palette::GEMINI_BLUE,
                                                        ))
                                                        .clicked()
                                                    {
                                                        reveal_in_explorer(&item.local_path);
                                                    }
                                                }
                                                if item.sent_message_id > 0
                                                    || item.status == QueueStatus::Done
                                                {
                                                    if ui
                                                        .add(pill_button(
                                                            "TG",
                                                            palette::BLUE_BG,
                                                            palette::GEMINI_BLUE,
                                                        ))
                                                        .clicked()
                                                    {
                                                        if item.chat_id.starts_with("-100")
                                                            && item.sent_message_id > 0
                                                        {
                                                            let internal_id =
                                                                item.chat_id.trim_start_matches("-100");
                                                            let url = format!(
                                                                "https://t.me/c/{}/{}",
                                                                internal_id, item.sent_message_id
                                                            );
                                                            let _ = open::that(url);
                                                        } else {
                                                            let tag = format!("#{}", item.job_id);
                                                            ctx.copy_text(tag.clone());
                                                            self.toast_msg = format!(
                                                                "Скопирован {} — найди в чате бота",
                                                                tag
                                                            );
                                                        }
                                                    }
                                                }
                                                ui.with_layout(
                                                    egui::Layout::right_to_left(
                                                        egui::Align::Center,
                                                    ),
                                                    |ui| {
                                                        if ui
                                                            .add(pill_button(
                                                                "✕",
                                                                palette::ELEVATED,
                                                                palette::MUTED,
                                                            ))
                                                            .clicked()
                                                        {
                                                            self.backend
                                                                .queue_soft_delete(&item.id);
                                                        }
                                                    },
                                                );
                                            });
                                        });
                                        ui.add_space(8.0);
                                    }
                                });
                        }
                    }
                    Tab::Advanced => {
                        egui::ScrollArea::vertical().show(ui, |ui| {
                            // Queue mode & Recognition
                            card_frame().show(ui, |ui| {
                                ui.label(
                                    egui::RichText::new("Режим очереди и распознавания")
                                        .strong()
                                        .color(palette::TEXT),
                                );
                                ui.add_space(4.0);
                                if ui
                                    .checkbox(
                                        &mut self.cfg.queue_mode,
                                        "Складывать ссылки в очередь (кнопки в Telegram)",
                                    )
                                    .changed()
                                {
                                    self.backend.save_config(self.cfg.clone());
                                }
                                if ui
                                    .checkbox(
                                        &mut self.cfg.recognize_tracks,
                                        "Распознавать трек (AudD) + кнопки площадок",
                                    )
                                    .changed()
                                {
                                    self.backend.save_config(self.cfg.clone());
                                }
                                if ui
                                    .checkbox(
                                        &mut self.cfg.find_full_track,
                                        "Искать полную версию трека (Zaycev / Musify / Hitmo)",
                                    )
                                    .changed()
                                {
                                    self.backend.save_config(self.cfg.clone());
                                }
                                if ui
                                    .checkbox(
                                        &mut self.cfg.auto_process,
                                        "Автопилот: сразу скачивать MP3 и искать полную версию",
                                    )
                                    .changed()
                                {
                                    self.backend.save_config(self.cfg.clone());
                                }
                                if ui
                                    .checkbox(
                                        &mut self.cfg.reply_status,
                                        "Показывать статус загрузки в Telegram",
                                    )
                                    .changed()
                                {
                                    self.backend.save_config(self.cfg.clone());
                                }
                                let audd_status = if snap.audd_cooldown_remaining_min > 0 {
                                    format!("AudD: пауза {}м", snap.audd_cooldown_remaining_min)
                                } else {
                                    "AudD: активен".to_string()
                                };
                                ui.label(
                                    egui::RichText::new(audd_status)
                                        .size(12.0)
                                        .color(if snap.audd_cooldown_remaining_min > 0 {
                                            palette::AMBER
                                        } else {
                                            palette::GREEN
                                        }),
                                );
                                ui.add_space(4.0);
                                ui.label("AudD API токен:");
                                ui.horizontal(|ui| {
                                    ui.add(
                                        egui::TextEdit::singleline(&mut self.cfg.audd_token)
                                            .password(!self.show_audd_token)
                                            .desired_width(ui.available_width() - 44.0),
                                    );
                                    if ui
                                        .button(if self.show_audd_token {
                                            "🙈"
                                        } else {
                                            "👁"
                                        })
                                        .clicked()
                                    {
                                        self.show_audd_token = !self.show_audd_token;
                                    }
                                });
                                ui.add_space(6.0);
                                ui.label(
                                    egui::RichText::new("Cobalt API URL (YouTube-фallback для полных треков, необязательно)")
                                        .size(12.0)
                                        .color(palette::MUTED),
                                );
                                if ui
                                    .add(
                                        egui::TextEdit::singleline(&mut self.cfg.cobalt_api_url)
                                            .desired_width(ui.available_width())
                                            .hint_text("https://cobalt.твой-домен"),
                                    )
                                    .changed()
                                {
                                    self.backend.save_config(self.cfg.clone());
                                }
                                ui.label(
                                    egui::RichText::new("Cobalt API ключ (необязательно)")
                                        .size(12.0)
                                        .color(palette::MUTED),
                                );
                                if ui
                                    .add(
                                        egui::TextEdit::singleline(&mut self.cfg.cobalt_api_key)
                                            .password(true)
                                            .desired_width(ui.available_width()),
                                    )
                                    .changed()
                                {
                                    self.backend.save_config(self.cfg.clone());
                                }
                            });

                            ui.add_space(8.0);

                            // Access Control
                            card_frame().show(ui, |ui| {
                                ui.label(
                                    egui::RichText::new("Доступ к боту")
                                        .strong()
                                        .color(palette::TEXT),
                                );
                                ui.add_space(4.0);
                                ui.horizontal(|ui| {
                                    ui.radio_value(
                                        &mut self.cfg.access_mode,
                                        AccessMode::All,
                                        "Всем",
                                    );
                                    ui.radio_value(
                                        &mut self.cfg.access_mode,
                                        AccessMode::Whitelist,
                                        "Белый",
                                    );
                                    ui.radio_value(
                                        &mut self.cfg.access_mode,
                                        AccessMode::Blacklist,
                                        "Чёрный",
                                    );
                                });
                                ui.label(
                                    egui::RichText::new("@username или ID (через запятую или с новой строки):")
                                        .size(12.0)
                                        .color(palette::MUTED),
                                );
                                ui.add(
                                    egui::TextEdit::multiline(&mut self.cfg.access_list)
                                        .desired_rows(3)
                                        .desired_width(ui.available_width()),
                                );
                                ui.add_space(4.0);
                                ui.horizontal(|ui| {
                                    if ui.button("Добавить последнего").clicked() {
                                        let e = if !snap.last_username.is_empty() {
                                            format!("@{}", snap.last_username)
                                        } else {
                                            snap.last_chat_id.clone()
                                        };
                                        if !e.is_empty() {
                                            if !self.cfg.access_list.trim().is_empty() {
                                                self.cfg.access_list.push('\n');
                                            }
                                            self.cfg.access_list.push_str(&e);
                                            self.backend.save_config(self.cfg.clone());
                                        }
                                    }
                                    if ui.button("Сохранить").clicked() {
                                        self.backend.save_config(self.cfg.clone());
                                    }
                                });
                            });

                            ui.add_space(8.0);

                            // UserStore directory card (parity with Android)
                            card_frame().show(ui, |ui| {
                                let all_users = self.backend.users_list();
                                ui.horizontal(|ui| {
                                    ui.label(
                                        egui::RichText::new(format!(
                                            "Пользователи ({})",
                                            all_users.len()
                                        ))
                                        .strong()
                                        .color(palette::TEXT),
                                    );
                                });
                                ui.add_space(4.0);
                                ui.add(
                                    egui::TextEdit::singleline(&mut self.user_search)
                                        .desired_width(ui.available_width())
                                        .hint_text("Поиск по имени, @username или ID..."),
                                );
                                ui.add_space(4.0);
                                ui.horizontal(|ui| {
                                    ui.selectable_value(&mut self.user_filter_mode, 0, "Все");
                                    ui.selectable_value(&mut self.user_filter_mode, 1, "В списке");
                                    ui.selectable_value(&mut self.user_filter_mode, 2, "Не в списке");
                                });
                                ui.add_space(4.0);
                                let uq = self.user_search.trim().to_lowercase();
                                let mut shown = 0usize;
                                for u in &all_users {
                                    let in_list = access_list_contains(
                                        &self.cfg.access_list,
                                        &u.user_id,
                                        &u.username,
                                    );
                                    if self.user_filter_mode == 1 && !in_list {
                                        continue;
                                    }
                                    if self.user_filter_mode == 2 && in_list {
                                        continue;
                                    }
                                    if !uq.is_empty()
                                        && !u.user_id.to_lowercase().contains(&uq)
                                        && !u.username.to_lowercase().contains(&uq)
                                        && !u.display_name.to_lowercase().contains(&uq)
                                    {
                                        continue;
                                    }
                                    shown += 1;
                                    if shown > 80 {
                                        break;
                                    }
                                    ui.horizontal(|ui| {
                                        let label_name = if !u.display_name.is_empty() {
                                            if !u.username.is_empty() {
                                                format!("{} (@{})", u.display_name, u.username)
                                            } else {
                                                u.display_name.clone()
                                            }
                                        } else if !u.username.is_empty() {
                                            format!("@{}", u.username)
                                        } else {
                                            u.user_id.clone()
                                        };
                                        ui.vertical(|ui| {
                                            ui.label(
                                                egui::RichText::new(label_name)
                                                    .size(12.5)
                                                    .strong()
                                                    .color(palette::TEXT),
                                            );
                                            ui.label(
                                                egui::RichText::new(format!(
                                                    "ID: {} · ссылок: {} · отпр.: {} · ошибок: {} · игнор: {}",
                                                    u.user_id,
                                                    u.links_count,
                                                    u.sent_count,
                                                    u.error_count,
                                                    u.ignored_count
                                                ))
                                                .size(11.0)
                                                .color(palette::MUTED),
                                            );
                                        });
                                        ui.with_layout(
                                            egui::Layout::right_to_left(egui::Align::Center),
                                            |ui| {
                                                if ui
                                                    .add(pill_button(
                                                        "Очередь",
                                                        palette::ELEVATED,
                                                        palette::GEMINI_BLUE,
                                                    ))
                                                    .clicked()
                                                {
                                                    self.queue_user_filter = u.user_id.clone();
                                                    self.tab = Tab::Queue;
                                                }
                                                if in_list {
                                                    if ui
                                                        .add(pill_button(
                                                            "Убрать",
                                                            palette::RED_BG,
                                                            palette::RED,
                                                        ))
                                                        .clicked()
                                                    {
                                                        self.cfg.access_list = access_list_set(
                                                            &self.cfg.access_list,
                                                            &u.user_id,
                                                            &u.username,
                                                            false,
                                                        );
                                                        self.backend.save_config(self.cfg.clone());
                                                    }
                                                } else {
                                                    let add_label = match self.cfg.access_mode {
                                                        AccessMode::Whitelist => "В БС",
                                                        AccessMode::Blacklist => "В ЧС",
                                                        AccessMode::All => "+ В список",
                                                    };
                                                    if ui
                                                        .add(pill_button(
                                                            add_label,
                                                            palette::GREEN_BG,
                                                            palette::GREEN,
                                                        ))
                                                        .clicked()
                                                    {
                                                        self.cfg.access_list = access_list_set(
                                                            &self.cfg.access_list,
                                                            &u.user_id,
                                                            &u.username,
                                                            true,
                                                        );
                                                        self.backend.save_config(self.cfg.clone());
                                                    }
                                                }
                                            },
                                        );
                                    });
                                    ui.separator();
                                }
                                if shown == 0 {
                                    ui.label(
                                        egui::RichText::new("Пока нет подходящих пользователей.")
                                            .size(12.0)
                                            .color(palette::MUTED),
                                    );
                                }
                            });

                            ui.add_space(8.0);

                            // LAN Sync server card (Phase 1)
                            card_frame().show(ui, |ui| {
                                ui.horizontal(|ui| {
                                    ui.label(
                                        egui::RichText::new("Устройства рядом (LAN Sync)")
                                            .strong()
                                            .color(palette::TEXT),
                                    );
                                    if snap.lan_listening {
                                        status_chip(
                                            ui,
                                            "● Слушает Wi-Fi",
                                            palette::GREEN_BG,
                                            palette::GREEN,
                                        );
                                    } else {
                                        status_chip(
                                            ui,
                                            "Выключен",
                                            palette::ELEVATED,
                                            palette::MUTED,
                                        );
                                    }
                                });
                                ui.add_space(4.0);
                                if ui
                                    .checkbox(
                                        &mut self.cfg.lan_sync_enabled,
                                        "Разрешить подключение Android-приложения в локальной сети",
                                    )
                                    .changed()
                                {
                                    self.backend.save_config(self.cfg.clone());
                                    if self.cfg.lan_sync_enabled && !snap.lan_listening {
                                        lan_sync::spawn_server(
                                            self.backend.clone(),
                                            self.cfg.lan_sync_port,
                                        );
                                    }
                                }
                                let lan_ip = lan_sync::detect_lan_ip();
                                let uri = lan_sync::build_pairing_uri(
                                    &lan_ip,
                                    self.cfg.lan_sync_port,
                                    &self.cfg.lan_sync_token,
                                    &self.cfg.device_name,
                                    &self.cfg.device_id,
                                );
                                ui.label(
                                    egui::RichText::new(format!(
                                        "Адрес: {}:{}  •  Последнее подключение: {}",
                                        lan_ip,
                                        self.cfg.lan_sync_port,
                                        if snap.lan_last_peer.is_empty() {
                                            "нет"
                                        } else {
                                            &snap.lan_last_peer
                                        }
                                    ))
                                    .size(12.0)
                                    .color(palette::MUTED),
                                );
                                ui.add_space(4.0);
                                ui.horizontal(|ui| {
                                    if ui
                                        .add(pill_button(
                                            "Копировать код подключения",
                                            palette::GEMINI_BLUE,
                                            palette::DARK_TEXT,
                                        ))
                                        .clicked()
                                    {
                                        ctx.output_mut(|o| {
                                            o.copied_text = uri.clone();
                                        });
                                        self.backend.log("Код подключения LAN Sync скопирован.");
                                    }
                                    if ui.button("Обновить токен").clicked() {
                                        self.cfg.lan_sync_token = make_sync_token();
                                        self.backend.save_config(self.cfg.clone());
                                        self.backend.log("Токен LAN Sync обновлён.");
                                    }
                                });
                            });

                            ui.add_space(8.0);

                            // Updates
                            card_frame().show(ui, |ui| {
                                ui.label(
                                    egui::RichText::new(format!(
                                        "Обновления (v{})",
                                        APP_VERSION
                                    ))
                                    .strong()
                                    .color(palette::TEXT),
                                );
                                ui.add_space(4.0);
                                ui.horizontal(|ui| {
                                    ui.add(
                                        egui::TextEdit::singleline(&mut self.cfg.github_repo)
                                            .desired_width(ui.available_width() - 105.0)
                                            .hint_text("owner/repo"),
                                    );
                                    if ui.button("Проверить").clicked() {
                                        self.backend.save_config(self.cfg.clone());
                                        self.backend.check_updates();
                                    }
                                });
                                ui.label(
                                    egui::RichText::new(&snap.update_status)
                                        .size(12.0)
                                        .color(palette::MUTED),
                                );
                                if !snap.update_url.is_empty()
                                    && ui.button("Скачать и обновить").clicked()
                                {
                                    self.backend.apply_update(snap.update_url.clone());
                                }
                            });

                            ui.add_space(8.0);

                            // Journal
                            card_frame().show(ui, |ui| {
                                ui.horizontal(|ui| {
                                    ui.label(
                                        egui::RichText::new("Технический журнал")
                                            .strong()
                                            .color(palette::TEXT),
                                    );
                                    ui.label(
                                        egui::RichText::new(format!(
                                            "распозн.: {} • игнор: {}",
                                            snap.recognized_hits, snap.ignored_count
                                        ))
                                        .size(11.5)
                                        .color(palette::MUTED),
                                    );
                                });
                                ui.add_space(4.0);
                                ui.horizontal(|ui| {
                                    ui.toggle_value(&mut self.log_errors_only, "Только ошибки");
                                    if ui.button("Копировать").clicked() {
                                        ctx.output_mut(|o| {
                                            o.copied_text = snap.logs.join("\n");
                                        });
                                    }
                                    if ui.button("Очистить").clicked() {
                                        self.backend.snap.lock().unwrap().logs.clear();
                                    }
                                    if ui.button("Сброс счётчиков").clicked() {
                                        self.backend.reset_counters();
                                    }
                                });
                                ui.add(
                                    egui::TextEdit::singleline(&mut self.log_filter)
                                        .desired_width(ui.available_width())
                                        .hint_text("Поиск по #XXXX..."),
                                );
                                ui.add_space(4.0);
                                let q = self.log_filter.trim().to_lowercase();
                                for line in snap.logs.iter().filter(|l| {
                                    let matches_err = !self.log_errors_only
                                        || ["ошиб", "сбой", "пауза", "err"]
                                            .iter()
                                            .any(|k| l.to_lowercase().contains(k));
                                    let matches_q = q.is_empty() || l.to_lowercase().contains(&q);
                                    matches_err && matches_q
                                }) {
                                    ui.monospace(line);
                                }
                            });
                        });
                    }
                }
            });

        if !self.cfg.win_autostart_prompted && !self.confirm_clear_queue {
            egui::Window::new("Автозапуск Windows")
                .collapsible(false)
                .resizable(false)
                .anchor(egui::Align2::CENTER_CENTER, egui::vec2(0.0, 0.0))
                .show(ctx, |ui| {
                    ui.label("Добавить TikTok MP3 Bot в автозапуск Windows, чтобы бот запускался вместе с ПК?");
                    ui.add_space(10.0);
                    ui.horizontal(|ui| {
                        if ui
                            .add(pill_button("Нет, не сейчас", palette::ELEVATED, palette::TEXT))
                            .clicked()
                        {
                            self.cfg.win_autostart_prompted = true;
                            self.cfg.win_autostart_enabled = false;
                            self.backend.save_config(self.cfg.clone());
                        }
                        if ui
                            .add(pill_button("Да, добавить", palette::GEMINI_BLUE, palette::DARK_TEXT))
                            .clicked()
                        {
                            self.cfg.win_autostart_prompted = true;
                            match set_windows_autostart(true) {
                                Ok(()) => {
                                    self.cfg.win_autostart_enabled = true;
                                    self.toast_msg = "Добавлено в автозапуск Windows".to_string();
                                }
                                Err(e) => {
                                    self.cfg.win_autostart_enabled = false;
                                    self.backend.log(format!("Ошибка автозапуска: {}", e));
                                }
                            }
                            self.backend.save_config(self.cfg.clone());
                        }
                    });
                });
        }

        if self.confirm_clear_queue {
            egui::Window::new("Очистить очередь?")
                .collapsible(false)
                .resizable(false)
                .anchor(egui::Align2::CENTER_CENTER, egui::vec2(0.0, 0.0))
                .show(ctx, |ui| {
                    ui.label("Все элементы очереди и истории на этом ПК будут помечены удалёнными.");
                    ui.add_space(10.0);
                    ui.horizontal(|ui| {
                        if ui
                            .add(pill_button("Отмена", palette::ELEVATED, palette::TEXT))
                            .clicked()
                        {
                            self.confirm_clear_queue = false;
                        }
                        if ui
                            .add(pill_button("Очистить", palette::RED_BG, palette::RED))
                            .clicked()
                        {
                            self.backend.queue_clear_all();
                            self.confirm_clear_queue = false;
                            self.toast_msg = "Очередь очищена".to_string();
                        }
                    });
                });
        }
    }
}

fn main() -> eframe::Result<()> {
    let options = eframe::NativeOptions {
        viewport: {
            let mut vb = egui::ViewportBuilder::default()
                .with_inner_size([560.0, 680.0])
                .with_min_inner_size([460.0, 500.0])
                .with_title("TikTok MP3 Bot");
            if let Some(icon) = load_window_icon() {
                vb = vb.with_icon(icon);
            }
            vb
        },
        ..Default::default()
    };
    eframe::run_native(
        "TikTok MP3 Bot",
        options,
        Box::new(|cc| Ok(Box::new(BotApp::new(cc)))),
    )
}
