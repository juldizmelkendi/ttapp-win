// v1.2 Native Shazam recognition for Windows — port of shazam_native/src/lib.rs (JNI stripped).
// Pure Rust: symphonia decode -> FFT peaks -> Shazam signature -> amp.shazam.com discovery.
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use crc32fast::Hasher;
use rand::RngCore;
use reqwest::Client;
use rustfft::{num_complex::Complex, FftPlanner};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::f32::consts::PI;
use std::io::Cursor;
use symphonia::core::audio::SampleBuffer;
use symphonia::core::codecs::{DecoderOptions, CODEC_TYPE_NULL};
use symphonia::core::formats::FormatOptions;
use symphonia::core::io::MediaSourceStream;
use symphonia::core::meta::MetadataOptions;
use symphonia::core::probe::Hint;

const TARGET_SR: usize = 16_000;
const FFT_SIZE: usize = 2048;
const STEP_SIZE: usize = 128;
const MAX_SAMPLES: usize = TARGET_SR * 12;

pub struct ShazamMatch {
    pub artist: String,
    pub title: String,
    pub album: String,
    pub cover_url: String,
    pub shazam_url: String,
    pub apple_url: String,
    pub spotify_url: String,
}

fn decode_mp3_to_mono_16k(mp3_bytes: Vec<u8>) -> Result<(Vec<i16>, u32), String> {
    let mss = MediaSourceStream::new(Box::new(Cursor::new(mp3_bytes)), Default::default());
    let mut hint = Hint::new();
    hint.with_extension("mp3");

    let probed = symphonia::default::get_probe()
        .format(&hint, mss, &FormatOptions::default(), &MetadataOptions::default())
        .map_err(|e| format!("probe error: {e}"))?;

    let mut format = probed.format;
    let track = format
        .tracks()
        .iter()
        .find(|t| t.codec_params.codec != CODEC_TYPE_NULL)
        .ok_or_else(|| "no audio track".to_string())?;

    let track_id = track.id;
    let src_sr = track.codec_params.sample_rate.unwrap_or(44_100) as usize;
    let channels = track.codec_params.channels.map(|c| c.count()).unwrap_or(1);

    let mut decoder = symphonia::default::get_codecs()
        .make(&track.codec_params, &DecoderOptions::default())
        .map_err(|e| format!("decoder error: {e}"))?;

    let skip_src = src_sr * 4;
    let max_src = src_sr * 16;
    let mut seen_src = 0usize;
    let mut mono_src = Vec::with_capacity(src_sr * 12);

    while seen_src < max_src {
        let packet = match format.next_packet() {
            Ok(p) => p,
            Err(_) => break,
        };
        if packet.track_id() != track_id {
            continue;
        }
        let decoded = match decoder.decode(&packet) {
            Ok(d) => d,
            Err(_) => continue,
        };
        let spec = *decoded.spec();
        let frames = decoded.frames();
        let mut sbuf = SampleBuffer::<f32>::new(frames as u64, spec);
        sbuf.copy_interleaved_ref(decoded);
        let samples = sbuf.samples();
        let ch = spec.channels.count().max(channels).max(1);

        for f in 0..frames {
            seen_src += 1;
            if seen_src < skip_src {
                continue;
            }
            let mut sum = 0.0f32;
            for c in 0..ch {
                sum += samples[f * ch + c];
            }
            mono_src.push(sum / ch as f32);
            if mono_src.len() >= src_sr * 12 {
                break;
            }
        }
    }

    if mono_src.len() < FFT_SIZE {
        return Err("audio too short".to_string());
    }

    let ratio = src_sr as f64 / TARGET_SR as f64;
    let out_len = ((mono_src.len() as f64) / ratio) as usize;
    let out_len = out_len.min(MAX_SAMPLES);
    let mut out = Vec::with_capacity(out_len);
    for i in 0..out_len {
        let pos = i as f64 * ratio;
        let idx = pos.floor() as usize;
        let frac = (pos - idx as f64) as f32;
        let s0 = mono_src[idx];
        let s1 = mono_src[(idx + 1).min(mono_src.len() - 1)];
        let val = (s0 + (s1 - s0) * frac).clamp(-1.0, 1.0);
        out.push((val * 32767.0) as i16);
    }

    let len = out.len() as u32;
    Ok((out, len))
}

fn generate_shazam_sig(samples: &[i16], num_samples: u32) -> String {
    let mut window = [0.0f32; FFT_SIZE];
    for i in 0..FFT_SIZE {
        window[i] = 0.5 - 0.5 * (2.0 * PI * i as f32 / FFT_SIZE as f32).cos();
    }

    let mut planner = FftPlanner::<f32>::new();
    let fft = planner.plan_fft_forward(FFT_SIZE);

    let mut ffts: Vec<[f32; FFT_SIZE / 2 + 1]> = Vec::new();
    let mut buf = vec![Complex { re: 0.0f32, im: 0.0f32 }; FFT_SIZE];

    let mut offset = 0usize;
    while offset + FFT_SIZE <= samples.len() {
        for i in 0..FFT_SIZE {
            buf[i].re = samples[offset + i] as f32 * window[i];
            buf[i].im = 0.0;
        }
        fft.process(&mut buf);
        let mut mag = [0.0f32; FFT_SIZE / 2 + 1];
        for i in 0..=(FFT_SIZE / 2) {
            let m = (buf[i].re * buf[i].re + buf[i].im * buf[i].im) / (1 << 17) as f32;
            mag[i] = m.max(1e-10);
        }
        ffts.push(mag);
        offset += STEP_SIZE;
    }

    let bands: [(u32, usize, usize); 4] = [
        (0, 32, 66),
        (1, 66, 185),
        (2, 185, 448),
        (3, 448, 704),
    ];

    let mut peaks_by_band: BTreeMap<u32, Vec<(u32, u16, u16)>> = BTreeMap::new();
    for &(b_id, _, _) in &bands {
        peaks_by_band.insert(b_id, Vec::new());
    }

    if ffts.len() > 12 {
        for pass in 4..(ffts.len() - 4) {
            for bin in 32..700 {
                let val = ffts[pass][bin];
                if val < 1.0 / 64.0 {
                    continue;
                }
                let mut is_max = true;
                for dt in [-2isize, -1, 1, 2] {
                    if ffts[(pass as isize + dt) as usize][bin] >= val {
                        is_max = false;
                        break;
                    }
                }
                if !is_max {
                    continue;
                }
                for df in [-2isize, -1, 1, 2] {
                    if ffts[pass][(bin as isize + df) as usize] >= val {
                        is_max = false;
                        break;
                    }
                }
                if !is_max {
                    continue;
                }

                let band_id = bands
                    .iter()
                    .find(|&&(_, lo, hi)| bin >= lo && bin < hi)
                    .map(|&(id, _, _)| id);

                if let Some(bid) = band_id {
                    let fft_m1 = ffts[pass][bin - 1].ln().max(-20.0);
                    let fft_0 = ffts[pass][bin].ln().max(-20.0);
                    let fft_p1 = ffts[pass][bin + 1].ln().max(-20.0);
                    let mag_log = (val.ln() * 1477.3 + 6144.0).clamp(0.0, 65535.0) as u16;
                    let denom = 2.0 * (fft_m1 - 2.0 * fft_0 + fft_p1);
                    let adj = if denom.abs() > 1e-6 {
                        (fft_m1 - fft_p1) / denom
                    } else {
                        0.0
                    };
                    let corrected_bin = ((bin as f32 + adj) * 64.0).clamp(0.0, 65535.0) as u16;
                    if let Some(list) = peaks_by_band.get_mut(&bid) {
                        list.push((pass as u32, mag_log, corrected_bin));
                    }
                }
            }
        }
    }

    let mut contents = Vec::<u8>::new();
    for (band_id, mut list) in peaks_by_band {
        if list.is_empty() {
            continue;
        }
        list.sort_by(|a, b| b.1.cmp(&a.1));
        list.truncate(250);
        list.sort_by_key(|p| p.0);

        let mut band_buf = Vec::<u8>::new();
        let mut prev_pass = 0u32;
        for (pass, mag, bin) in list {
            let delta = pass.saturating_sub(prev_pass);
            if delta >= 255 {
                band_buf.push(0xff);
                band_buf.extend_from_slice(&pass.to_le_bytes());
            } else {
                band_buf.push(delta as u8);
            }
            band_buf.extend_from_slice(&mag.to_le_bytes());
            band_buf.extend_from_slice(&bin.to_le_bytes());
            prev_pass = pass;
        }
        while band_buf.len() % 4 != 0 {
            band_buf.push(0);
        }
        contents.extend_from_slice(&(0x6003_0040u32 + band_id).to_le_bytes());
        contents.extend_from_slice(&(band_buf.len() as u32).to_le_bytes());
        contents.extend_from_slice(&band_buf);
    }

    let size_minus_header = (contents.len() + 8) as u32;
    let mut raw = Vec::<u8>::with_capacity(48 + 8 + contents.len());
    raw.extend_from_slice(&0xcafe_babeu32.to_le_bytes());
    raw.extend_from_slice(&0u32.to_le_bytes());
    raw.extend_from_slice(&size_minus_header.to_le_bytes());
    raw.extend_from_slice(&0x9411_9c00u32.to_le_bytes());
    raw.extend_from_slice(&[0u8; 12]);
    raw.extend_from_slice(&(3u32 << 27).to_le_bytes());
    raw.extend_from_slice(&[0u8; 8]);
    let n_samples_adj = num_samples + (TARGET_SR as f32 * 0.24) as u32;
    raw.extend_from_slice(&n_samples_adj.to_le_bytes());
    raw.extend_from_slice(&((15u32 << 19) + 0x40000).to_le_bytes());

    raw.extend_from_slice(&0x4000_0000u32.to_le_bytes());
    raw.extend_from_slice(&(contents.len() as u32).to_le_bytes());
    raw.extend_from_slice(&contents);

    let mut hasher = Hasher::new();
    hasher.update(&raw[8..]);
    let crc = hasher.finalize();
    raw[4..8].copy_from_slice(&crc.to_le_bytes());

    format!("data:audio/vnd.shazam.sig;base64,{}", B64.encode(raw))
}

/// Build the Shazam signature URI from raw MP3 bytes (None if decode fails / too short).
pub fn generate_signature(mp3_bytes: Vec<u8>) -> Option<String> {
    let (samples, n) = decode_mp3_to_mono_16k(mp3_bytes).ok()?;
    Some(generate_shazam_sig(&samples, n))
}

fn rand_uuid_upper() -> String {
    let mut b = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut b);
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    let h = hex::encode(b);
    format!(
        "{}-{}-{}-{}-{}",
        &h[0..8], &h[8..12], &h[12..16], &h[16..20], &h[20..32]
    )
    .to_uppercase()
}

/// Recognize a track via the Shazam discovery API (free, no quota). Mirrors Android recognizeWithShazamNative.
pub async fn recognize(http: &Client, mp3_bytes: Vec<u8>) -> Option<ShazamMatch> {
    if mp3_bytes.is_empty() {
        return None;
    }
    let sig = generate_signature(mp3_bytes)?;
    let payload = json!({
        "timezone": "Europe/Kyiv",
        "signature": { "uri": sig, "samplems": 12000 },
        "timestamp": crate::now_ms(),
        "context": {},
        "geolocation": {}
    });
    let url = format!(
        "https://amp.shazam.com/discovery/v5/en/US/android/-/tag/{}/{}",
        rand_uuid_upper(),
        rand_uuid_upper()
    );
    let resp = http
        .post(&url)
        .header("User-Agent", "Dalvik/2.1.0 (Linux; U; Android 13)")
        .header("Accept", "application/json")
        .json(&payload)
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let root: Value = resp.json().await.ok()?;
    let track = root.get("track")?;
    let title = track.get("title").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
    if title.is_empty() {
        return None;
    }
    let artist = track.get("subtitle").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
    let shazam_url = track.get("url").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
    let cover_url = track
        .get("images")
        .and_then(|i| i.get("coverart"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let album = track
        .get("sections")
        .and_then(|s| s.as_array())
        .and_then(|arr| {
            arr.iter().find_map(|sec| {
                sec.get("metadata")
                    .and_then(|m| m.as_array())
                    .and_then(|items| {
                        items.iter().find_map(|it| {
                            if it.get("title").and_then(|t| t.as_str()) == Some("Album") {
                                it.get("text").and_then(|t| t.as_str()).map(|s| s.to_string())
                            } else {
                                None
                            }
                        })
                    })
            })
        })
        .unwrap_or_default();

    let mut apple_url = String::new();
    let mut spotify_url = String::new();
    if let Some(options) = track.get("hub").and_then(|h| h.get("options")).and_then(|o| o.as_array()) {
        for opt in options {
            if let Some(actions) = opt.get("actions").and_then(|a| a.as_array()) {
                for act in actions {
                    let uri = act.get("uri").and_then(|u| u.as_str()).unwrap_or("");
                    if apple_url.is_empty() && uri.starts_with("https://music.apple.com") {
                        apple_url = uri.to_string();
                    }
                    if spotify_url.is_empty() && uri.starts_with("https://open.spotify.com") {
                        spotify_url = uri.to_string();
                    }
                }
            }
        }
    }
    if let Some(providers) = track.get("hub").and_then(|h| h.get("providers")).and_then(|p| p.as_array()) {
        for prov in providers {
            if spotify_url.is_empty() {
                if let Some(actions) = prov.get("actions").and_then(|a| a.as_array()) {
                    for act in actions {
                        let uri = act.get("uri").and_then(|u| u.as_str()).unwrap_or("");
                        if uri.starts_with("https://open.spotify.com") {
                            spotify_url = uri.to_string();
                            break;
                        }
                    }
                }
            }
        }
    }

    Some(ShazamMatch {
        artist,
        title,
        album,
        cover_url,
        shazam_url,
        apple_url,
        spotify_url,
    })
}
