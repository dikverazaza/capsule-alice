//! Streaming MP3 / AAC / HLS -> signed 16-bit little-endian PCM decoder for Capsula Mini.
//!
//! This helper deliberately does not open PulseAudio, /dev/log, sysfs, or any
//! voice-agent resource. It writes raw 44.1 kHz stereo PCM to stdout; the
//! Rust PlaybackSupervisor pipes stdout into the firmware's existing paplay.

use std::collections::{HashSet, VecDeque};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::sync::{mpsc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Context, Result};
use reqwest::blocking::{Client, Response};
use reqwest::Url;
use symphonia::core::codecs::audio::AudioDecoderOptions;
use symphonia::core::errors::Error as SymphoniaError;
use symphonia::core::formats::probe::Hint;
use symphonia::core::formats::{FormatOptions, TrackType};
use symphonia::core::io::{MediaSource, MediaSourceStream};
use symphonia::core::meta::MetadataOptions;
use symphonia::default::{get_codecs, get_probe};

const OUTPUT_RATE: u32 = 44_100;
const USER_AGENT: &str = "Mozilla/5.0 (X11; Linux aarch64) AppleWebKit/537.36 CapsulaAudio/0.2";
const MAX_CONSECUTIVE_DECODE_ERRORS: usize = 16;

/// Reqwest's blocking Response with an initial peek buffer for format sniffing.
struct HttpMediaSource {
    prefix: Vec<u8>,
    prefix_pos: usize,
    response: Mutex<Response>,
    content_length: Option<u64>,
}

impl HttpMediaSource {
    fn new(prefix: Vec<u8>, response: Response) -> Self {
        let content_length = response.content_length();
        Self {
            prefix,
            prefix_pos: 0,
            response: Mutex::new(response),
            content_length,
        }
    }
}

impl Read for HttpMediaSource {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.prefix_pos < self.prefix.len() {
            let avail = self.prefix.len() - self.prefix_pos;
            let n = avail.min(buffer.len());
            buffer[..n].copy_from_slice(&self.prefix[self.prefix_pos..self.prefix_pos + n]);
            self.prefix_pos += n;
            return Ok(n);
        }
        let mut response = self
            .response
            .lock()
            .map_err(|_| io::Error::new(io::ErrorKind::Other, "HTTP stream lock poisoned"))?;
        response.read(buffer).map_err(|error| {
            // reqwest can retain the full signed URL in nested body errors.
            // Keep logs useful without leaking a temporary Yandex token URL.
            io::Error::new(error.kind(), "HTTP audio stream read failed")
        })
    }
}

impl Seek for HttpMediaSource {
    fn seek(&mut self, _position: SeekFrom) -> io::Result<u64> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "HTTP audio stream is not seekable",
        ))
    }
}

impl MediaSource for HttpMediaSource {
    fn is_seekable(&self) -> bool {
        false
    }

    fn byte_len(&self) -> Option<u64> {
        self.content_length
    }
}

/// Thread-backed byte stream fed by the HLS segment fetcher.
struct ChannelMediaSource {
    rx: Mutex<mpsc::Receiver<Vec<u8>>>,
    buf: Vec<u8>,
    pos: usize,
    eof: bool,
}

impl ChannelMediaSource {
    fn new(rx: mpsc::Receiver<Vec<u8>>, first_chunk: Vec<u8>) -> Self {
        Self {
            rx: Mutex::new(rx),
            buf: first_chunk,
            pos: 0,
            eof: false,
        }
    }
}

impl Read for ChannelMediaSource {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        while self.pos >= self.buf.len() {
            if self.eof {
                return Ok(0);
            }
            let next = {
                let rx = self
                    .rx
                    .lock()
                    .map_err(|_| io::Error::new(io::ErrorKind::Other, "HLS channel lock poisoned"))?;
                rx.recv()
            };
            match next {
                Ok(chunk) if chunk.is_empty() => continue,
                Ok(chunk) => {
                    self.buf = chunk;
                    self.pos = 0;
                }
                Err(_) => {
                    self.eof = true;
                    return Ok(0);
                }
            }
        }
        let avail = self.buf.len() - self.pos;
        let n = avail.min(out.len());
        out[..n].copy_from_slice(&self.buf[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

impl Seek for ChannelMediaSource {
    fn seek(&mut self, _pos: SeekFrom) -> io::Result<u64> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "HLS live stream is not seekable",
        ))
    }
}

impl MediaSource for ChannelMediaSource {
    fn is_seekable(&self) -> bool {
        false
    }

    fn byte_len(&self) -> Option<u64> {
        None
    }
}

/// Streaming linear resampler. It keeps one boundary frame between packets,
/// so packet boundaries do not introduce clicks or gaps.
struct StereoResampler {
    input_rate: u32,
    step: f64,
    position: f64,
    input_frames: u64,
    output_frames: u64,
    pending: Vec<[f32; 2]>,
}

impl StereoResampler {
    fn new(input_rate: u32) -> Result<Self> {
        if input_rate == 0 {
            bail!("MP3 stream reported a zero sample rate");
        }
        Ok(Self {
            input_rate,
            step: input_rate as f64 / OUTPUT_RATE as f64,
            position: 0.0,
            input_frames: 0,
            output_frames: 0,
            pending: Vec::with_capacity(4096),
        })
    }

    fn push(&mut self, input: &[[f32; 2]]) -> Vec<[f32; 2]> {
        self.input_frames = self.input_frames.saturating_add(input.len() as u64);
        self.pending.extend_from_slice(input);
        let mut output = Vec::with_capacity(
            ((input.len() as f64 * OUTPUT_RATE as f64 / self.input_rate as f64).ceil() as usize)
                .saturating_add(2),
        );

        while self.position + 1.0 < self.pending.len() as f64 {
            let left_index = self.position.floor() as usize;
            let fraction = (self.position - left_index as f64) as f32;
            let a = self.pending[left_index];
            let b = self.pending[left_index + 1];
            output.push([
                a[0] + (b[0] - a[0]) * fraction,
                a[1] + (b[1] - a[1]) * fraction,
            ]);
            self.position += self.step;
        }

        // Retain the last source frame for interpolation with the next packet.
        let consumed = (self.position.floor() as usize)
            .min(self.pending.len().saturating_sub(1));
        if consumed > 0 {
            self.pending.drain(0..consumed);
            self.position -= consumed as f64;
        }
        self.output_frames = self.output_frames.saturating_add(output.len() as u64);
        output
    }

    fn finish(&mut self) -> Vec<[f32; 2]> {
        let target_frames = ((self.input_frames as u128 * OUTPUT_RATE as u128
            + (self.input_rate as u128 / 2))
            / self.input_rate as u128) as u64;
        let mut output = Vec::new();
        while !self.pending.is_empty() && self.output_frames < target_frames {
            let left_index = (self.position.floor() as usize).min(self.pending.len() - 1);
            let fraction = (self.position - left_index as f64).clamp(0.0, 1.0) as f32;
            let a = self.pending[left_index];
            let b = self.pending[(left_index + 1).min(self.pending.len() - 1)];
            output.push([
                a[0] + (b[0] - a[0]) * fraction,
                a[1] + (b[1] - a[1]) * fraction,
            ]);
            self.position += self.step;
            self.output_frames += 1;
        }
        self.pending.clear();
        output
    }
}

/// Dynamic loudness normalizer and smooth crossfade processor.
/// Applies target ReplayGain linear scaling, smooth equal-power fade-in (anti-click),
/// and an analog-style soft-knee saturation limiter to prevent digital clipping on peaks.
struct LoudnessProcessor {
    gain_linear: f32,
    fade_in_frames: u64,
    current_frame: u64,
}

impl LoudnessProcessor {
    fn new(gain_db: f32, fade_in_ms: u64) -> Self {
        let clamped_db = gain_db.clamp(-24.0, 12.0);
        let gain_linear = 10.0f32.powf(clamped_db / 20.0);
        let fade_in_frames = (fade_in_ms as f64 * OUTPUT_RATE as f64 / 1000.0).round() as u64;
        Self {
            gain_linear,
            fade_in_frames,
            current_frame: 0,
        }
    }

    #[inline(always)]
    fn soft_limit(x: f32) -> f32 {
        const THRESHOLD: f32 = 0.85;
        const MARGIN: f32 = 1.0 - THRESHOLD;
        if x.abs() <= THRESHOLD {
            x
        } else if x > THRESHOLD {
            THRESHOLD + MARGIN * ((x - THRESHOLD) / MARGIN).tanh()
        } else {
            -THRESHOLD - MARGIN * ((-x - THRESHOLD) / MARGIN).tanh()
        }
    }

    fn process(&mut self, frames: &[[f32; 2]]) -> Vec<[f32; 2]> {
        let mut out = Vec::with_capacity(frames.len());
        for frame in frames {
            let fade = if self.fade_in_frames > 0 && self.current_frame < self.fade_in_frames {
                let t = self.current_frame as f32 / self.fade_in_frames as f32;
                (t * std::f32::consts::FRAC_PI_2).sin()
            } else {
                1.0
            };
            self.current_frame = self.current_frame.saturating_add(1);

            let mult = self.gain_linear * fade;
            let left = Self::soft_limit(frame[0] * mult);
            let right = Self::soft_limit(frame[1] * mult);
            out.push([left, right]);
        }
        out
    }
}

fn write_pcm<W: Write>(writer: &mut W, frames: &[[f32; 2]]) -> io::Result<()> {
    let mut bytes = Vec::with_capacity(frames.len().saturating_mul(4));
    for frame in frames {
        for sample in frame {
            let clipped = sample.clamp(-1.0, 1.0);
            let value = if clipped < 0.0 {
                (clipped * 32768.0).round() as i16
            } else {
                (clipped * 32767.0).round() as i16
            };
            bytes.extend_from_slice(&value.to_le_bytes());
        }
    }
    writer.write_all(&bytes)
}

/// Strip any stacked ID3v2 headers at the beginning of a slice (common in HLS .aac segments).
fn strip_id3v2_tags(mut data: &[u8]) -> &[u8] {
    while data.len() >= 10 && &data[0..3] == b"ID3" {
        let b0 = data[6];
        let b1 = data[7];
        let b2 = data[8];
        let b3 = data[9];
        if (b0 | b1 | b2 | b3) & 0x80 != 0 {
            break;
        }
        let body_len = ((b0 as usize) << 21)
            | ((b1 as usize) << 14)
            | ((b2 as usize) << 7)
            | (b3 as usize);
        let footer = if (data[5] & 0x10) != 0 { 10 } else { 0 };
        let total = 10 + body_len + footer;
        if total > data.len() {
            break;
        }
        data = &data[total..];
    }
    data
}

/// Extract audio elementary stream (AAC ADTS or MP3) from an MPEG-TS segment.
fn demux_mpeg_ts_audio(data: &[u8]) -> Vec<u8> {
    let mut audio_pid: Option<u16> = None;
    let mut pmt_pid: Option<u16> = None;

    // Pass 1: discover PMT PID from PAT (PID 0x0000), then audio PID from PMT.
    let mut i = 0;
    while i + 188 <= data.len() {
        if data[i] != 0x47 {
            i += 1;
            continue;
        }
        let pkt = &data[i..i + 188];
        let pid = (((pkt[1] & 0x1F) as u16) << 8) | (pkt[2] as u16);
        let pusi = (pkt[1] & 0x40) != 0;
        let afc = (pkt[3] >> 4) & 0x03;
        let mut off = match afc {
            1 => 4,
            3 => 5 + (pkt[4] as usize),
            _ => 188,
        };
        if off < 188 && pusi {
            if pid == 0x0000 {
                // PSI pointer_field
                let ptr = pkt[off] as usize;
                off += 1 + ptr;
                // PAT header is 8 bytes starting with table_id 0x00, entries start at +8
                if off + 12 <= 188 && pkt[off] == 0x00 {
                    let sec_len = (((pkt[off + 1] & 0x0F) as usize) << 8) | (pkt[off + 2] as usize);
                    let end = (off + 3 + sec_len).saturating_sub(4).min(188);
                    let mut p = off + 8;
                    while p + 4 <= end {
                        let prog = ((pkt[p] as u16) << 8) | (pkt[p + 1] as u16);
                        let p_pid = (((pkt[p + 2] & 0x1F) as u16) << 8) | (pkt[p + 3] as u16);
                        if prog != 0 {
                            pmt_pid = Some(p_pid);
                            break;
                        }
                        p += 4;
                    }
                }
            } else if Some(pid) == pmt_pid {
                let ptr = pkt[off] as usize;
                off += 1 + ptr;
                if off + 12 <= 188 && pkt[off] == 0x02 {
                    let sec_len = (((pkt[off + 1] & 0x0F) as usize) << 8) | (pkt[off + 2] as usize);
                    let prog_info_len = (((pkt[off + 10] & 0x0F) as usize) << 8) | (pkt[off + 11] as usize);
                    let end = (off + 3 + sec_len).saturating_sub(4).min(188);
                    let mut p = off + 12 + prog_info_len;
                    while p + 5 <= end {
                        let stream_type = pkt[p];
                        let es_pid = (((pkt[p + 1] & 0x1F) as u16) << 8) | (pkt[p + 2] as u16);
                        let es_info_len = (((pkt[p + 3] & 0x0F) as usize) << 8) | (pkt[p + 4] as usize);
                        // 0x0F = ADTS AAC, 0x03/0x04 = MPEG-1/2 Audio (MP3/MP2), 0x11 = LATM AAC
                        if matches!(stream_type, 0x0F | 0x03 | 0x04) {
                            audio_pid = Some(es_pid);
                            break;
                        }
                        p += 5 + es_info_len;
                    }
                    if audio_pid.is_some() {
                        break;
                    }
                }
            }
        }
        i += 188;
    }

    // Pass 2: collect PES payload for the audio PID (or infer PID from PES stream_id 0xC0..=0xDF).
    let mut out = Vec::with_capacity(data.len());
    let mut in_audio_pes = false;
    let mut inferred_pid = audio_pid;
    let mut i = 0;
    while i + 188 <= data.len() {
        if data[i] != 0x47 {
            i += 1;
            continue;
        }
        let pkt = &data[i..i + 188];
        let pid = (((pkt[1] & 0x1F) as u16) << 8) | (pkt[2] as u16);
        let pusi = (pkt[1] & 0x40) != 0;
        let afc = (pkt[3] >> 4) & 0x03;
        let off = match afc {
            1 => 4,
            3 => 5 + (pkt[4] as usize),
            _ => 188,
        };
        if off < 188 && (inferred_pid.is_none() || inferred_pid == Some(pid)) {
            let pl = &pkt[off..188];
            if pusi {
                if pl.len() >= 9
                    && pl[0] == 0x00
                    && pl[1] == 0x00
                    && pl[2] == 0x01
                    && (0xC0..=0xDF).contains(&pl[3])
                {
                    inferred_pid.get_or_insert(pid);
                    in_audio_pes = true;
                    let hdr_len = pl[8] as usize;
                    let start = 9 + hdr_len;
                    if start < pl.len() {
                        out.extend_from_slice(&pl[start..]);
                    }
                } else if inferred_pid == Some(pid) {
                    in_audio_pes = false;
                }
            } else if in_audio_pes && inferred_pid == Some(pid) {
                out.extend_from_slice(pl);
            }
        }
        i += 188;
    }
    strip_id3v2_tags(&out).to_vec()
}

fn decode_hls_segment(seg: &[u8]) -> Vec<u8> {
    if seg.first() == Some(&0x47) && seg.len() >= 188 {
        demux_mpeg_ts_audio(seg)
    } else {
        strip_id3v2_tags(seg).to_vec()
    }
}

fn is_adts_sync(bytes: &[u8]) -> bool {
    bytes.len() >= 2 && bytes[0] == 0xFF && (bytes[1] & 0xF6) == 0xF0
}

fn parse_m3u8_master(base_url: &str, text: &str) -> Vec<String> {
    let base = Url::parse(base_url).ok();
    let mut variants: Vec<(i32, u64, usize, String)> = Vec::new();
    let mut pending_inf: Option<&str> = None;

    for (idx, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(attrs) = line.strip_prefix("#EXT-X-STREAM-INF:") {
            pending_inf = Some(attrs);
            continue;
        }
        if line.starts_with('#') {
            continue;
        }
        if let Some(attrs) = pending_inf.take() {
            let mut bw = 0u64;
            for part in attrs.split(',') {
                if let Some(val) = part.trim().strip_prefix("BANDWIDTH=") {
                    bw = val.trim_matches('"').parse::<u64>().unwrap_or(0);
                }
            }
            let lower_attrs = attrs.to_ascii_lowercase();
            // Symphonia's AAC decoder supports AAC-LC (mp4a.40.2), not SBR/PS (mp4a.40.5 / .29).
            let codec_score = if lower_attrs.contains("mp4a.40.2") && !lower_attrs.contains("mp4a.40.29") {
                200
            } else if lower_attrs.contains("mp4a.40.5") || lower_attrs.contains("mp4a.40.29") {
                -200
            } else {
                0
            };
            let redundant_penalty = if line.contains("redundant=") { -50 } else { 0 };
            let resolved = base
                .as_ref()
                .and_then(|b| b.join(line).ok())
                .map(|u| u.to_string())
                .unwrap_or_else(|| line.to_string());
            variants.push((codec_score + redundant_penalty, bw, idx, resolved));
        }
    }

    variants.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for (_, _, _, u) in variants {
        if seen.insert(u.clone()) {
            out.push(u);
        }
    }
    out
}

fn parse_m3u8_media(base_url: &str, text: &str) -> (u64, bool, Vec<String>) {
    let base = Url::parse(base_url).ok();
    let mut target_secs = 4u64;
    let mut ended = false;
    let mut segments = Vec::new();

    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(val) = line.strip_prefix("#EXT-X-TARGETDURATION:") {
            if let Ok(v) = val.trim().parse::<f64>() {
                target_secs = v.ceil().max(1.0) as u64;
            }
            continue;
        }
        if line.starts_with("#EXT-X-ENDLIST") {
            ended = true;
            continue;
        }
        if line.starts_with('#') {
            continue;
        }
        let resolved = base
            .as_ref()
            .and_then(|b| b.join(line).ok())
            .map(|u| u.to_string())
            .unwrap_or_else(|| line.to_string());
        segments.push(resolved);
    }
    (target_secs, ended, segments)
}

fn fetch_bytes(client: &Client, url: &str) -> Result<(String, Vec<u8>)> {
    let resp = client
        .get(url)
        .send()
        .map_err(|e| anyhow!("HTTP request failed: {}", e.without_url()))?;
    let status = resp.status();
    if !status.is_success() {
        bail!("HTTP {status}");
    }
    let final_url = resp.url().to_string();
    let body = resp
        .bytes()
        .map_err(|e| anyhow!("HTTP read failed: {}", e.without_url()))?;
    Ok((final_url, body.to_vec()))
}

fn start_hls_streamer(playlist_url: String, initial_final_url: String, initial_body: Vec<u8>) -> Result<(ChannelMediaSource, &'static str)> {
    let client = Client::builder()
        .user_agent(USER_AGENT)
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(15))
        .redirect(reqwest::redirect::Policy::limited(8))
        .build()
        .context("failed to create HLS HTTP client")?;

    let initial_text = String::from_utf8_lossy(&initial_body).into_owned();
    let variant_urls = if initial_text.contains("#EXT-X-STREAM-INF:") {
        let variants = parse_m3u8_master(&initial_final_url, &initial_text);
        if variants.is_empty() {
            bail!("HLS master playlist contains no playable variants");
        }
        variants
    } else {
        vec![initial_final_url]
    };

    let (tx, rx) = mpsc::sync_channel::<Vec<u8>>(12);
    let (init_tx, init_rx) = mpsc::sync_channel::<Result<&'static str>>(1);

    std::thread::spawn(move || {
        let mut active_variant = variant_urls[0].clone();
        let mut variant_idx = 0usize;
        let mut seen_order: VecDeque<String> = VecDeque::with_capacity(128);
        let mut seen_set: HashSet<String> = HashSet::new();
        let mut initialized = false;
        let mut init_tx_opt = Some(init_tx);
        let mut playlist_errs = 0usize;

        // Reuse the media playlist bytes if the initial URL wasn't a master playlist.
        let mut prefetched = if !initial_text.contains("#EXT-X-STREAM-INF:") {
            Some((active_variant.clone(), initial_text))
        } else {
            None
        };

        loop {
            let fetched = if let Some(pair) = prefetched.take() {
                Ok(pair)
            } else {
                fetch_bytes(&client, &active_variant).map(|(u, b)| (u, String::from_utf8_lossy(&b).into_owned()))
            };

            let (media_base, media_text) = match fetched {
                Ok(v) => {
                    playlist_errs = 0;
                    v
                }
                Err(e) => {
                    playlist_errs += 1;
                    // Try backup variant or re-fetch root master playlist if signed URL expired.
                    if variant_idx + 1 < variant_urls.len() {
                        variant_idx += 1;
                        active_variant = variant_urls[variant_idx].clone();
                    } else if playlist_errs >= 3 {
                        if let Ok((root_u, root_b)) = fetch_bytes(&client, &playlist_url) {
                            let root_txt = String::from_utf8_lossy(&root_b).into_owned();
                            if root_txt.contains("#EXT-X-STREAM-INF:") {
                                let new_vars = parse_m3u8_master(&root_u, &root_txt);
                                if let Some(first) = new_vars.into_iter().next() {
                                    active_variant = first;
                                }
                            } else {
                                active_variant = root_u;
                            }
                        }
                    }
                    if playlist_errs >= 8 {
                        if let Some(itx) = init_tx_opt.take() {
                            let _ = itx.send(Err(e));
                        }
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(600));
                    continue;
                }
            };

            if media_text.contains("#EXT-X-STREAM-INF:") {
                let nested = parse_m3u8_master(&media_base, &media_text);
                if let Some(first) = nested.into_iter().next() {
                    active_variant = first;
                    continue;
                }
            }

            let (target_secs, ended, segments) = parse_m3u8_media(&media_base, &media_text);
            let start_pos = if !initialized && !ended && segments.len() > 2 {
                // Jump close to live edge (~10s buffer) instead of replaying a 5-min DVR backlog.
                segments.len() - 2
            } else {
                0
            };

            let mut pushed_any = false;
            let poll_start = Instant::now();
            for (idx, seg_url) in segments.into_iter().enumerate() {
                if !initialized && idx < start_pos {
                    continue;
                }
                if seen_set.contains(&seg_url) {
                    continue;
                }
                match fetch_bytes(&client, &seg_url) {
                    Ok((_, raw_seg)) => {
                        let es = decode_hls_segment(&raw_seg);
                        seen_set.insert(seg_url.clone());
                        seen_order.push_back(seg_url);
                        if seen_order.len() > 128 {
                            if let Some(old) = seen_order.pop_front() {
                                seen_set.remove(&old);
                            }
                        }
                        if es.is_empty() {
                            continue;
                        }
                        if !initialized {
                            let hint = if is_adts_sync(&es) { "aac" } else { "mp3" };
                            if let Some(itx) = init_tx_opt.take() {
                                let _ = itx.send(Ok(hint));
                            }
                            initialized = true;
                        }
                        if tx.send(es).is_err() {
                            return;
                        }
                        pushed_any = true;
                    }
                    Err(e) => {
                        if !initialized {
                            playlist_errs += 1;
                            if playlist_errs >= 4 {
                                if let Some(itx) = init_tx_opt.take() {
                                    let _ = itx.send(Err(e));
                                }
                                return;
                            }
                        }
                    }
                }
            }

            if ended {
                break;
            }
            let wait_ms = if pushed_any {
                (target_secs * 500).clamp(1000, 3000).saturating_sub(poll_start.elapsed().as_millis() as u64)
            } else {
                1000
            };
            if wait_ms > 0 {
                std::thread::sleep(Duration::from_millis(wait_ms));
            }
        }
        if let Some(itx) = init_tx_opt.take() {
            let _ = itx.send(Err(anyhow!("HLS stream ended with no audio")));
        }
    });

    let hint = init_rx
        .recv()
        .map_err(|_| anyhow!("HLS streamer exited unexpectedly"))??;
    Ok((ChannelMediaSource::new(rx, Vec::new()), hint))
}

fn open_stream(url: &str, track: bool) -> Result<(Box<dyn MediaSource>, &'static str)> {
    if !(url.starts_with("https://") || url.starts_with("http://")) {
        bail!("audio URL must use HTTP or HTTPS");
    }

    let client = Client::builder()
        .user_agent(USER_AGENT)
        .connect_timeout(Duration::from_secs(12))
        // The blocking client applies this to each read, including the response headers.
        // Keep the existing unbounded behavior for radio and HLS callers.
        .timeout(track.then_some(Duration::from_secs(20)))
        .redirect(reqwest::redirect::Policy::limited(8))
        .build()
        .context("failed to create HTTP client")?;

    let mut response = client
        .get(url)
        .send()
        .map_err(|error| anyhow!("failed to request audio stream: {}", error.without_url()))?;
    let status = response.status();
    if !status.is_success() {
        bail!("audio server returned HTTP {status}");
    }
    let final_url = response.url().to_string();
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();

    let url_path = final_url.split('?').next().unwrap_or(&final_url).to_ascii_lowercase();
    let looks_hls_header = content_type.contains("mpegurl") || url_path.ends_with(".m3u8");

    if looks_hls_header {
        let body = response
            .bytes()
            .map_err(|e| anyhow!("failed to read HLS playlist: {}", e.without_url()))?;
        let (src, hint) = start_hls_streamer(url.to_string(), final_url, body.to_vec())?;
        return Ok((Box::new(src), hint));
    }

    // Peek up to 4 KiB to detect #EXTM3U (if Content-Type was omitted) or ADTS/ID3 vs MP3.
    let mut peek = vec![0u8; 4096];
    let mut filled = 0usize;
    while filled < peek.len() {
        match response.read(&mut peek[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(anyhow!("failed to read audio header: {e}")),
        }
    }
    peek.truncate(filled);

    let trimmed = std::str::from_utf8(&peek).unwrap_or("").trim_start();
    if trimmed.starts_with("#EXTM3U") {
        let mut rest = Vec::new();
        let _ = response.read_to_end(&mut rest);
        let mut full = peek;
        full.extend_from_slice(&rest);
        let (src, hint) = start_hls_streamer(url.to_string(), final_url, full)?;
        return Ok((Box::new(src), hint));
    }

    let stripped = strip_id3v2_tags(&peek);
    let is_aac = content_type.contains("aac")
        || url_path.ends_with(".aac")
        || is_adts_sync(stripped);

    let (prefix, hint) = if is_aac {
        (stripped.to_vec(), "aac")
    } else if content_type.contains("ogg") || url_path.ends_with(".ogg") {
        (peek, "ogg")
    } else if content_type.contains("flac") || url_path.ends_with(".flac") {
        (peek, "flac")
    } else if content_type.contains("wav") || url_path.ends_with(".wav") {
        (peek, "wav")
    } else {
        (peek, "mp3")
    };

    Ok((Box::new(HttpMediaSource::new(prefix, response)), hint))
}

fn write_track_pcm(
    writer: &mut impl Write,
    frames: &[[f32; 2]],
    skip_frames: &mut u64,
) -> io::Result<u64> {
    let skipped = (*skip_frames).min(frames.len() as u64);
    *skip_frames -= skipped;
    let remaining = &frames[skipped as usize..];
    write_pcm(writer, remaining)?;
    Ok(remaining.len() as u64)
}

fn decode_url(url: &str, gain_db: f32, fade_in_ms: u64, track: bool, mut skip_frames: u64) -> Result<u64> {
    let (source, ext_hint) = open_stream(url, track)?;
    let media_stream = MediaSourceStream::new(source, Default::default());

    let mut hint = Hint::new();
    hint.with_extension(ext_hint);

    let probed = get_probe()
        .probe(
            &hint,
            media_stream,
            FormatOptions::default(),
            MetadataOptions::default(),
        )
        .with_context(|| format!("stream is not a supported {ext_hint} audio stream"))?;
    let mut format = probed;

    let track = format
        .default_track(TrackType::Audio)
        .ok_or_else(|| anyhow!("stream does not contain an audio track"))?;
    let track_id = track.id;
    let audio_params = track
        .codec_params
        .as_ref()
        .ok_or_else(|| anyhow!("audio codec parameters are missing"))?
        .audio()
        .ok_or_else(|| anyhow!("stream does not have audio codec parameters"))?;

    let mut decoder = get_codecs()
        .make_audio_decoder(audio_params, &AudioDecoderOptions::default())
        .with_context(|| format!("Symphonia could not create the {ext_hint} decoder"))?;

    let mut stdout = io::BufWriter::with_capacity(8 * 1024, io::stdout().lock());
    let mut resampler: Option<StereoResampler> = None;
    let mut processor = LoudnessProcessor::new(gain_db, fade_in_ms);
    let mut decoded_frames = 0_u64;
    let mut consecutive_decode_errors = 0_usize;
    let mut logged_input_format = false;

    loop {
        let packet = match format.next_packet() {
            Ok(Some(packet)) => packet,
            Ok(None) => break,
            Err(SymphoniaError::ResetRequired) => {
                bail!("MP3 stream changed format while playing; refusing unsafe decoder reset")
            }
            Err(SymphoniaError::IoError(error))
                if error.kind() == io::ErrorKind::UnexpectedEof =>
            {
                break
            }
            Err(error) => return Err(anyhow!("failed to read MP3 stream: {error}")),
        };

        if packet.track_id != track_id {
            continue;
        }

        let decoded = match decoder.decode(&packet) {
            Ok(decoded) => {
                consecutive_decode_errors = 0;
                decoded
            }
            Err(SymphoniaError::DecodeError(_)) => {
                consecutive_decode_errors += 1;
                if consecutive_decode_errors > MAX_CONSECUTIVE_DECODE_ERRORS {
                    bail!("too many consecutive MP3 frame decode errors");
                }
                continue;
            }
            Err(SymphoniaError::IoError(error))
                if error.kind() == io::ErrorKind::UnexpectedEof =>
            {
                break
            }
            Err(error) => return Err(anyhow!("MP3 decoder failed: {error}")),
        };

        let spec = decoded.spec();
        let sample_rate = spec.rate();
        let channel_count = spec.channels().count();
        if channel_count == 0 {
            bail!("MP3 decoder returned an audio buffer without channels");
        }
        if !logged_input_format {
            eprintln!(
                "[capsula-audio] input={sample_rate}Hz/{channel_count}ch; output={OUTPUT_RATE}Hz/2ch/s16le; gain={gain_db:+.2}dB; fade_in={fade_in_ms}ms"
            );
            logged_input_format = true;
        }

        let active_resampler = match resampler.as_mut() {
            Some(existing) if existing.input_rate == sample_rate => existing,
            Some(existing) => {
                *existing = StereoResampler::new(sample_rate)?;
                existing
            }
            None => {
                resampler = Some(StereoResampler::new(sample_rate)?);
                resampler.as_mut().expect("resampler was just initialized")
            }
        };

        let mut interleaved = vec![0.0_f32; decoded.samples_interleaved()];
        decoded.copy_to_slice_interleaved(&mut interleaved);
        if interleaved.len() % channel_count != 0 {
            bail!("MP3 decoder returned an incomplete audio frame");
        }

        let mut stereo = Vec::with_capacity(interleaved.len() / channel_count);
        for frame in interleaved.chunks_exact(channel_count) {
            let left = frame[0];
            let right = if channel_count > 1 { frame[1] } else { left };
            stereo.push([left, right]);
        }

        let output = active_resampler.push(&stereo);
        if !output.is_empty() {
            let processed = processor.process(&output);
            decoded_frames += write_track_pcm(&mut stdout, &processed, &mut skip_frames)
                .context("failed to write PCM to paplay")?;
        }
    }

    if let Some(resampler) = resampler.as_mut() {
        let tail = resampler.finish();
        if !tail.is_empty() {
            let processed_tail = processor.process(&tail);
            decoded_frames += write_track_pcm(&mut stdout, &processed_tail, &mut skip_frames)
                .context("failed to flush final PCM frames")?;
        }
    }
    stdout.flush().context("failed to flush PCM output")?;

    if decoded_frames == 0 {
        bail!("audio stream ended without delivering PCM at the requested position");
    }
    Ok(decoded_frames)
}

fn run() -> Result<()> {
    let mut gain_db: f32 = 0.0;
    let mut fade_in_ms: u64 = 800;
    let mut track = false;
    let mut skip_frames: u64 = 0;
    let mut target_url: Option<String> = None;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--version" || arg == "-V" {
            println!("capsula-audio {} (Symphonia MP3 -> PCM)", env!("CARGO_PKG_VERSION"));
            return Ok(());
        } else if arg == "--help" || arg == "-h" {
            eprintln!("Usage: capsula-audio [--track] [--gain <dB>] [--fade-in <ms>] [--skip-frames <frames>] <audio-url>\nWrites 44100 Hz stereo s16le PCM to stdout.");
            return Ok(());
        } else if arg == "--gain" {
            let val = args.next().ok_or_else(|| anyhow!("missing value for --gain"))?;
            gain_db = val.parse::<f32>().context("invalid float for --gain")?;
        } else if arg == "--fade-in" {
            let val = args.next().ok_or_else(|| anyhow!("missing value for --fade-in"))?;
            fade_in_ms = val.parse::<u64>().context("invalid integer for --fade-in")?;
        } else if arg == "--track" {
            track = true;
        } else if arg == "--skip-frames" {
            let val = args.next().ok_or_else(|| anyhow!("missing value for --skip-frames"))?;
            skip_frames = val.parse::<u64>().context("invalid integer for --skip-frames")?;
        } else if arg.starts_with("--") {
            bail!("unknown option: {arg}");
        } else if target_url.is_none() {
            target_url = Some(arg);
        } else {
            bail!("unexpected extra argument: {arg}");
        }
    }

    let url = target_url.ok_or_else(|| anyhow!("missing audio URL"))?;
    eprintln!("[capsula-audio] Rust MP3 decoder started; PCM=44100Hz/stereo/s16le gain={gain_db:+.2}dB fade_in={fade_in_ms}ms");
    let frames = decode_url(&url, gain_db, fade_in_ms, track, skip_frames)?;
    eprintln!("[capsula-audio] stream completed; decoded_frames={frames}");
    Ok(())
}

fn main() {
    if let Err(error) = run() {
        // Never print the supplied URL: Yandex stream links can contain tokens.
        eprintln!("[capsula-audio] ERROR: {error:#}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::{write_pcm, StereoResampler, OUTPUT_RATE};

    #[test]
    fn same_rate_preserves_frame_count_and_order() {
        let input = vec![[0.25_f32, -0.25_f32]; 2048];
        let mut resampler = StereoResampler::new(OUTPUT_RATE).unwrap();
        let mut output = resampler.push(&input);
        output.extend(resampler.finish());
        assert_eq!(output.len(), input.len());
        assert!((output[0][0] - 0.25).abs() < 0.0001);
        assert!((output[0][1] + 0.25).abs() < 0.0001);
    }

    #[test]
    fn resamples_48khz_to_44100_without_packet_boundary_loss() {
        let input: Vec<[f32; 2]> = (0..48_000)
            .map(|index| {
                let sample = (index as f32 / 48_000.0 * std::f32::consts::TAU * 440.0).sin();
                [sample, -sample]
            })
            .collect();

        let mut single_packet = StereoResampler::new(48_000).unwrap();
        let mut expected = single_packet.push(&input);
        expected.extend(single_packet.finish());

        let mut chunked = StereoResampler::new(48_000).unwrap();
        let mut actual = Vec::new();
        for packet in input.chunks(1152) {
            actual.extend(chunked.push(packet));
        }
        actual.extend(chunked.finish());

        assert_eq!(actual.len(), OUTPUT_RATE as usize);
        assert_eq!(actual.len(), expected.len());
        for (actual_frame, expected_frame) in actual.iter().zip(expected.iter()) {
            assert!((actual_frame[0] - expected_frame[0]).abs() < 0.00001);
            assert!((actual_frame[1] - expected_frame[1]).abs() < 0.00001);
        }
    }

    #[test]
    fn pcm_is_signed_16_bit_little_endian_stereo() {
        let mut bytes = Vec::new();
        write_pcm(&mut bytes, &[[1.0, -1.0]]).unwrap();
        assert_eq!(bytes, vec![0xff, 0x7f, 0x00, 0x80]);
    }

    #[test]
    fn resume_skips_the_exact_number_of_output_frames_across_buffers() {
        let mut bytes = Vec::new();
        let mut skip = 3;
        assert_eq!(super::write_track_pcm(&mut bytes, &[[0.0, 0.0]; 2], &mut skip).unwrap(), 0);
        assert_eq!(skip, 1);
        assert_eq!(super::write_track_pcm(&mut bytes, &[[0.0, 0.0], [1.0, -1.0]], &mut skip).unwrap(), 1);
        assert_eq!(bytes, vec![0xff, 0x7f, 0x00, 0x80]);
    }

    #[test]
    fn loudness_processor_gain_and_soft_limiting() {
        use super::LoudnessProcessor;
        let mut proc = LoudnessProcessor::new(6.0, 0); // +6dB is ~2.0x linear
        let frames = vec![[0.1, -0.1], [0.8, -0.8]];
        let processed = proc.process(&frames);
        // 0.1 * 2.0 = ~0.2 (under threshold 0.85, linear)
        assert!((processed[0][0] - 0.2).abs() < 0.01);
        assert!((processed[0][1] + 0.2).abs() < 0.01);
        // 0.8 * 2.0 = 1.6 (exceeds threshold, compressed below 1.0 by soft limiter)
        assert!(processed[1][0] < 1.0);
        assert!(processed[1][0] > 0.85);
        assert!(processed[1][1] > -1.0);
        assert!(processed[1][1] < -0.85);
    }

    #[test]
    fn strips_stacked_id3v2_tags() {
        use super::strip_id3v2_tags;
        let mut data = Vec::new();
        // First ID3v2 tag with 4-byte body
        data.extend_from_slice(b"ID3\x04\x00\x00\x00\x00\x00\x04abcd");
        // Second ID3v2 tag with 2-byte body
        data.extend_from_slice(b"ID3\x04\x00\x00\x00\x00\x00\x02xy");
        // ADTS frame sync
        data.extend_from_slice(&[0xFF, 0xF1, 0x50, 0x80]);
        assert_eq!(strip_id3v2_tags(&data), &[0xFF, 0xF1, 0x50, 0x80]);
    }

    #[test]
    fn demuxes_mpeg_ts_pes_audio_payload() {
        use super::demux_mpeg_ts_audio;
        // Construct PAT (PID 0), PMT (PID 0x1000, audio PID 0x0100 stream_type 0x0F), and audio PES packet.
        let mut pat = [0xFFu8; 188];
        pat[0] = 0x47; pat[1] = 0x40; pat[2] = 0x00; pat[3] = 0x10;
        pat[4] = 0x00; // pointer
        pat[5] = 0x00; // PAT table_id
        pat[6] = 0xB0; pat[7] = 13;
        pat[13] = 0x00; pat[14] = 0x01; // program 1
        pat[15] = 0xF0; pat[16] = 0x00; // PMT PID 0x1000

        let mut pmt = [0xFFu8; 188];
        pmt[0] = 0x47; pmt[1] = 0x50; pmt[2] = 0x00; pmt[3] = 0x10;
        pmt[4] = 0x00; // pointer
        pmt[5] = 0x02; // PMT table_id
        pmt[6] = 0xB0; pmt[7] = 18;
        pmt[15] = 0xF0; pmt[16] = 0x00; // program_info_length = 0
        pmt[17] = 0x0F; // ADTS AAC
        pmt[18] = 0xE1; pmt[19] = 0x00; // PID 0x0100
        pmt[20] = 0xF0; pmt[21] = 0x00;

        let mut pes = [0u8; 188];
        pes[0] = 0x47; pes[1] = 0x41; pes[2] = 0x00; pes[3] = 0x10;
        // PES header: 00 00 01 C0 + len(2) + flags(2) + hdr_len(1=0)
        pes[4..13].copy_from_slice(&[0x00, 0x00, 0x01, 0xC0, 0x00, 0x10, 0x80, 0x00, 0x00]);
        pes[13..17].copy_from_slice(&[0xFF, 0xF1, 0x4C, 0x80]);

        let mut ts = Vec::new();
        ts.extend_from_slice(&pat);
        ts.extend_from_slice(&pmt);
        ts.extend_from_slice(&pes);

        let extracted = demux_mpeg_ts_audio(&ts);
        assert_eq!(&extracted[..4], &[0xFF, 0xF1, 0x4C, 0x80]);
    }

    #[test]
    fn selects_aac_lc_variant_over_sbr_in_m3u8() {
        use super::parse_m3u8_master;
        let m3u = "#EXTM3U\n\
#EXT-X-STREAM-INF:BANDWIDTH=68400,CODECS=\"mp4a.40.5\"\n\
64/playlist.m3u8\n\
#EXT-X-STREAM-INF:BANDWIDTH=116400,CODECS=\"mp4a.40.2\"\n\
112/playlist.m3u8?x=1\n";
        let list = parse_m3u8_master("https://example.com/bfm/playlist.m3u8", m3u);
        assert_eq!(list[0], "https://example.com/bfm/112/playlist.m3u8?x=1");
    }

    #[test]
    fn loudness_processor_fade_in() {
        use super::LoudnessProcessor;
        let mut proc = LoudnessProcessor::new(0.0, 100); // 100ms fade-in
        let input = vec![[1.0, 1.0]; 4410]; // 100ms at 44.1kHz = 4410 frames
        let processed = proc.process(&input);
        // First frame should be practically zero
        assert!(processed[0][0] < 0.001);
        // Last frame should be near 1.0 (soft limited to ~0.95)
        assert!(processed[4409][0] > 0.90);
    }
}
