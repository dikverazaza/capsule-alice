use std::{
    path::Path,
    process::{Command, Stdio},
    sync::atomic::{AtomicU32, Ordering},
    time::{Duration, Instant},
};

use crate::config::find_pulse_socket;
use crate::hardware::display::{show_volume_overlay, CURRENT_VOLUME};
use crate::hardware::ring::set_ring;
use crate::state::{
    now_ms, spawn_reaped, ALICE_BUSY, LAST_MUSIC_START_MS, LAST_RING_IS_MUSIC, MIC_MUTED,
    MUSIC_PLAYING, RADIO_ACTIVE,
};

#[cfg_attr(not(feature = "base"), allow(dead_code))]
pub(crate) fn volume_to_base_db(vol: u32) -> Option<f32> {
    let v = vol.min(100);
    if v == 0 {
        None
    } else if v <= 10 {
        // 1%..10% -> -38.0..-27.0 dB
        Some(-39.22 + (v as f32) * 1.222)
    } else {
        // 10%..100% -> -27.0..0.0 dB (uniform 3.0 dB per 10% step post-LADSPA)
        Some(-27.0 + ((v as f32 - 10.0) / 90.0) * 27.0)
    }
}

#[cfg_attr(not(feature = "base"), allow(dead_code))]
pub(crate) fn volume_to_base_pa_raw(vol: u32) -> u32 {
    match volume_to_base_db(vol) {
        Some(db) => (65536.0f32 * 10.0f32.powf(db / 60.0)).round().clamp(1.0, 65536.0) as u32,
        None => 0,
    }
}

#[cfg_attr(not(feature = "base"), allow(dead_code))]
pub(crate) fn base_db_to_volume(db: f32) -> u32 {
    if db <= -55.0 {
        0
    } else if db <= -27.0 {
        (((db + 39.22) / 1.222).round() as i32).clamp(1, 10) as u32
    } else {
        ((10.0 + ((db + 27.0) / 27.0) * 90.0).round() as i32).clamp(10, 100) as u32
    }
}

pub(crate) fn read_pulse_master_volume() -> Option<u32> {
    let sock = find_pulse_socket();
    let mut cmd = Command::new("pactl");
    if let Some(ref s) = sock {
        cmd.env("PULSE_SERVER", format!("unix:{s}"));
    }
    #[cfg(feature = "base")]
    let sink_name = "alsa_playback";
    #[cfg(not(feature = "base"))]
    let sink_name = "master";

    let out = cmd.args(["get-sink-volume", sink_name]).output().ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    #[cfg(feature = "base")]
    {
        // Parse dB first (e.g. "-26.70 dB") so perceptual base curve maps back 1:1.
        let tokens: Vec<&str> = text.split_whitespace().collect();
        for w in tokens.windows(2) {
            if w[1].starts_with("dB") {
                if let Ok(db) = w[0].parse::<f32>() {
                    return Some(base_db_to_volume(db));
                }
            }
        }
    }
    for tok in text.split_whitespace() {
        if let Some(num) = tok.strip_suffix('%') {
            if let Ok(v) = num.parse::<u32>() {
                return Some(v.min(100));
            }
        }
    }
    None
}

pub(crate) fn apply_volume(vol: u32) {
    let sock = find_pulse_socket();
    #[cfg(feature = "base")]
    {
        // Base Capsule routes master -> awsm_sink (LADSPA compressor) -> alsa_playback.
        // Keep master at 100% so LADSPA never squashes 80/90/100%, and set alsa_playback using
        // absolute raw pa_volume_t (never pass "-dB" to pactl, which treats "-" as relative!).
        let pa_raw = volume_to_base_pa_raw(vol);
        let prefix = sock
            .as_ref()
            .map(|s| format!("PULSE_SERVER=unix:{s} "))
            .unwrap_or_default();
        let script = format!(
            "{prefix}pactl set-sink-volume master 65536 2>/dev/null; {prefix}pactl set-sink-volume alsa_playback {pa_raw} 2>/dev/null"
        );
        let mut cmd = Command::new("sh");
        cmd.args(["-c", &script]);
        spawn_reaped(&mut cmd);
        return;
    }
    #[cfg(not(feature = "base"))]
    {
        let mut cmd = Command::new("pactl");
        if let Some(ref s) = sock {
            cmd.env("PULSE_SERVER", format!("unix:{s}"));
        }
        cmd.args(["set-sink-volume", "master", &format!("{vol}%")]);
        spawn_reaped(&mut cmd);
    }
    // Do not unmute here. A muted capsule must stay silent at night.
}

pub(crate) fn set_ring_volume(vol: u32) {
    set_ring(&format!("volume {vol}"));
}

pub(crate) fn set_volume_level(vol: u32) {
    let clamped = vol.min(100);
    CURRENT_VOLUME.store(clamped, Ordering::SeqCst);
    apply_volume(clamped);
    show_volume_overlay(clamped);
    set_ring_volume(clamped);
}


pub(crate) fn find_music_sink_input_ids(sock: &str) -> Option<Vec<u32>> {
    // Only music streams: Yandex player and paplay used by radio/TTS.
    // pacat (Alice speech) must stay at full volume.
    let out = Command::new("pactl")
        .arg(format!("--server=unix:{sock}"))
        .args(["list", "sink-inputs"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let mut ids = Vec::new();
    let mut current_id: Option<u32> = None;
    let mut matched = false;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("Sink Input #") {
            if matched {
                if let Some(id) = current_id {
                    ids.push(id);
                }
            }
            current_id = rest.trim().parse::<u32>().ok();
            matched = false;
        } else if line.contains("application.name = \"yandex-player\"")
            || line.contains("application.name = \"capsula-radio\"")
            || line.contains("application.name = \"paplay\"")
            || line.contains("module-loopback.c")
            || line.contains("bluez_source.")
        {
            matched = true;
        }
    }
    if matched {
        if let Some(id) = current_id {
            ids.push(id);
        }
    }
    Some(ids)
}

pub(crate) fn apply_music_sink_input_volumes(sock: &str, ids: &[u32], volume: u32) {
    let vol_str = volume.to_string();
    let server_arg = format!("--server=unix:{sock}");
    for &id in ids {
        let _ = Command::new("pactl")
            .args([&server_arg, "set-sink-input-volume", &id.to_string(), &vol_str])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

// Music stream volume is applied by one background thread without unnecessary
// shell forks when idle, while also tracking whether music actually plays.
pub(crate) static MUSIC_STREAM_VOLUME: AtomicU32 = AtomicU32::new(65536);
pub(crate) const MUSIC_VOLUME_NORMAL: u32 = 65536; // 100% (0 dB)
pub(crate) const MUSIC_VOLUME_LISTEN: u32 = 14000; // ~21% (~-40 dB в кубической шкале PulseAudio) — сильно приглушает свою музыку на время команды
pub(crate) const MUSIC_PLAYING_FLAG: &str = "/tmp/alice_music_playing";

pub(crate) fn spawn_music_volume_applier() {
    std::thread::spawn(|| {
        let mut last_applied_vol = MUSIC_VOLUME_NORMAL;
        let mut last_ids: Vec<u32> = Vec::new();
        let mut last_poll = Instant::now() - Duration::from_secs(10);
        let mut last_ring_refresh = Instant::now();
        let mut missing_streak: u32 = 0;
        let mut last_flag_playing: Option<bool> = None;

        loop {
            std::thread::sleep(Duration::from_millis(150));
            let volume = MUSIC_STREAM_VOLUME.load(Ordering::SeqCst);
            let playing = MUSIC_PLAYING.load(Ordering::SeqCst);
            let any_media = playing || RADIO_ACTIVE.load(Ordering::SeqCst);
            if last_flag_playing != Some(any_media) {
                last_flag_playing = Some(any_media);
                if any_media {
                    let _ = std::fs::write(MUSIC_PLAYING_FLAG, "1\n");
                } else {
                    let _ = std::fs::remove_file(MUSIC_PLAYING_FLAG);
                }
            }
            let vol_changed = volume != last_applied_vol;

            if !playing && !vol_changed {
                missing_streak = 0;
                last_ids.clear();
                continue;
            }
            if playing && !vol_changed && last_poll.elapsed() < Duration::from_millis(1800) {
                continue;
            }
            last_poll = Instant::now();

            let Some(sock) = find_pulse_socket() else {
                continue;
            };
            let Some(ids) = find_music_sink_input_ids(&sock) else {
                continue;
            };

            if ids.is_empty() {
                last_ids.clear();
                if playing {
                    let started_ms = LAST_MUSIC_START_MS.load(Ordering::Relaxed);
                    if now_ms().saturating_sub(started_ms) > 8000 {
                        missing_streak += 1;
                        if missing_streak >= 3 {
                            MUSIC_PLAYING.store(false, Ordering::SeqCst);
                            MUSIC_STREAM_VOLUME.store(MUSIC_VOLUME_NORMAL, Ordering::SeqCst);
                            last_applied_vol = MUSIC_VOLUME_NORMAL;
                            missing_streak = 0;
                            if !ALICE_BUSY.load(Ordering::SeqCst)
                                && !MIC_MUTED.load(Ordering::SeqCst)
                                && LAST_RING_IS_MUSIC.load(Ordering::Relaxed)
                            {
                                set_ring("off");
                            }
                            println!("[Music Monitor] Активный музыкальный поток не найден — сброс состояния музыки.");
                        }
                    }
                } else {
                    last_applied_vol = volume;
                }
            } else {
                missing_streak = 0;
                if vol_changed || ids != last_ids {
                    apply_music_sink_input_volumes(&sock, &ids, volume);
                    last_applied_vol = volume;
                    last_ids = ids;
                }
                if playing
                    && !ALICE_BUSY.load(Ordering::SeqCst)
                    && !MIC_MUTED.load(Ordering::SeqCst)
                    && LAST_RING_IS_MUSIC.load(Ordering::Relaxed)
                    && last_ring_refresh.elapsed() >= Duration::from_secs(90)
                {
                    set_ring("music");
                    last_ring_refresh = Instant::now();
                }
            }
        }
    });
}

pub(crate) fn duck_music() {
    // При активном захвате команды мягко приглушаем музыку, не заглушая в ноль.
    MUSIC_STREAM_VOLUME.store(MUSIC_VOLUME_LISTEN, Ordering::SeqCst);
}

pub(crate) fn unduck_music() {
    // Restore full stream volume after command/speech.
    MUSIC_STREAM_VOLUME.store(MUSIC_VOLUME_NORMAL, Ordering::SeqCst);
}

