use serde_json::{json, Value};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::Path,
    sync::atomic::Ordering,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use crate::config::FIFO_MUSIC_CONTROL;
use crate::hardware::display::CURRENT_VOLUME;
use crate::media::radio::stop_radio;
use crate::state::{
    mark_music_started, spawn_reaped, LAST_FM_ID, MUSIC_PLAYING, RADIO_ACTIVE, RADIO_INFO,
};

pub(crate) fn start_yandex_music(cmd_str: &str) {
    stop_radio();
    mark_music_started();
    send_music_cmd(cmd_str);
}


// ---------------------------------------------------------------------------
// 5. Music Manager (capsula-yandex FIFO bridge)
// ---------------------------------------------------------------------------
pub(crate) fn send_music_cmd(cmd: &str) {
    if let Ok(mut f) = OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(FIFO_MUSIC_CONTROL)
    {
        let _ = writeln!(f, "{}", cmd);
    }
}

/// Pause Yandex music without touching its audio processes. Killing them first
/// made `pause` fail, and the player treated that as an error and skipped to
/// the next track. Voice "стоп" must pause, not skip.
pub(crate) fn pause_music() {
    MUSIC_PLAYING.store(false, Ordering::SeqCst);
    send_music_cmd("pause");
}

/// Stop internet radio pipeline cleanly by killing ONLY the tracked radio PIDs.

pub(crate) enum CurrentMediaInfo {
    Radio { radio_id: String, title: String },
    Track { title: String, artist: String, track_id: String, paused: bool },
}

pub(crate) fn read_current_media() -> Option<CurrentMediaInfo> {
    if RADIO_ACTIVE.load(Ordering::SeqCst) {
        if let Ok(g) = RADIO_INFO.lock() {
            if let Some(ref info) = *g {
                return Some(CurrentMediaInfo::Radio {
                    radio_id: info.radio_id.clone(),
                    title: info.title.clone(),
                });
            }
        }
    }
    let raw = std::fs::read_to_string("/tmp/capsula-yandex-player-state.json").ok()?;
    let json: Value = serde_json::from_str(&raw).ok()?;
    let status = json.get("status").or_else(|| json.get("state")).and_then(Value::as_str).unwrap_or("");
    if !matches!(status, "playing" | "paused") {
        return None;
    }
    let title = json.get("title").and_then(Value::as_str).unwrap_or("").trim();
    if title.is_empty() {
        return None;
    }
    let updated_at = json.get("updated_at").and_then(Value::as_u64).unwrap_or(0);
    let now_secs = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
    if updated_at > 0 && now_secs.saturating_sub(updated_at) > 600 {
        return None;
    }
    let artist = json.get("artist").and_then(Value::as_str).unwrap_or("").trim().to_string();
    let track_id = json.get("track_id").and_then(Value::as_str).unwrap_or("").trim().to_string();
    Some(CurrentMediaInfo::Track {
        title: title.to_string(),
        artist,
        track_id,
        paused: status == "paused",
    })
}

pub(crate) fn build_device_state() -> Value {
    let sound_level = ((CURRENT_VOLUME.load(Ordering::Relaxed) + 5) / 10).min(10);
    match read_current_media() {
        Some(CurrentMediaInfo::Radio { radio_id, title }) => json!({
            "sound_level": sound_level,
            "sound_max_level": 10,
            "is_muted": false,
            "music": { "player_state": "Stopped" },
            "radio": {
                "player_state": "Playing",
                "currently_playing": {
                    "radioId": radio_id,
                    "radioTitle": title
                }
            }
        }),
        Some(CurrentMediaInfo::Track { title, artist, track_id, paused }) => {
            let artists = if artist.is_empty() {
                json!([])
            } else {
                json!([{ "name": artist }])
            };
            json!({
                "sound_level": sound_level,
                "sound_max_level": 10,
                "is_muted": false,
                "music": {
                    "player_state": if paused { "Paused" } else { "Playing" },
                    "currently_playing": {
                        "track_id": track_id,
                        "track_info": {
                            "id": track_id,
                            "title": title,
                            "artists": artists
                        }
                    }
                }
            })
        }
        None => json!({
            "sound_level": sound_level,
            "sound_max_level": 10,
            "is_muted": false,
            "music": { "player_state": "Stopped" }
        }),
    }
}

