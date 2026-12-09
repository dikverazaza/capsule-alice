use serde_json::Value;
use std::{
    fs::{self, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::Path,
    sync::{
        atomic::Ordering,
        mpsc::{sync_channel, SyncSender},
        OnceLock,
    },
    time::Duration,
};

use crate::config::{FIFO_RING, RING_NIGHT_STATE_FILE};
use crate::state::{LAST_RING_IS_MUSIC, MIC_MUTED, MUSIC_PLAYING, NIGHT_LIGHT_ACTIVE};

static RING_TX: OnceLock<SyncSender<String>> = OnceLock::new();

fn ring_sender() -> &'static SyncSender<String> {
    RING_TX.get_or_init(|| {
        let (tx, rx) = sync_channel::<String>(32);
        let _ = std::thread::Builder::new()
            .name("capsula-ring-tx".to_string())
            .spawn(move || {
                while let Ok(cmd) = rx.recv() {
                    for _ in 0..4 {
                        if let Ok(mut f) = OpenOptions::new()
                            .write(true)
                            .custom_flags(libc::O_NONBLOCK)
                            .open(FIFO_RING)
                        {
                            let _ = writeln!(f, "{}", cmd);
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(50));
                    }
                }
            });
        tx
    })
}

// ---------------------------------------------------------------------------
// 3. Hardware LED Ring & Screen
// ---------------------------------------------------------------------------
pub(crate) fn set_ring(cmd: &str) {
    if cmd == "music" {
        LAST_RING_IS_MUSIC.store(true, Ordering::Relaxed);
    } else if matches!(
        cmd,
        "off" | "idle" | "stop" | "wake" | "listen" | "think" | "speak" | "mute" | "unmute" | "alert"
    ) {
        LAST_RING_IS_MUSIC.store(false, Ordering::Relaxed);
    }
    let _ = ring_sender().try_send(cmd.to_string());
}

pub(crate) fn set_ring_idle() {
    if MIC_MUTED.load(Ordering::SeqCst) {
        set_ring("mute");
    } else if MUSIC_PLAYING.load(Ordering::SeqCst) {
        set_ring("music");
    } else {
        set_ring("off");
    }
}


pub(crate) fn read_night_state_json() -> Value {
    fs::read_to_string(RING_NIGHT_STATE_FILE)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .unwrap_or(Value::Null)
}

pub(crate) fn parse_rgb_triplet(spec: &str) -> Option<(u8, u8, u8)> {
    let parts: Vec<u8> = spec
        .split(',')
        .filter_map(|p| p.trim().parse::<u8>().ok())
        .collect();
    (parts.len() == 3).then_some((parts[0], parts[1], parts[2]))
}

/// Converts Android/IPC nightlight subcommand (`off`, `color:r,g,b`, `tint:r,g,b`,
/// `brightness:80`, `speed:120`, `timer:30`, `aurora`, ...) into a ring_daemon FIFO command
/// plus an optional desired NIGHT_LIGHT_ACTIVE state override.
pub(crate) fn night_ipc_to_ring_cmd(sub: &str) -> (String, Option<bool>) {
    let clean = sub.trim();
    match clean {
        "off" => ("night_off".into(), Some(false)),
        "on" => ("night_on".into(), Some(true)),
        "static" | "breathing" | "gradient" | "rainbow" | "fireplace" | "candle" | "aurora"
        | "ocean" | "comet" | "sparkle" | "stars" | "sunrise" => {
            (format!("night_mode {clean}"), Some(true))
        }
        c if c.starts_with("mode:") => {
            let m = c["mode:".len()..].trim();
            (format!("night_mode {m}"), Some(true))
        }
        c if c.starts_with("color:") => {
            if let Some((r, g, b)) = parse_rgb_triplet(&c["color:".len()..]) {
                (format!("night_color {r} {g} {b}"), Some(true))
            } else {
                ("night_on".into(), Some(true))
            }
        }
        c if c.starts_with("tint:") => {
            if let Some((r, g, b)) = parse_rgb_triplet(&c["tint:".len()..]) {
                (format!("night_tint {r} {g} {b}"), Some(true))
            } else {
                ("night_on".into(), Some(true))
            }
        }
        c if c.starts_with("brightness:") => {
            let pct = c["brightness:".len()..].trim().parse::<f32>().unwrap_or(70.0).clamp(5.0, 100.0);
            (format!("night_brightness {:.2}", pct / 100.0), None)
        }
        c if c.starts_with("speed:") => {
            let pct = c["speed:".len()..].trim().parse::<f32>().unwrap_or(100.0).clamp(30.0, 250.0);
            (format!("night_speed {:.2}", pct / 100.0), None)
        }
        c if c.starts_with("timer:") => {
            let mins = c["timer:".len()..].trim().parse::<u64>().unwrap_or(0).min(480);
            let active = if mins > 0 { Some(true) } else { None };
            (format!("night_timer {}", mins * 60), active)
        }
        _ => ("night_on".into(), Some(true)),
    }
}

