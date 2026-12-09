use serde_json::Value;
use std::{
    fs,
    path::Path,
    sync::Mutex,
    time::Duration,
};

pub(crate) const UNIPROXY_URL: &str = "wss://uniproxy.alice.ya.ru/uni.ws";
pub(crate) const FIFO_RING: &str = "/tmp/ring.fifo";
#[cfg(feature = "base")]
pub(crate) const MODEL_ID: &str = "base";
#[cfg(not(feature = "base"))]
pub(crate) const MODEL_ID: &str = "mini";
#[cfg(feature = "base")]
pub(crate) const BT_DEVICE_NAME: &str = "Alice Capsule";
#[cfg(not(feature = "base"))]
pub(crate) const BT_DEVICE_NAME: &str = "Alice Capsule Mini";
/// Сколько Алиса ждёт НАЧАЛА фразы пользователя после wake-слова (5 с).
pub(crate) const COMMAND_LISTEN_WINDOW: Duration = Duration::from_secs(5);
/// Сколько Алиса ждёт продолжения диалога после окончания своей реплики (5.0 с).
pub(crate) const FOLLOWUP_WINDOW: Duration = Duration::from_millis(5000);
/// Файл-триггер локального wake word (в него пишет wakewordd).
pub(crate) const WAKE_TRIGGER_FILE: &str = "/tmp/wakeword.trigger";

/// Естественные короткие реплики Алисы, если Vins выдал служебный отказ или тишину
pub(crate) const VINS_FALLBACK_REPLIES: &[&str] = &[
    "Да, я тут.",
    "Повторите, пожалуйста.",
    "Я вас слушаю.",
    "Не совсем поняла, скажите ещё раз.",
    "Говорите — я на связи.",
    "Я тут, слушаю вас.",
    "Что-то отвлеклась. Повторите, пожалуйста.",
    "Слушаю вас внимательно.",
];

pub(crate) const AUTO_WHISPER_FILE: &str = "/data/capsula-bt/auto_whisper";
pub(crate) const RING_NIGHT_STATE_FILE: &str = "/tmp/ring_night_state.json";
pub(crate) const BT_CONTROL_SOCK: &str = "/run/capsula-bt/control.sock";


pub(crate) static ALICE_BUSY_FILE: &str = "/tmp/alice_busy";
// Timer state is temporary: it survives a process restart (OTA), not a reboot.
pub(crate) static TIMER_STATE_FILE: &str = "/tmp/alice_timers.json";
pub(crate) static MIC_STATUS_FILE: &str = "/tmp/mic.status";
pub(crate) static FIFO_MIC_CONTROL: &str = "/tmp/mic.control";

pub(crate) const FIFO_MUSIC_CONTROL: &str = "/run/capsula-yandex/control";
pub(crate) const INPUT_EVENT_DEV: &str = "/dev/input/event0";

pub(crate) const SAMPLE_RATE_PLAY: u32 = 48000;
pub(crate) const SAMPLE_RATE_REC: u32 = 16000;
pub(crate) const CHUNK_SAMPLES: usize = 320; // 20ms at 16kHz for lightning-fast real-time response
pub(crate) const CHUNK_BYTES: usize = CHUNK_SAMPLES * 2; // 16-bit mono (640 bytes)

pub(crate) static CACHED_PULSE_SOCK: Mutex<Option<String>> = Mutex::new(None);

pub(crate) fn is_pulse_socket_path(path: &str) -> bool {
    (path.starts_with("/tmp/pulse-") && path.ends_with("/native"))
        || path == "/run/pulse/native"
        || path == "/var/run/pulse/native"
}

pub(crate) fn find_pulse_socket() -> Option<String> {
    if let Ok(guard) = CACHED_PULSE_SOCK.lock() {
        if let Some(ref cached) = *guard {
            if Path::new(cached).exists() {
                return Some(cached.clone());
            }
        }
    }
    let mut found = None;
    if let Ok(content) = fs::read_to_string("/proc/net/unix") {
        let mut system_fallback = None;
        for line in content.lines() {
            let Some(path) = line.split_whitespace().last() else {
                continue;
            };
            if is_pulse_socket_path(path) && Path::new(path).exists() {
                if path.starts_with("/tmp/pulse-") {
                    found = Some(path.to_string());
                    break;
                } else if system_fallback.is_none() {
                    system_fallback = Some(path.to_string());
                }
            }
        }
        if found.is_none() {
            found = system_fallback;
        }
    }
    if found.is_none() {
        if let Ok(entries) = fs::read_dir("/tmp") {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().to_string();
                if name.starts_with("pulse-") {
                    let sock = format!("/tmp/{}/native", name);
                    if Path::new(&sock).exists() {
                        found = Some(sock);
                        break;
                    }
                }
            }
        }
    }
    if found.is_none() {
        for sys_sock in ["/run/pulse/native", "/var/run/pulse/native"] {
            if Path::new(sys_sock).exists() {
                found = Some(sys_sock.to_string());
                break;
            }
        }
    }
    if let Some(ref sock) = found {
        if let Ok(mut guard) = CACHED_PULSE_SOCK.lock() {
            *guard = Some(sock.clone());
        }
    }
    found
}

// ---------------------------------------------------------------------------
// 2. Credentials
// ---------------------------------------------------------------------------
pub(crate) fn find_yandex_token() -> Option<String> {
    let candidate_paths = [
        "/etc/alice/yandex_credentials.json",
        "/data/capsula-yandex/credentials.json",
        "/data/capsula-hub/credentials.json",
        "/data/yandex_credentials.json",
        "/tmp/yandex_credentials.json",
    ];

    for p in &candidate_paths {
        if let Ok(content) = fs::read_to_string(p) {
            if let Ok(v) = serde_json::from_str::<Value>(&content) {
                if let Some(tok) = v.get("access_token").and_then(|t| t.as_str()) {
                    if !tok.trim().is_empty() {
                        return Some(tok.trim().to_string());
                    }
                }
                if let Some(tok) = v.get("token").and_then(|t| t.as_str()) {
                    if !tok.trim().is_empty() {
                        return Some(tok.trim().to_string());
                    }
                }
            }
        }
    }
    None
}

