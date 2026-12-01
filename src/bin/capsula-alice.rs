//! Autonomous Standalone Alice Assistant Daemon for VK Capsule Mini
//! Written in native Rust, compiled for aarch64-unknown-linux-musl.
//!
//! Fully independent of PC: Runs directly on the speaker hardware,
//! maintaining clock display, LED ring animations, touch sensors,
//! hardware volume buttons, Yandex Uniproxy conversational AI, and Yandex Music.

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use rand::RngCore;
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    sync::Mutex,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    process::{Command, Stdio},
    sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::AsyncReadExt,
    sync::mpsc,
    time::sleep,
};
use tokio_tungstenite::{
    connect_async,
    tungstenite::Message,
    WebSocketStream,
};

const UNIPROXY_URL: &str = "wss://uniproxy.alice.ya.ru/uni.ws";
const FIFO_RING: &str = "/tmp/ring.fifo";
#[cfg(feature = "base")]
const MODEL_ID: &str = "base";
#[cfg(not(feature = "base"))]
const MODEL_ID: &str = "mini";
#[cfg(feature = "base")]
const BT_DEVICE_NAME: &str = "Alice Capsule";
#[cfg(not(feature = "base"))]
const BT_DEVICE_NAME: &str = "Alice Capsule Mini";
/// Сколько Алиса ждёт НАЧАЛА фразы пользователя после wake-слова (5 с).
const COMMAND_LISTEN_WINDOW: Duration = Duration::from_secs(5);
/// Сколько Алиса ждёт продолжения диалога после окончания своей реплики (5.0 с).
const FOLLOWUP_WINDOW: Duration = Duration::from_millis(5000);
/// Файл-триггер локального wake word (в него пишет wakewordd).
const WAKE_TRIGGER_FILE: &str = "/tmp/wakeword.trigger";

/// Естественные короткие реплики Алисы, если Vins выдал служебный отказ или тишину
const VINS_FALLBACK_REPLIES: &[&str] = &[
    "Да, я тут.",
    "Повторите, пожалуйста.",
    "Я вас слушаю.",
    "Не совсем поняла, скажите ещё раз.",
    "Говорите — я на связи.",
    "Я тут, слушаю вас.",
    "Что-то отвлеклась. Повторите, пожалуйста.",
    "Слушаю вас внимательно.",
];
static LAST_VINS_FALLBACK_IDX: AtomicUsize = AtomicUsize::new(0);
static MUSIC_PLAYING: AtomicBool = AtomicBool::new(false);
static RADIO_ACTIVE: AtomicBool = AtomicBool::new(false);
static RADIO_PIDS: Mutex<Option<(u32, u32)>> = Mutex::new(None);
#[derive(Clone, Debug)]
struct ActiveRadioInfo {
    radio_id: String,
    title: String,
}
#[derive(Clone, Debug)]
struct YandexFmStation {
    radio_id: String,
    title: String,
    frequency: Option<String>,
    stream_url: Option<String>,
}
#[derive(Clone, Debug)]
struct YandexRotorStation {
    seed: String,
    title: String,
}
#[derive(Clone, Debug, Default)]
struct YandexRadioCatalog {
    fm: Vec<YandexFmStation>,
    rotor: Vec<YandexRotorStation>,
    fetched_at_ms: u64,
}
static RADIO_INFO: Mutex<Option<ActiveRadioInfo>> = Mutex::new(None);
static LAST_FM_ID: Mutex<Option<String>> = Mutex::new(None);
static YANDEX_RADIO_CACHE: std::sync::OnceLock<tokio::sync::Mutex<YandexRadioCatalog>> = std::sync::OnceLock::new();
static ALICE_BUSY: AtomicBool = AtomicBool::new(false);
static LAST_RING_IS_MUSIC: AtomicBool = AtomicBool::new(false);
static LAST_MUSIC_START_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

static ALLOW_FOLLOWUP: AtomicBool = AtomicBool::new(false);

fn set_allow_followup(allow: bool) {
    ALLOW_FOLLOWUP.store(allow, Ordering::SeqCst);
}

fn mark_music_started() {
    MUSIC_PLAYING.store(true, Ordering::SeqCst);
    set_allow_followup(false);
    notify_bt_ipc_fire_and_forget("AVRCP|pause");
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    LAST_MUSIC_START_MS.store(ms, Ordering::SeqCst);
}

fn start_yandex_music(cmd_str: &str) {
    stop_radio();
    mark_music_started();
    send_music_cmd(cmd_str);
}

fn next_vins_fallback_reply() -> &'static str {
    let prev = LAST_VINS_FALLBACK_IDX.load(Ordering::Relaxed);
    let next = (prev + 1) % VINS_FALLBACK_REPLIES.len();
    LAST_VINS_FALLBACK_IDX.store(next, Ordering::Relaxed);
    VINS_FALLBACK_REPLIES[next]
}

// --- Local Features State (Timers, Alarms, Whisper, Sleep) ---
static WHISPER_MODE: AtomicBool = AtomicBool::new(false);
static AUTO_WHISPER: AtomicBool = AtomicBool::new(true);
static NIGHT_LIGHT_ACTIVE: AtomicBool = AtomicBool::new(false);

const AUTO_WHISPER_FILE: &str = "/data/capsula-bt/auto_whisper";
const RING_NIGHT_STATE_FILE: &str = "/tmp/ring_night_state.json";
const BT_CONTROL_SOCK: &str = "/run/capsula-bt/control.sock";

tokio::task_local! {
    static TASK_WHISPER: std::cell::Cell<bool>;
}

fn is_whisper_tts() -> bool {
    WHISPER_MODE.load(Ordering::SeqCst) || TASK_WHISPER.try_with(|c| c.get()).unwrap_or(false)
}

fn set_task_whisper(on: bool) {
    let _ = TASK_WHISPER.try_with(|c| c.set(on));
}

fn load_auto_whisper() {
    if let Ok(s) = fs::read_to_string(AUTO_WHISPER_FILE) {
        let on = !matches!(s.trim().to_ascii_lowercase().as_str(), "0" | "false" | "off");
        AUTO_WHISPER.store(on, Ordering::SeqCst);
    }
}

fn persist_auto_whisper(on: bool) {
    AUTO_WHISPER.store(on, Ordering::SeqCst);
    if let Some(p) = Path::new(AUTO_WHISPER_FILE).parent() {
        let _ = fs::create_dir_all(p);
    }
    let _ = fs::write(AUTO_WHISPER_FILE, if on { "1\n" } else { "0\n" });
}

static SLEEP_TIMER_DEADLINE: Mutex<Option<Instant>> = Mutex::new(None);

fn set_player_sleep_timer(secs: Option<u64>) {
    if let Ok(mut g) = SLEEP_TIMER_DEADLINE.lock() {
        *g = secs.filter(|&s| s > 0).map(|s| Instant::now() + Duration::from_secs(s));
    }
}

fn sleep_timer_remaining_secs() -> u64 {
    SLEEP_TIMER_DEADLINE
        .lock()
        .ok()
        .and_then(|g| *g)
        .map(|dl| dl.saturating_duration_since(Instant::now()).as_secs())
        .unwrap_or(0)
}

fn notify_bt_ipc_fire_and_forget(cmd: &str) {
    let msg = format!("{cmd}\n");
    std::thread::spawn(move || {
        use std::os::unix::net::UnixStream;
        if let Ok(mut s) = UnixStream::connect(BT_CONTROL_SOCK) {
            let _ = s.set_write_timeout(Some(Duration::from_millis(300)));
            let _ = s.write_all(msg.as_bytes());
        }
    });
}

#[derive(Clone)]
struct ActiveTimer {
    label: String,
    total_secs: u64,
    deadline: Instant,
    announce: Option<String>,
}

#[derive(Clone)]
struct ActiveAlarm {
    time_str: String,
    target_hour: u32,
    target_minute: u32,
    deadline: Instant,
}

// Feature 5: reminders are timers with a spoken label; DND suppresses them.
static DND_MODE: AtomicBool = AtomicBool::new(false);
// Feature 6: adaptive volume follows the measured noise floor. Disabled by default at night.
static ADAPTIVE_VOLUME: AtomicBool = AtomicBool::new(false);
static ADAPTIVE_BASE_VOLUME: AtomicU32 = AtomicU32::new(35);
static LAST_ADAPTIVE_TICK: Mutex<Option<Instant>> = Mutex::new(None);

static LOCAL_TIMER: Mutex<Option<ActiveTimer>> = Mutex::new(None);
static LOCAL_ALARM: Mutex<Option<ActiveAlarm>> = Mutex::new(None);
static ALARM_RINGING: AtomicBool = AtomicBool::new(false);
static ALARM_RINGING_KIND: Mutex<String> = Mutex::new(String::new());
static LAST_ALARM_CHIME: Mutex<Option<Instant>> = Mutex::new(None);
static ALARM_START_TIME: Mutex<Option<Instant>> = Mutex::new(None);
static ALICE_BUSY_FILE: &str = "/tmp/alice_busy";
// Timer state is temporary: it survives a process restart (OTA), not a reboot.
static TIMER_STATE_FILE: &str = "/tmp/alice_timers.json";
static MIC_STATUS_FILE: &str = "/tmp/mic.status";
static FIFO_MIC_CONTROL: &str = "/tmp/mic.control";
static MIC_MUTED: AtomicBool = AtomicBool::new(false);
#[cfg_attr(feature = "base", allow(dead_code))]
static LAST_MIC_MUTE_TOGGLE: Mutex<Option<Instant>> = Mutex::new(None);
static LAST_VOLUME_TOUCH: Mutex<Option<Instant>> = Mutex::new(None);

/// Fire-and-forget without leaking zombies: a tiny waiter owns the child.
fn spawn_reaped(cmd: &mut Command) {
    if let Ok(mut child) = cmd.spawn() {
        std::thread::spawn(move || {
            let _ = child.wait();
        });
    }
}

fn set_hardware_mic_mute(mute: bool) {
    if let Some(sock) = find_pulse_socket() {
        let env_s = format!("unix:{sock}");
        let arg = if mute { "1" } else { "0" };
        let _ = Command::new("pactl")
            .env("PULSE_SERVER", &env_s)
            .args(["set-source-mute", "speex", arg])
            .status();
    }
}

fn apply_mic_mute(mute: bool, _announce: bool) {
    let prev = MIC_MUTED.swap(mute, Ordering::SeqCst);
    let _ = std::fs::write(MIC_STATUS_FILE, if mute { "1\n" } else { "0\n" });
    set_hardware_mic_mute(mute);
    let _ = std::fs::write(WAKE_TRIGGER_FILE, "");

    if mute {
        set_ring("mute");
        if prev != mute {
            show_screen_overlay(ScreenOverlay::Text(['O', 'F', 'F', ' '], false), Duration::from_millis(1800));
        }
    } else {
        set_ring("unmute");
        if prev != mute && _announce {
            show_screen_overlay(ScreenOverlay::Text(['O', 'n', ' ', ' '], false), Duration::from_millis(1600));
        }
    }
}

fn spawn_mic_control_listener() {
    tokio::spawn(async move {
        let _ = std::fs::remove_file(FIFO_MIC_CONTROL);
        let _ = Command::new("mkfifo").arg(FIFO_MIC_CONTROL).status();
        let _ = Command::new("chmod").args(["666", FIFO_MIC_CONTROL]).status();

        loop {
            if let Ok(content) = tokio::fs::read_to_string(FIFO_MIC_CONTROL).await {
                let trimmed = content.trim();
                match trimmed {
                    "mute" | "off" | "1" => {
                        println!("[Mic Control] Получена команда MUTE через FIFO.");
                        apply_mic_mute(true, true);
                    }
                    "unmute" | "on" | "0" => {
                        println!("[Mic Control] Получена команда UNMUTE через FIFO.");
                        apply_mic_mute(false, true);
                    }
                    "toggle" => {
                        let cur = MIC_MUTED.load(Ordering::SeqCst);
                        println!("[Mic Control] Получена команда TOGGLE через FIFO.");
                        apply_mic_mute(!cur, true);
                    }
                    _ => {}
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
}

fn epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn write_timer_state(value: &Value) {
    let tmp = "/tmp/alice_timers.json.tmp";
    let Ok(text) = serde_json::to_string(value) else { return };
    if fs::write(tmp, text).is_ok() {
        let _ = fs::rename(tmp, TIMER_STATE_FILE);
    }
}

fn persist_timer_state() {
    let now = Instant::now();
    let epoch = epoch_secs();
    let timer = LOCAL_TIMER.lock().ok().and_then(|guard| {
        guard.as_ref().map(|t| {
            let remaining = t.deadline.saturating_duration_since(now).as_secs();
            json!({
                "label": t.label,
                "total_secs": t.total_secs,
                "deadline_epoch": epoch.saturating_add(remaining),
                "announce": t.announce,
            })
        })
    });
    let alarm = LOCAL_ALARM.lock().ok().and_then(|guard| {
        guard.as_ref().map(|a| {
            let remaining = a.deadline.saturating_duration_since(now).as_secs();
            json!({
                "time_str": a.time_str,
                "target_hour": a.target_hour,
                "target_minute": a.target_minute,
                "deadline_epoch": epoch.saturating_add(remaining),
            })
        })
    });
    write_timer_state(&json!({ "timer": timer, "alarm": alarm }));
}

fn restore_timer_state() {
    let Ok(text) = fs::read_to_string(TIMER_STATE_FILE) else { return };
    let Ok(value) = serde_json::from_str::<Value>(&text) else { return };
    let now_epoch = epoch_secs();
    let now = Instant::now();

    if let Some(t) = value.get("timer").filter(|v| v.is_object()) {
        if let (Some(label), Some(total_secs), Some(deadline_epoch)) = (
            t.get("label").and_then(Value::as_str),
            t.get("total_secs").and_then(Value::as_u64),
            t.get("deadline_epoch").and_then(Value::as_u64),
        ) {
            let remaining = deadline_epoch.saturating_sub(now_epoch);
            let deadline = if remaining == 0 {
                // Fire once on the first loop iteration, then clear the file.
                now
            } else {
                now + Duration::from_secs(remaining)
            };
            let announce = t.get("announce").and_then(Value::as_str).map(str::to_string);
            if let Ok(mut guard) = LOCAL_TIMER.lock() {
                *guard = Some(ActiveTimer {
                    label: label.to_string(),
                    total_secs,
                    deadline,
                    announce,
                });
            }
            println!("[Timer] Восстановлен таймер «{label}»: {remaining} сек.");
        }
    }

    if let Some(a) = value.get("alarm").filter(|v| v.is_object()) {
        if let (Some(time_str), Some(target_hour), Some(target_minute), Some(deadline_epoch)) = (
            a.get("time_str").and_then(Value::as_str),
            a.get("target_hour").and_then(Value::as_u64),
            a.get("target_minute").and_then(Value::as_u64),
            a.get("deadline_epoch").and_then(Value::as_u64),
        ) {
            let remaining = deadline_epoch.saturating_sub(now_epoch);
            let deadline = if remaining == 0 {
                now
            } else {
                now + Duration::from_secs(remaining)
            };
            if let Ok(mut guard) = LOCAL_ALARM.lock() {
                *guard = Some(ActiveAlarm {
                    time_str: time_str.to_string(),
                    target_hour: target_hour as u32,
                    target_minute: target_minute as u32,
                    deadline,
                });
            }
            println!("[Alarm] Восстановлен будильник {time_str}: {remaining} сек.");
        }
    }
}

static LAST_BUSY_FILE_STATE: Mutex<Option<bool>> = Mutex::new(None);

fn set_alice_busy(busy: bool) {
    ALICE_BUSY.store(busy, Ordering::SeqCst);
    if let Ok(mut guard) = LAST_BUSY_FILE_STATE.lock() {
        if *guard == Some(busy) {
            return;
        }
        *guard = Some(busy);
    }
    if busy {
        let _ = std::fs::File::create(ALICE_BUSY_FILE);
    } else {
        let _ = std::fs::remove_file(ALICE_BUSY_FILE);
    }
}
const FIFO_MUSIC_CONTROL: &str = "/run/capsula-yandex/control";
const INPUT_EVENT_DEV: &str = "/dev/input/event0";

const SAMPLE_RATE_PLAY: u32 = 48000;
const SAMPLE_RATE_REC: u32 = 16000;
const CHUNK_SAMPLES: usize = 320; // 20ms at 16kHz for lightning-fast real-time response
const CHUNK_BYTES: usize = CHUNK_SAMPLES * 2; // 16-bit mono (640 bytes)

// ---------------------------------------------------------------------------
// 1. PulseAudio Socket Finder (cached between invocations)
// ---------------------------------------------------------------------------
static CACHED_PULSE_SOCK: Mutex<Option<String>> = Mutex::new(None);

fn is_pulse_socket_path(path: &str) -> bool {
    (path.starts_with("/tmp/pulse-") && path.ends_with("/native"))
        || path == "/run/pulse/native"
        || path == "/var/run/pulse/native"
}

fn find_pulse_socket() -> Option<String> {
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
fn find_yandex_token() -> Option<String> {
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

// ---------------------------------------------------------------------------
// 3. Hardware LED Ring & Screen
// ---------------------------------------------------------------------------
fn set_ring(cmd: &str) {
    if cmd == "music" {
        LAST_RING_IS_MUSIC.store(true, Ordering::Relaxed);
    } else if matches!(
        cmd,
        "off" | "idle" | "stop" | "wake" | "listen" | "think" | "speak" | "mute" | "unmute" | "alert"
    ) {
        LAST_RING_IS_MUSIC.store(false, Ordering::Relaxed);
    }
    for _ in 0..4 {
        if let Ok(mut f) = OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(FIFO_RING)
        {
            let _ = writeln!(f, "{}", cmd);
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn set_ring_idle() {
    if MIC_MUTED.load(Ordering::SeqCst) {
        set_ring("mute");
    } else if MUSIC_PLAYING.load(Ordering::SeqCst) {
        set_ring("music");
    } else {
        set_ring("off");
    }
}

fn reset_to_waiting(state: &mut &'static str) {
    unduck_music();
    set_ring_idle();
    set_alice_busy(false);
    let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
    *state = "WAITING_WAKEWORD";
}

// ---------------------------------------------------------------------------
// 3.5 Hardware Display (Clock) & Volume Management
// Physical Pinout on VK Capsule Mini:
// D1: a=2, b=29, c=22, d=18, e=23, f=30, g=25
// D2: a=27, b=26, c=20, d=19, e=24, f=28, g=21
// D3: a=1, b=3, c=8, d=6, e=7, f=5, g=4
// D4: a=11, b=13, c=12, d=15, e=14, f=9, g=10
// Colon: top=17, bottom=16
// ---------------------------------------------------------------------------
#[cfg_attr(feature = "base", allow(dead_code))]
struct DigitPins {
    a: usize,
    b: usize,
    c: usize,
    d: usize,
    e: usize,
    f: usize,
    g: usize,
}

#[cfg_attr(feature = "base", allow(dead_code))]
const D1: DigitPins = DigitPins { a: 2, b: 29, c: 22, d: 18, e: 23, f: 30, g: 25 };
#[cfg_attr(feature = "base", allow(dead_code))]
const D2: DigitPins = DigitPins { a: 27, b: 26, c: 20, d: 19, e: 24, f: 28, g: 21 };
#[cfg_attr(feature = "base", allow(dead_code))]
const D3: DigitPins = DigitPins { a: 1, b: 3, c: 8, d: 6, e: 7, f: 5, g: 4 };
#[cfg_attr(feature = "base", allow(dead_code))]
const D4: DigitPins = DigitPins { a: 11, b: 13, c: 12, d: 15, e: 14, f: 9, g: 10 };
#[cfg_attr(feature = "base", allow(dead_code))]
const COLON_TOP: usize = 17;
#[cfg_attr(feature = "base", allow(dead_code))]
const COLON_BOTTOM: usize = 16;

#[cfg_attr(feature = "base", allow(dead_code))]
fn get_char_mask(ch: char) -> u8 {
    match ch {
        '0' | 'O' => 0b00111111, // a b c d e f
        '1'       => 0b00000110, // b c
        '2'       => 0b01011011, // a b d e g
        '3'       => 0b01001111, // a b c d g
        '4'       => 0b01100110, // b c f g
        '5' | 'S' => 0b01101101, // a c d f g
        '6'       => 0b01111101, // a c d e f g
        '7'       => 0b00000111, // a b c
        '8'       => 0b01111111, // a b c d e f g
        '9'       => 0b01101111, // a b c d f g
        '-'       => 0b01000000, // g
        '°'       => 0b01100011, // a b f g (upper degree square)
        'C'       => 0b00111001, // a d e f
        'c'       => 0b01011000, // d e g
        'L'       => 0b00111000, // d e f
        't'       => 0b01111000, // d e f g
        'F'       => 0b01110001, // a e f g
        'n'       => 0b01010100, // c e g
        'r'       => 0b01010000, // e g
        'd'       => 0b01011110, // b c d e g
        'A'       => 0b01110111, // a b c e f g
        'P'       => 0b01110011, // a b e f g
        'U'       => 0b00111110, // b c d e f
        'H'       => 0b01110110, // b c e f g
        'E'       => 0b01111001, // a d e f g
        'b'       => 0b01111100, // c d e f g
        'I'       => 0b00000110, // b c
        _         => 0,
    }
}

#[cfg_attr(feature = "base", allow(dead_code))]
fn get_digit_mask(d: u32) -> u8 {
    match d {
        0..=9 => get_char_mask((b'0' + (d as u8)) as char),
        _ => 0,
    }
}

#[cfg_attr(feature = "base", allow(dead_code))]
fn apply_digit_mask(pins: &DigitPins, mask: u8, leds: &mut [bool; 31]) {
    if (mask & 0x01) != 0 { leds[pins.a] = true; }
    if (mask & 0x02) != 0 { leds[pins.b] = true; }
    if (mask & 0x04) != 0 { leds[pins.c] = true; }
    if (mask & 0x08) != 0 { leds[pins.d] = true; }
    if (mask & 0x10) != 0 { leds[pins.e] = true; }
    if (mask & 0x20) != 0 { leds[pins.f] = true; }
    if (mask & 0x40) != 0 { leds[pins.g] = true; }
}

#[cfg_attr(feature = "base", allow(dead_code))]
fn format_temp_4chars(temp_c: i32) -> [char; 4] {
    let t = temp_c.clamp(-99, 99);
    let dig = |n: u32| -> char { (b'0' + (n as u8)) as char };
    if t <= -10 {
        let a = (-t) as u32;
        ['-', dig((a / 10) % 10), dig(a % 10), '°']
    } else if t < 0 {
        let a = (-t) as u32;
        [' ', '-', dig(a), '°']
    } else if t < 10 {
        let a = t as u32;
        [' ', ' ', dig(a), '°']
    } else {
        let a = t as u32;
        [' ', dig((a / 10) % 10), dig(a % 10), '°']
    }
}

#[cfg_attr(feature = "base", allow(dead_code))]
fn format_volume_4chars(vol: u32) -> [char; 4] {
    let dig = |n: u32| -> char { (b'0' + ((n % 10) as u8)) as char };
    let v = vol.min(100);
    if v >= 100 {
        [' ', '1', '0', '0']
    } else if v >= 10 {
        [' ', ' ', dig(v / 10), dig(v % 10)]
    } else {
        [' ', ' ', ' ', dig(v)]
    }
}

#[cfg_attr(feature = "base", allow(dead_code))]
fn render_chars_4(chars: [char; 4], leds: &mut [bool; 31]) {
    let pins = [&D1, &D2, &D3, &D4];
    for (p, &ch) in pins.iter().zip(chars.iter()) {
        let mask = get_char_mask(ch);
        if mask != 0 {
            apply_digit_mask(p, mask, leds);
        }
    }
}

#[cfg_attr(feature = "base", allow(dead_code))]
#[derive(Clone, Copy)]
enum ScreenOverlay {
    Volume(u32),
    Temperature(i32),
    Text([char; 4], bool),
}

#[cfg_attr(feature = "base", allow(dead_code))]
static SCREEN_OVERLAY: std::sync::Mutex<Option<(ScreenOverlay, Instant)>> = std::sync::Mutex::new(None);
static LAST_OUTDOOR_TEMP: std::sync::Mutex<Option<(i32, Instant)>> = std::sync::Mutex::new(None);
static CLOCK_WEATHER_CYCLE: AtomicBool = AtomicBool::new(true);
#[cfg_attr(feature = "base", allow(dead_code))]
static WHISPER_DIM_UNTIL: std::sync::Mutex<Option<Instant>> = std::sync::Mutex::new(None);
static CURRENT_VOLUME: AtomicU32 = AtomicU32::new(20);

fn show_screen_overlay(kind: ScreenOverlay, dur: Duration) {
    #[cfg(not(feature = "base"))]
    if let Ok(mut g) = SCREEN_OVERLAY.lock() {
        *g = Some((kind, Instant::now() + dur));
    }
    #[cfg(feature = "base")]
    {
        let _ = (kind, dur);
    }
}

fn show_volume_overlay(vol: u32) {
    #[cfg(not(feature = "base"))]
    show_screen_overlay(ScreenOverlay::Volume(vol), Duration::from_millis(1800));
    #[cfg(feature = "base")]
    let _ = vol;
}

fn display_weather_temp(temp: i32, dur_secs: u64) {
    #[cfg(feature = "base")]
    {
        let _ = dur_secs;
        set_ring(&format!("weather {temp}"));
    }
    #[cfg(not(feature = "base"))]
    show_screen_overlay(ScreenOverlay::Temperature(temp), Duration::from_secs(dur_secs));
}

fn show_night_screen_badge(ring_cmd: &str) {
    let chars = if ring_cmd == "night_off" {
        ['n', ' ', 'O', 'F']
    } else if ring_cmd.contains("aurora") {
        ['n', 'A', 'U', 'r']
    } else if ring_cmd.contains("fireplace") || ring_cmd.contains("candle") {
        ['n', 'F', 'I', 'r']
    } else if ring_cmd.contains("ocean") {
        ['n', 'O', 'c', 'n']
    } else if ring_cmd.contains("comet") {
        ['n', 'C', 'n', 't']
    } else if ring_cmd.contains("sparkle") {
        ['n', 'S', 't', 'r']
    } else if ring_cmd.contains("sunrise") {
        ['n', 'S', 'U', 'n']
    } else if ring_cmd.contains("breathing") {
        ['n', 'b', 'r', ' ']
    } else if ring_cmd.contains("gradient") {
        ['n', 'r', 'A', 'd']
    } else {
        ['n', ' ', 'O', 'n']
    };
    show_screen_overlay(ScreenOverlay::Text(chars, false), Duration::from_millis(1800));
}

fn set_whisper_dim(dur: Duration) {
    if let Ok(mut g) = WHISPER_DIM_UNTIL.lock() {
        *g = Some(Instant::now() + dur);
    }
}

fn current_cached_outdoor_temp() -> Option<i32> {
    LAST_OUTDOOR_TEMP.lock().ok().and_then(|g| {
        g.and_then(|(t, at)| (at.elapsed() < Duration::from_secs(4 * 3600)).then_some(t))
    })
}

/// Extracts outdoor air temperature in °C from Yandex Vins weather questions/answers.
/// Avoids false positives on time, wind speed (м/с), pressure (мм), or percentage tokens.
fn extract_temperature_celsius(query: &str, reply: &str) -> Option<i32> {
    let ql = query.to_lowercase();
    let rl = reply.to_lowercase();
    let has_weather_ctx = [
        "погод", "градус", "температур", "на улице", "прогноз",
        "холодно", "тепло", "мороз", "жарко", "осадк", "облачн",
        "пасмурн", "ясно", "дожд", "снег", "ветер", "ощущается", "°",
    ]
    .iter()
    .any(|kw| ql.contains(kw) || rl.contains(kw));
    if !has_weather_ctx {
        return None;
    }

    let normalized = rl.replace('−', "-").replace('–', "-");
    let tokens: Vec<&str> = normalized.split_whitespace().collect();
    for (i, &raw_tok) in tokens.iter().enumerate() {
        let tok = raw_tok.trim_matches(|c: char| !c.is_ascii_digit() && c != '-' && c != '+' && c != '°');
        if tok.is_empty() {
            continue;
        }
        let clean_num = tok.trim_end_matches('°');
        if clean_num.chars().any(|c| c.is_ascii_digit()) {
            let mut val_str = clean_num;
            let explicit_sign = clean_num.starts_with('-') || clean_num.starts_with('+');
            if let Ok(mut num) = val_str.parse::<i32>() {
                // Skip non-temperature numbers right before wind/pressure/time/percent units
                let next = tokens.get(i + 1).copied().unwrap_or("");
                let prev = if i > 0 { tokens[i - 1] } else { "" };
                let is_non_temp_unit = next.starts_with("м/с")
                    || next.starts_with("мм")
                    || next.starts_with("%")
                    || raw_tok.ends_with('%')
                    || next.starts_with("ч")
                    || next.starts_with("мин")
                    || next.starts_with("км")
                    || prev == "в"
                    || prev == "на";
                if is_non_temp_unit && !tok.contains('°') {
                    continue;
                }
                if !explicit_sign && (prev == "минус" || prev == "-") {
                    num = -num;
                }
                if (-65..=65).contains(&num) {
                    return Some(num);
                }
            }
            let _ = &mut val_str;
        }
    }

    // Fallback: Russian number words like "около нуля", "минус пять градусов", "плюс восемь"
    if rl.contains("около нул") || rl.contains("ноль градус") {
        return Some(0);
    }
    for (i, &tok) in tokens.iter().enumerate() {
        let clean = tok.trim_matches(|c: char| !c.is_alphabetic());
        if matches!(clean, "минус" | "плюс") {
            if let Some(next_tok) = tokens.get(i + 1) {
                let next_clean = next_tok.trim_matches(|c: char| !c.is_alphanumeric());
                if let Some(n) = parse_russian_num(next_clean) {
                    let signed = if clean == "минус" { -(n as i32) } else { n as i32 };
                    if (-65..=65).contains(&signed) {
                        return Some(signed);
                    }
                }
            }
        }
    }
    None
}

fn record_weather_temp(query: &str, reply: &str, show_now: bool) -> Option<i32> {
    let temp = extract_temperature_celsius(query, reply)?;
    if let Ok(mut g) = LAST_OUTDOOR_TEMP.lock() {
        *g = Some((temp, Instant::now()));
    }
    println!("[Weather LED] Определена температура: {temp}°C");
    if show_now && CLOCK_WEATHER_CYCLE.load(Ordering::Relaxed) {
        display_weather_temp(temp, 14);
    }
    Some(temp)
}

fn is_weather_query(query: &str) -> bool {
    let ql = query.to_lowercase().replace('ё', "е");
    [
        "погод", "градус", "температур", "на улице", "прогноз",
        "холодно ли", "тепло ли", "мороз", "дожд", "снег",
    ]
    .iter()
    .any(|kw| ql.contains(kw))
}

fn is_smart_home_intent(query: &str, vr_speech: &str) -> bool {
    if vr_speech.contains("alice-iot") || vr_speech.contains("iot-sounds") {
        return true;
    }
    let ql = query.to_lowercase().replace('ё', "е");
    let has_action = [
        "включ", "выключ", "отключ", "выруб", "вруб",
        "переключ", "открой", "закрой", "запусти", "прибавь", "убавь",
    ]
    .iter()
    .any(|a| ql.contains(a));
    if !has_action {
        return false;
    }
    [
        "свет", "ламп", "люстр", "торшер", "бра", "розетк", "выключател",
        "реле", "гирлянд", "кондиционер", "чайник", "пылесос", "телевизор",
        "увлажнител", "штор", "обогревател", "вентилятор", "кофеварк",
        "устройств", "умн", "очистител", "датчик", "подсветк", "ночник",
    ]
    .iter()
    .any(|dev| ql.contains(dev))
}

#[cfg_attr(not(feature = "base"), allow(dead_code))]
fn volume_to_base_db(vol: u32) -> Option<f32> {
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
fn volume_to_base_pa_raw(vol: u32) -> u32 {
    match volume_to_base_db(vol) {
        Some(db) => (65536.0f32 * 10.0f32.powf(db / 60.0)).round().clamp(1.0, 65536.0) as u32,
        None => 0,
    }
}

#[cfg_attr(not(feature = "base"), allow(dead_code))]
fn base_db_to_volume(db: f32) -> u32 {
    if db <= -55.0 {
        0
    } else if db <= -27.0 {
        (((db + 39.22) / 1.222).round() as i32).clamp(1, 10) as u32
    } else {
        ((10.0 + ((db + 27.0) / 27.0) * 90.0).round() as i32).clamp(10, 100) as u32
    }
}

fn read_pulse_master_volume() -> Option<u32> {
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

fn apply_volume(vol: u32) {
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

fn set_ring_volume(vol: u32) {
    set_ring(&format!("volume {vol}"));
}

fn set_volume_level(vol: u32) {
    let clamped = vol.min(100);
    CURRENT_VOLUME.store(clamped, Ordering::SeqCst);
    apply_volume(clamped);
    show_volume_overlay(clamped);
    set_ring_volume(clamped);
}

#[cfg_attr(feature = "base", allow(dead_code))]
fn read_als_raw() -> Option<f32> {
    if let Ok(s) = fs::read_to_string("/sys/bus/iio/devices/iio:device0/in_illuminance_clear_raw") {
        s.trim().parse::<f32>().ok()
    } else {
        None
    }
}

#[cfg_attr(feature = "base", allow(dead_code))]
fn als_to_brightness(raw: f32) -> u8 {
    let r = raw.max(0.0);
    if r <= 2.0 {
        15
    } else if r <= 10.0 {
        (15.0 + (r - 2.0) * 1.5) as u8
    } else {
        let b = 27.0 + 38.0 * ((1.0 + (r - 10.0) / 15.0).log2());
        b.clamp(15.0, 240.0) as u8
    }
}

#[cfg(feature = "base")]
fn spawn_clock_daemon() {
    println!("[Screen] Base Capsule: часы capsula-led в тишине отображает ring_daemon на LED-кольце.");
}

#[cfg(not(feature = "base"))]
fn spawn_clock_daemon() {
    std::thread::Builder::new().name("capsula-clock".into()).spawn(move || {
        let mut last_state = [false; 31];
        let mut last_brightness = 0u8;
        let mut smoothed_als: f32 = 10.0;
        let mut current_brightness: f32 = 30.0;
        let mut ticks: u64 = 0;

        loop {
            ticks = ticks.wrapping_add(1);
            let force_refresh = (ticks % 16) == 0;
            let now = Instant::now();
            let mut active_leds = [false; 31];

            let overlay = {
                if let Ok(mut g) = SCREEN_OVERLAY.lock() {
                    if let Some((kind, deadline)) = *g {
                        if now < deadline {
                            Some(kind)
                        } else {
                            *g = None;
                            None
                        }
                    } else {
                        None
                    }
                } else {
                    None
                }
            };

            // Hardware Auto-brightness from ROHM BH1730 ALS sensor (I2C 0x29),
            // gently dimmed while mic is muted or whisper reply is speaking.
            let target_brightness: f32 = if let Some(raw) = read_als_raw() {
                smoothed_als = 0.85 * smoothed_als + 0.15 * raw;
                als_to_brightness(smoothed_als) as f32
            } else {
                110.0
            };
            current_brightness += (target_brightness - current_brightness) * 0.25;
            let mut brightness = current_brightness.round().clamp(15.0, 240.0) as u8;
            let whisper_dim = WHISPER_DIM_UNTIL
                .lock()
                .ok()
                .and_then(|mut g| {
                    if g.map(|d| now < d).unwrap_or(false) { Some(()) } else { *g = None; None }
                })
                .is_some();
            if whisper_dim || MIC_MUTED.load(Ordering::Relaxed) {
                brightness = brightness.min(28);
            }

            if let Some(kind) = overlay {
                match kind {
                    ScreenOverlay::Volume(vol) => {
                        brightness = brightness.max(120);
                        render_chars_4(format_volume_4chars(vol), &mut active_leds);
                    }
                    ScreenOverlay::Temperature(temp) => {
                        brightness = brightness.max(115);
                        render_chars_4(format_temp_4chars(temp), &mut active_leds);
                    }
                    ScreenOverlay::Text(chars, colon) => {
                        brightness = brightness.max(110);
                        render_chars_4(chars, &mut active_leds);
                        if colon {
                            active_leds[COLON_TOP] = true;
                            active_leds[COLON_BOTTOM] = true;
                        }
                    }
                }
            } else {
                // Приоритет 1: Таймер или будильник звенит -> мигаем 00:00
                if ALARM_RINGING.load(Ordering::SeqCst) {
                    let now_ms = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis();
                    if (now_ms / 500) % 2 == 0 {
                        apply_digit_mask(&D1, get_digit_mask(0), &mut active_leds);
                        apply_digit_mask(&D2, get_digit_mask(0), &mut active_leds);
                        apply_digit_mask(&D3, get_digit_mask(0), &mut active_leds);
                        apply_digit_mask(&D4, get_digit_mask(0), &mut active_leds);
                        active_leds[COLON_TOP] = true;
                        active_leds[COLON_BOTTOM] = true;
                    }
                // Приоритет 2: Включен обратный отсчет таймера -> отображаем ММ:СС (или ЧЧ:ММ если > 1 часа)
                } else if let Some(rem_secs) = {
                    if let Ok(t_lock) = LOCAL_TIMER.lock() {
                        t_lock.as_ref().map(|t| {
                            let cur = Instant::now();
                            if t.deadline > cur {
                                t.deadline.duration_since(cur).as_secs()
                            } else {
                                0
                            }
                        })
                    } else {
                        None
                    }
                } {
                    let (d1, d2, d3, d4) = if rem_secs >= 3600 {
                        let h = (rem_secs / 3600) as u32;
                        let m = ((rem_secs % 3600) / 60) as u32;
                        (h / 10, h % 10, m / 10, m % 10)
                    } else {
                        let m = (rem_secs / 60) as u32;
                        let s = (rem_secs % 60) as u32;
                        (m / 10, m % 10, s / 10, s % 10)
                    };

                    if d1 > 0 {
                        apply_digit_mask(&D1, get_digit_mask(d1), &mut active_leds);
                    }
                    apply_digit_mask(&D2, get_digit_mask(d2), &mut active_leds);
                    apply_digit_mask(&D3, get_digit_mask(d3), &mut active_leds);
                    apply_digit_mask(&D4, get_digit_mask(d4), &mut active_leds);

                    active_leds[COLON_TOP] = true;
                    active_leds[COLON_BOTTOM] = true;
                } else {
                    let (hour, min, sec) = get_local_h_m_s();
                    // Обычные часы ЧЧ:ММ с мигающим двоеточием (погода показывается только по запросу)
                    let d1 = hour / 10;
                    let d2 = hour % 10;
                    let d3 = min / 10;
                    let d4 = min % 10;

                    if d1 > 0 {
                        apply_digit_mask(&D1, get_digit_mask(d1), &mut active_leds);
                    }
                    apply_digit_mask(&D2, get_digit_mask(d2), &mut active_leds);
                    apply_digit_mask(&D3, get_digit_mask(d3), &mut active_leds);
                    apply_digit_mask(&D4, get_digit_mask(d4), &mut active_leds);

                    if sec % 2 == 0 {
                        active_leds[COLON_TOP] = true;
                        active_leds[COLON_BOTTOM] = true;
                    }
                }
            }

            for i in 1..=30 {
                let is_on = active_leds[i];
                if force_refresh || is_on != last_state[i] || brightness != last_brightness {
                    let val_str = if is_on { format!("{brightness}") } else { "0".to_string() };
                    let _ = fs::write(format!("/sys/class/leds/clock-led{i}/brightness"), &val_str);
                    last_state[i] = is_on;
                }
            }
            last_brightness = brightness;

            std::thread::sleep(Duration::from_millis(250));
        }
    }).expect("failed to spawn clock daemon");
}

// ---------------------------------------------------------------------------
// 4. Audio Output (PulseAudio master sink)
// ---------------------------------------------------------------------------
static PLAYBACK_PID: AtomicU32 = AtomicU32::new(0);
/// Момент, когда фоновый pacat реально закончил играть (0 = ещё играет).
static PLAYBACK_DONE_AT_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Играет ли ещё Алиса прямо сейчас.
fn speech_still_playing() -> bool {
    PLAYBACK_PID.load(Ordering::SeqCst) > 0
}

fn stop_speech() {
    let pid = PLAYBACK_PID.swap(0, Ordering::SeqCst);
    if pid > 0 {
        unsafe {
            libc::kill(pid as libc::pid_t, libc::SIGKILL);
        }
    }
    PLAYBACK_DONE_AT_MS.store(now_ms(), Ordering::SeqCst);
}

/// Общий стример PCM в pacat. Возвращает Sender — пишем чанки по мере прихода.
/// pacat живёт в отдельном потоке, поэтому главный цикл НЕ блокируется:
/// пока Алиса говорит, мы продолжаем читать микрофон и можем её перебить.
fn spawn_speech_stream(sample_rate: u32) -> Option<std::sync::mpsc::Sender<Vec<u8>>> {
    stop_speech();
    let sock = find_pulse_socket();

    let mut cmd = Command::new("pacat");
    cmd.args([
        "--playback",
        "--device=master",
        &format!("--rate={sample_rate}"),
        "--channels=1",
        "--format=s16le",
        // Низкая задержка: 80 мс буфера вместо дефолтных ~2 с.
        "--latency-msec=80",
    ]);
    if let Some(ref s) = sock {
        cmd.env("PULSE_SERVER", format!("unix:{s}"));
    }
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    let mut child = cmd.spawn().ok()?;
    let pid = child.id();
    PLAYBACK_PID.store(pid, Ordering::SeqCst);
    PLAYBACK_DONE_AT_MS.store(0, Ordering::SeqCst);
    let mut stdin = child.stdin.take()?;

    let (tx, rx) = std::sync::mpsc::channel::<Vec<u8>>();
    std::thread::spawn(move || {
        while let Ok(chunk) = rx.recv() {
            if stdin.write_all(&chunk).is_err() {
                break;
            }
            let _ = stdin.flush();
        }
        drop(stdin);
        let _ = child.wait();
        PLAYBACK_DONE_AT_MS.store(now_ms(), Ordering::SeqCst);
        let _ = PLAYBACK_PID.compare_exchange(pid, 0, Ordering::SeqCst, Ordering::SeqCst);
    });

    println!("[TTS] Потоковое воспроизведение запущено (pacat PID={pid}, latency=80ms)");
    Some(tx)
}

fn pcm_duration(bytes: usize, sample_rate: u32) -> Duration {
    if sample_rate == 0 {
        return Duration::ZERO;
    }
    Duration::from_secs_f32((bytes as f32) / ((sample_rate as f32) * 2.0))
}

// ---------------------------------------------------------------------------
// 5. Music Manager (capsula-yandex FIFO bridge)
// ---------------------------------------------------------------------------
fn send_music_cmd(cmd: &str) {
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
fn pause_music() {
    MUSIC_PLAYING.store(false, Ordering::SeqCst);
    send_music_cmd("pause");
}

/// Stop internet radio pipeline cleanly by killing ONLY the tracked radio PIDs.
fn stop_radio() {
    let was_active = RADIO_ACTIVE.swap(false, Ordering::SeqCst);
    MUSIC_PLAYING.store(false, Ordering::SeqCst);
    if let Ok(mut g) = RADIO_INFO.lock() {
        *g = None;
    }
    if let Ok(mut guard) = RADIO_PIDS.lock() {
        if let Some((dec_pid, play_pid)) = guard.take() {
            unsafe {
                libc::kill(dec_pid as libc::pid_t, libc::SIGKILL);
                libc::kill(play_pid as libc::pid_t, libc::SIGKILL);
            }
        }
    }
    if was_active {
        println!("[Radio] Поток радио остановлен.");
    }
}

fn normalize_radio_name(s: &str) -> String {
    s.to_lowercase()
        .chars()
        .map(|c| match c {
            'ё' => 'е',
            '.' | ',' | '-' | '_' | '/' | ':' => ' ',
            _ => c,
        })
        .filter(|c| c.is_alphanumeric() || c.is_whitespace())
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn ru_to_latin_token(tok: &str) -> String {
    match tok {
        "энерджи" | "энержи" | "нрдж" => return "energy".to_string(),
        "лаунж" | "лаундж" => return "lounge".to_string(),
        "релакс" => return "relax".to_string(),
        "джаз" => return "jazz".to_string(),
        "блюз" => return "blues".to_string(),
        "рок" => return "rock".to_string(),
        "поп" => return "pop".to_string(),
        "хит" => return "hit".to_string(),
        "лайк" => return "like".to_string(),
        "лав" => return "love".to_string(),
        "монте" => return "monte".to_string(),
        "карло" => return "carlo".to_string(),
        "рекорд" => return "record".to_string(),
        "европа" => return "europa".to_string(),
        "плюс" => return "plus".to_string(),
        "максимум" => return "maximum".to_string(),
        "мегаполис" => return "megapolis".to_string(),
        "бизнес" => return "business".to_string(),
        "шоколад" => return "chocolate".to_string(),
        "коммерсант" => return "kommersant".to_string(),
        "шансон" => return "chanson".to_string(),
        "классик" | "классика" => return "classic".to_string(),
        "ретро" => return "retro".to_string(),
        "орфей" => return "orpheus".to_string(),
        "эрмитаж" => return "hermitage".to_string(),
        "дип" => return "deep".to_string(),
        "хаус" => return "house".to_string(),
        "дфм" | "дифм" => return "dfm".to_string(),
        "фм" => return "fm".to_string(),
        "ам" => return "am".to_string(),
        "90" | "90е" | "девяностых" | "девяностые" => return "1990".to_string(),
        "80" | "80е" | "восьмидесятых" | "восьмидесятые" => return "1980".to_string(),
        "2000" | "2000е" | "нулевых" | "нулевые" => return "2000".to_string(),
        _ => {}
    }
    let mut out = String::with_capacity(tok.len());
    for c in tok.chars() {
        match c {
            'а' => out.push('a'),
            'б' => out.push('b'),
            'в' => out.push('v'),
            'г' => out.push('g'),
            'д' => out.push('d'),
            'е' | 'э' => out.push('e'),
            'ж' => out.push_str("zh"),
            'з' => out.push('z'),
            'и' | 'й' | 'ы' => out.push('i'),
            'к' => out.push('k'),
            'л' => out.push('l'),
            'м' => out.push('m'),
            'н' => out.push('n'),
            'о' => out.push('o'),
            'п' => out.push('p'),
            'р' => out.push('r'),
            'с' => out.push('s'),
            'т' => out.push('t'),
            'у' => out.push('u'),
            'ф' => out.push('f'),
            'х' => out.push('h'),
            'ц' => out.push('c'),
            'ч' => out.push_str("ch"),
            'ш' | 'щ' => out.push_str("sh"),
            'ю' => out.push_str("yu"),
            'я' => out.push_str("ya"),
            'ь' | 'ъ' => {}
            other => out.push(other),
        }
    }
    out
}

fn to_phonetic_latin(s: &str) -> String {
    normalize_radio_name(s)
        .split_whitespace()
        .map(ru_to_latin_token)
        .filter(|t| !t.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

fn yandex_fm_alias_id(norm_query: &str) -> Option<&'static str> {
    let q = norm_query.trim();
    match q {
        "юмор" | "юмор фм" | "юмор fm" | "веселое радио" => Some("veseloeradio"),
        "ди фм" | "дфм" | "dfm" | "дифм" | "радио дфм" | "радио ди фм" => Some("radio_dfm"),
        "энерджи" | "радио энерджи" | "энержи" | "нрдж" | "nrj" | "energy" | "радио energy" => Some("energy"),
        "европа плюс" | "европа" | "europa plus" => Some("europa_plus"),
        "русское радио" | "русское" | "rusradio" => Some("rusradio"),
        "наше радио" | "наше" | "nashe" => Some("nashe"),
        "радио ваня" | "ваня" => Some("radiovanya"),
        "радио дача" | "дача" => Some("radio_dacha"),
        "дорожное радио" | "дорожное" => Some("dorognoe_radio"),
        "детское радио" | "детское" => Some("detskoe"),
        "радио шансон" | "шансон" => Some("chanson"),
        "лав радио" | "лав" | "love radio" | "лове радио" => Some("love_radio"),
        "лайк фм" | "лайк fm" | "лайк" | "like fm" => Some("like_fm"),
        "бизнес фм" | "бизнес fm" | "бизнес" | "business fm" => Some("business_fm"),
        "ретро фм" | "ретро fm" | "ретро" | "retro fm" => Some("retro_fm"),
        "хит фм" | "хит fm" | "hit fm" | "хит ф м" | "хит эф эм" | "хит эфэм"
        | "хитфм" | "хитс фм" | "хит" | "хит ф" | "кит фм" | "фит фм" | "ит фм" => Some("hit_fm"),
        "радио рекорд" | "рекорд" | "record" => Some("record"),
        "радио максимум" | "максимум" | "maximum" => Some("maximum"),
        "радио маяк" | "маяк" | "mayak" => Some("mayak"),
        "вести фм" | "вести fm" | "вести" => Some("vesti_fm"),
        "монте карло" | "радио монте карло" | "monte carlo" => Some("monte_carlo"),
        "радио джаз" | "джаз" | "jazz" | "радио jazz" => Some("jazz"),
        "авторадио" | "авто радио" => Some("avtoradio"),
        "новое радио" | "новое" => Some("new_radio"),
        "комсомольская правда" | "радио комсомольская правда" | "кп" => Some("komsomolskaya_pravda"),
        "серебряный дождь" => Some("silver_rain"),
        "радио звезда" | "звезда" => Some("zvezda"),
        "орфей" | "радио орфей" => Some("orpheus"),
        "культура" | "радио культура" => Some("kultura"),
        "радио россии" | "россия" => Some("radio_russia"),
        "мир" | "радио мир" => Some("radio_mir"),
        "шоколад" | "радио шоколад" | "кавер радио шоколад" => Some("chocolate"),
        "русский рок" | "радио русский рок" => Some("rusrock"),
        "русский хит" | "радио русский хит" => Some("ruhit"),
        "первое спортивное" | "спорт фм" => Some("first_sportive"),
        _ => None,
    }
}

fn radio_name_score(query: &str, title: &str) -> i32 {
    let q = normalize_radio_name(query);
    let t = normalize_radio_name(title);
    if q.is_empty() || t.is_empty() {
        return -100;
    }
    let q_core = q.strip_prefix("радио ").unwrap_or(&q).trim();
    let t_core = t.strip_prefix("радио ").unwrap_or(&t).trim();
    let mut score = 0;
    if t == q || t_core == q_core {
        score += 140;
    } else if t.starts_with(&q) || (!q_core.is_empty() && t_core.starts_with(q_core)) {
        score += 95;
    } else if t.contains(&q) || (!q_core.is_empty() && q_core.len() >= 3 && t.contains(q_core)) {
        score += 70;
    }
    let q_tokens: Vec<&str> = q.split_whitespace().filter(|w| *w != "радио").collect();
    let t_tokens: Vec<&str> = t.split_whitespace().collect();
    let matched = q_tokens.iter().filter(|tok| t_tokens.contains(tok)).count();
    score += (matched as i32) * 28;
    if !q_tokens.is_empty() && matched == q_tokens.len() {
        score += 35;
    }

    // Phonetic Cyrillic -> Latin fallback comparison
    let q_lat = to_phonetic_latin(q_core);
    let t_lat = to_phonetic_latin(t_core);
    if !q_lat.is_empty() && !t_lat.is_empty() {
        if t_lat == q_lat {
            score = score.max(135);
        } else if t_lat.starts_with(&q_lat) {
            score = score.max(92);
        } else {
            let ql_toks: Vec<&str> = q_lat.split_whitespace().filter(|w| *w != "radio").collect();
            let tl_toks: Vec<&str> = t_lat.split_whitespace().collect();
            let lat_m = ql_toks.iter().filter(|tok| tl_toks.contains(tok)).count();
            if lat_m > 0 {
                let lat_score = (lat_m as i32) * 30 + if lat_m == ql_toks.len() { 45 } else { 0 };
                score = score.max(lat_score);
            }
        }
    }
    if t.contains("18+") {
        score -= 60;
    }
    score
}

fn score_fm_station(query: &str, station: &YandexFmStation) -> i32 {
    let mut best = radio_name_score(query, &station.title);
    let id_as_words = station.radio_id.replace(['_', '-'], " ");
    best = best.max(radio_name_score(query, &id_as_words));
    if let Some(ref freq) = station.frequency {
        let q_freq = query.replace(" и ", ".").replace(',', ".").replace(' ', "");
        if q_freq == *freq || query.contains(freq) {
            best = best.max(130);
        }
    }
    if station.radio_id.starts_with("gta-") {
        best -= 15;
    }
    best
}

fn yandex_api_client() -> Option<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .user_agent("Yandex-Music-API")
        .build()
        .ok()
}

async fn ensure_yandex_radio_catalog(token: &str) -> YandexRadioCatalog {
    let cache = YANDEX_RADIO_CACHE.get_or_init(|| tokio::sync::Mutex::new(YandexRadioCatalog::default()));
    {
        let guard = cache.lock().await;
        if !guard.fm.is_empty() && now_ms().saturating_sub(guard.fetched_at_ms) < 6 * 3600 * 1000 {
            return guard.clone();
        }
    }

    let Some(client) = yandex_api_client() else {
        return cache.lock().await.clone();
    };
    let auth = format!("OAuth {token}");
    let fm_fut = client
        .get("https://api.music.yandex.net/radio-stream/available/list")
        .header("Authorization", &auth)
        .send();
    let rotor_fut = client
        .get("https://api.music.yandex.net/rotor/stations/list?language=ru")
        .header("Authorization", &auth)
        .send();
    let (fm_res, rotor_res) = tokio::join!(fm_fut, rotor_fut);

    let mut fm_list = Vec::new();
    if let Ok(resp) = fm_res {
        if resp.status().is_success() {
            if let Ok(json) = resp.json::<Value>().await {
                if let Some(arr) = json.get("result").and_then(Value::as_array) {
                    for item in arr {
                        let available = item.get("available").and_then(Value::as_bool).unwrap_or(true);
                        let active = item.get("active").and_then(Value::as_bool).unwrap_or(true);
                        if !available || !active {
                            continue;
                        }
                        let radio_id = item.get("radioId").and_then(Value::as_str).unwrap_or("").trim();
                        let title = item.get("title").and_then(Value::as_str).unwrap_or("").trim();
                        if radio_id.is_empty() || title.is_empty() {
                            continue;
                        }
                        let frequency = item.get("frequency").and_then(Value::as_str).map(str::to_string);
                        let stream_url = item
                            .get("streamUrl")
                            .and_then(Value::as_str)
                            .filter(|u| (u.starts_with("http://") || u.starts_with("https://")) && !u.contains("/url?streamUuid="))
                            .map(str::to_string);
                        fm_list.push(YandexFmStation {
                            radio_id: radio_id.to_string(),
                            title: title.to_string(),
                            frequency,
                            stream_url,
                        });
                    }
                }
            }
        }
    }

    let mut rotor_list = Vec::new();
    if let Ok(resp) = rotor_res {
        if resp.status().is_success() {
            if let Ok(json) = resp.json::<Value>().await {
                if let Some(arr) = json.get("result").and_then(Value::as_array) {
                    for entry in arr {
                        let st = entry.get("station").unwrap_or(entry);
                        let typ = st.pointer("/id/type").and_then(Value::as_str).unwrap_or("").trim();
                        let tag = st.pointer("/id/tag").and_then(Value::as_str).unwrap_or("").trim();
                        let title = st.get("name").and_then(Value::as_str).unwrap_or("").trim();
                        if typ.is_empty() || tag.is_empty() || title.is_empty() {
                            continue;
                        }
                        rotor_list.push(YandexRotorStation {
                            seed: format!("{typ}:{tag}"),
                            title: title.to_string(),
                        });
                    }
                }
            }
        }
    }

    let mut guard = cache.lock().await;
    if !fm_list.is_empty() || !rotor_list.is_empty() {
        if !fm_list.is_empty() {
            guard.fm = fm_list;
        }
        if !rotor_list.is_empty() {
            guard.rotor = rotor_list;
        }
        guard.fetched_at_ms = now_ms();
        println!(
            "[Radio] Загружен каталог Яндекса: {} FM-станций, {} Rotor-волн.",
            guard.fm.len(),
            guard.rotor.len()
        );
    }
    guard.clone()
}

async fn warm_yandex_radio_catalog(token: &str) {
    let _ = ensure_yandex_radio_catalog(token).await;
}

async fn fetch_yandex_fm_stream_url(token: &str, radio_id: &str, fallback: Option<&str>) -> Option<String> {
    if let Some(client) = yandex_api_client() {
        let endpoint = format!("https://api.music.yandex.net/radio-stream/{radio_id}");
        if let Ok(resp) = client
            .get(&endpoint)
            .header("Authorization", format!("OAuth {token}"))
            .send()
            .await
        {
            if resp.status().is_success() {
                if let Ok(json) = resp.json::<Value>().await {
                    if let Some(url) = json
                        .pointer("/result/streamUrl")
                        .and_then(Value::as_str)
                        .filter(|u| (u.starts_with("http://") || u.starts_with("https://")) && !u.contains("/url?streamUuid="))
                    {
                        return Some(url.to_string());
                    }
                }
            }
        }
    }
    fallback
        .filter(|u| (u.starts_with("http://") || u.starts_with("https://")) && !u.contains("/url?streamUuid="))
        .map(str::to_string)
}

fn find_best_fm_match<'a>(fm: &'a [YandexFmStation], query: &str) -> Option<(i32, &'a YandexFmStation)> {
    let norm = normalize_radio_name(query);
    if let Some(alias_id) = yandex_fm_alias_id(&norm).or_else(|| {
        norm.strip_prefix("радио ").and_then(yandex_fm_alias_id)
    }) {
        if let Some(found) = fm.iter().find(|s| s.radio_id == alias_id) {
            return Some((200, found));
        }
    }
    fm.iter()
        .map(|s| (score_fm_station(query, s), s))
        .max_by_key(|(sc, _)| *sc)
        .filter(|(sc, _)| *sc > 0)
}

fn match_rotor_station<'a>(rotor: &'a [YandexRotorStation], query: &str) -> Option<(i32, &'a YandexRotorStation)> {
    let q = normalize_radio_name(query);
    let q_clean = q.strip_prefix("радио ").or_else(|| q.strip_prefix("волна ")).unwrap_or(&q).trim();
    if q_clean.is_empty() {
        return None;
    }
    let query_variant = match q_clean {
        "90" | "90е" | "девяностые" | "девяностых" => "1990-е",
        "80" | "80е" | "восьмидесятые" | "восьмидесятых" => "1980-е",
        "2000" | "2000е" | "нулевые" | "нулевых" => "2000-е",
        _ => q_clean,
    };
    rotor
        .iter()
        .map(|s| {
            let mut sc = radio_name_score(query_variant, &s.title);
            if s.seed == "user:onyourwave" {
                sc -= 20;
            }
            (sc, s)
        })
        .max_by_key(|(sc, _)| *sc)
        .filter(|(sc, _)| *sc >= 65)
}

fn start_radio_stream(radio_id: Option<&str>, title: &str, stream: &str) -> bool {
    println!("[Radio] Запуск станции: {title}");

    stop_radio();
    send_music_cmd("stop");

    let mut dec_cmd = Command::new("/usr/bin/capsula-audio");
    dec_cmd
        .args(["--gain", "0", "--fade-in", "800", stream])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut decoder = match dec_cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("[Radio] Не удалось запустить capsula-audio: {e}");
            return false;
        }
    };
    let dec_pid = decoder.id();
    let dec_out = match decoder.stdout.take() {
        Some(o) => o,
        None => {
            let _ = decoder.kill();
            let _ = decoder.wait();
            return false;
        }
    };

    let mut play_cmd = Command::new("/usr/bin/paplay");
    play_cmd
        .args([
            "--raw",
            "--format=s16le",
            "--rate=44100",
            "--channels=2",
            "--device=master",
            "--client-name=capsula-radio",
            "--latency-msec=80",
            "--volume=65536",
        ])
        .stdin(dec_out)
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if let Some(sock) = find_pulse_socket() {
        play_cmd.env("PULSE_SERVER", format!("unix:{sock}"));
    }
    let mut player = match play_cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("[Radio] Не удалось запустить paplay для радио: {e}");
            let _ = decoder.kill();
            let _ = decoder.wait();
            return false;
        }
    };
    let play_pid = player.id();

    if let Ok(mut guard) = RADIO_PIDS.lock() {
        *guard = Some((dec_pid, play_pid));
    }
    let rid = radio_id.unwrap_or("custom").to_string();
    if let Ok(mut info) = RADIO_INFO.lock() {
        *info = Some(ActiveRadioInfo {
            radio_id: rid.clone(),
            title: title.to_string(),
        });
    }
    if let Some(actual_id) = radio_id {
        if let Ok(mut last) = LAST_FM_ID.lock() {
            *last = Some(actual_id.to_string());
        }
    }
    RADIO_ACTIVE.store(true, Ordering::SeqCst);

    std::thread::spawn(move || {
        let _ = player.wait();
        let _ = decoder.kill();
        let _ = decoder.wait();
        if let Ok(mut guard) = RADIO_PIDS.lock() {
            if *guard == Some((dec_pid, play_pid)) {
                *guard = None;
                RADIO_ACTIVE.store(false, Ordering::SeqCst);
                MUSIC_PLAYING.store(false, Ordering::SeqCst);
                if let Ok(mut info) = RADIO_INFO.lock() {
                    *info = None;
                }
            }
        }
    });
    true
}

#[derive(Debug)]
enum RadioStartOutcome {
    Fm { title: String, reply: Option<String> },
    Rotor { title: String },
    External { title: String },
    NotFound,
}

async fn resolve_radio_browser_fallback(name: &str) -> Option<(String, String)> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(6))
        .build()
        .ok()?;
    let endpoints = [
        "https://de1.api.radio-browser.info/json/stations/search",
        "https://all.api.radio-browser.info/json/stations/search",
    ];
    let mut response = None;
    for url in endpoints {
        let request = client.get(url).query(&[
            ("name", name),
            ("hidebroken", "true"),
            ("order", "clickcount"),
            ("reverse", "true"),
            ("limit", "10"),
        ]);
        match request.send().await {
            Ok(r) if r.status().is_success() => {
                response = Some(r);
                break;
            }
            Ok(r) if r.status().is_server_error() => {}
            _ => return None,
        }
    }
    let value: Value = response?.json().await.ok()?;
    let items = value.as_array()?;
    let mut best: Option<(i32, u64, String, String)> = None;
    for item in items {
        let stream = item
            .get("url_resolved")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .or_else(|| item.get("url").and_then(Value::as_str))
            .unwrap_or("");
        if !stream.starts_with("http://") && !stream.starts_with("https://") {
            continue;
        }
        let title = item.get("name").and_then(Value::as_str).unwrap_or(name).to_string();
        let score = radio_name_score(name, &title);
        if score < 60 {
            continue;
        }
        let bitrate = item.get("bitrate").and_then(Value::as_u64).unwrap_or(0);
        let cand = (score, bitrate, title, stream.to_string());
        if best.as_ref().map_or(true, |b| (cand.0, cand.1) > (b.0, b.1)) {
            best = Some(cand);
        }
    }
    best.map(|(_, _, t, s)| (t, s))
}

async fn start_yandex_fm_by_id(token: &str, catalog: &YandexRadioCatalog, radio_id: &str, reply: Option<String>) -> RadioStartOutcome {
    let station_opt = catalog.fm.iter().find(|s| s.radio_id == radio_id);
    let title = station_opt.map(|s| s.title.clone()).unwrap_or_else(|| radio_id.to_string());
    let fallback_url = station_opt.and_then(|s| s.stream_url.as_deref());
    if let Some(stream) = fetch_yandex_fm_stream_url(token, radio_id, fallback_url).await {
        if start_radio_stream(Some(radio_id), &title, &stream) {
            return RadioStartOutcome::Fm { title, reply };
        }
    }
    RadioStartOutcome::NotFound
}

async fn play_named_radio_yandex(query: &str, uniproxy: &UniproxySession) -> RadioStartOutcome {
    let catalog = ensure_yandex_radio_catalog(&uniproxy.token).await;

    // 1. High-confidence match in local 311 Yandex FM catalog (including colloquial aliases & frequencies)
    let best_fm = find_best_fm_match(&catalog.fm, query);
    if let Some((score, station)) = best_fm {
        if score >= 100 {
            let res = start_yandex_fm_by_id(&uniproxy.token, &catalog, &station.radio_id, None).await;
            if !matches!(res, RadioStartOutcome::NotFound) {
                return res;
            }
        }
    }

    // 2. Ask Yandex Alice (ru.yandex.searchplugin) to resolve natural radio station query
    let sp_query = if query.to_lowercase().contains("радио") {
        format!("включи {query}")
    } else {
        format!("включи радио {query}")
    };
    if let Some((Some(slug), alice_reply)) = uniproxy.resolve_radio_via_alice(&sp_query).await {
        println!("[Radio] Алиса сопоставила «{query}» -> fm/{slug}");
        let res = start_yandex_fm_by_id(&uniproxy.token, &catalog, &slug, alice_reply).await;
        if !matches!(res, RadioStartOutcome::NotFound) {
            return res;
        }
    }

    // 3. Fuzzy Yandex FM catalog match
    if let Some((score, station)) = best_fm {
        if score >= 55 {
            let res = start_yandex_fm_by_id(&uniproxy.token, &catalog, &station.radio_id, None).await;
            if !matches!(res, RadioStartOutcome::NotFound) {
                return res;
            }
        }
    }

    // 4. Yandex Music Rotor stations (~700 thematic/epoch/genre streams via capsula-yandex)
    if let Some((_, rotor)) = match_rotor_station(&catalog.rotor, query) {
        println!("[Radio] Запуск Rotor-волны «{}» ({})", rotor.title, rotor.seed);
        start_yandex_music(&format!("wave:{}", rotor.seed));
        return RadioStartOutcome::Rotor { title: rotor.title.clone() };
    }

    // 5. Fallback to external directory if not in Yandex Radio
    if let Some((title, stream)) = resolve_radio_browser_fallback(query).await {
        if start_radio_stream(None, &title, &stream) {
            return RadioStartOutcome::External { title };
        }
    }

    RadioStartOutcome::NotFound
}

async fn play_default_yandex_radio(uniproxy: &UniproxySession) -> RadioStartOutcome {
    let catalog = ensure_yandex_radio_catalog(&uniproxy.token).await;
    if let Some(last_id) = LAST_FM_ID.lock().ok().and_then(|g| g.clone()) {
        let res = start_yandex_fm_by_id(&uniproxy.token, &catalog, &last_id, None).await;
        if !matches!(res, RadioStartOutcome::NotFound) {
            return res;
        }
    }
    let popular = ["europa_plus", "rusradio", "energy", "mayak", "radio_dacha", "radiovanya"];
    for pid in popular {
        if catalog.fm.iter().any(|s| s.radio_id == pid) {
            let res = start_yandex_fm_by_id(&uniproxy.token, &catalog, pid, None).await;
            if !matches!(res, RadioStartOutcome::NotFound) {
                return res;
            }
        }
    }
    if let Some(first) = catalog.fm.iter().find(|s| !s.radio_id.starts_with("gta-")) {
        let res = start_yandex_fm_by_id(&uniproxy.token, &catalog, &first.radio_id, None).await;
        if !matches!(res, RadioStartOutcome::NotFound) {
            return res;
        }
    }
    RadioStartOutcome::NotFound
}

async fn step_radio_station(delta: isize, uniproxy: &UniproxySession) -> Option<String> {
    let catalog = ensure_yandex_radio_catalog(&uniproxy.token).await;
    let priority = [
        "europa_plus", "rusradio", "energy", "veseloeradio", "love_radio", "like_fm",
        "radio_dacha", "radiovanya", "dorognoe_radio", "record", "nashe", "detskoe",
        "chanson", "retro_fm", "hit_fm", "maximum", "mayak", "jazz", "business_fm",
        "silver_rain", "avtoradio", "new_radio", "monte_carlo", "komsomolskaya_pravda",
    ];
    let mut ordered: Vec<&YandexFmStation> = Vec::with_capacity(catalog.fm.len());
    for pid in priority {
        if let Some(st) = catalog.fm.iter().find(|s| s.radio_id == pid) {
            ordered.push(st);
        }
    }
    for st in &catalog.fm {
        if !st.radio_id.starts_with("gta-") && !priority.contains(&st.radio_id.as_str()) {
            ordered.push(st);
        }
    }
    if ordered.is_empty() {
        return None;
    }
    let cur_id = RADIO_INFO.lock().ok().and_then(|g| g.as_ref().map(|r| r.radio_id.clone()));
    let cur_idx = cur_id.as_deref().and_then(|cid| ordered.iter().position(|s| s.radio_id == cid)).unwrap_or(0);
    let len = ordered.len() as isize;
    let next_idx = ((cur_idx as isize + delta).rem_euclid(len)) as usize;
    let target = ordered[next_idx];
    if let Some(stream) = fetch_yandex_fm_stream_url(&uniproxy.token, &target.radio_id, target.stream_url.as_deref()).await {
        if start_radio_stream(Some(&target.radio_id), &target.title, &stream) {
            return Some(target.title.clone());
        }
    }
    None
}

enum CurrentMediaInfo {
    Radio { radio_id: String, title: String },
    Track { title: String, artist: String, track_id: String, paused: bool },
}

fn read_current_media() -> Option<CurrentMediaInfo> {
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

fn build_device_state() -> Value {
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

fn is_strong_fm_candidate(catalog: &YandexRadioCatalog, query: &str) -> bool {
    let norm = normalize_radio_name(query);
    if norm.is_empty() {
        return false;
    }
    if yandex_fm_alias_id(&norm).is_some() {
        return true;
    }
    if norm.ends_with(" фм")
        || norm.ends_with(" fm")
        || norm.ends_with(" ф м")
        || norm.ends_with(" эф эм")
        || norm.ends_with(" эфэм")
        || norm.contains("радио")
    {
        return find_best_fm_match(&catalog.fm, query).is_some_and(|(sc, _)| sc >= 80);
    }
    find_best_fm_match(&catalog.fm, query).is_some_and(|(sc, _)| sc >= 135)
}

fn find_music_sink_input_ids(sock: &str) -> Option<Vec<u32>> {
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

fn apply_music_sink_input_volumes(sock: &str, ids: &[u32], volume: u32) {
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
static MUSIC_STREAM_VOLUME: AtomicU32 = AtomicU32::new(65536);
const MUSIC_VOLUME_NORMAL: u32 = 65536; // 100% (0 dB)
const MUSIC_VOLUME_LISTEN: u32 = 14000; // ~21% (~-40 dB в кубической шкале PulseAudio) — сильно приглушает свою музыку на время команды
const MUSIC_PLAYING_FLAG: &str = "/tmp/alice_music_playing";

fn spawn_music_volume_applier() {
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

fn duck_music() {
    // При активном захвате команды мягко приглушаем музыку, не заглушая в ноль.
    MUSIC_STREAM_VOLUME.store(MUSIC_VOLUME_LISTEN, Ordering::SeqCst);
}

fn unduck_music() {
    // Restore full stream volume after command/speech.
    MUSIC_STREAM_VOLUME.store(MUSIC_VOLUME_NORMAL, Ordering::SeqCst);
}

// ---------------------------------------------------------------------------
// 6. Uniproxy Client (Independent Sessions for 100% Reliability)
// ---------------------------------------------------------------------------
#[derive(Clone)]
struct UniproxySession {
    token: String,
    device_uuid: String,
}

struct VinsStreamResult {
    reply: String,
    duration: Duration,
    played_so_far: Duration,
    has_music: bool,
    has_pause: bool,
    track_id: Option<String>,
    allow_followup: bool,
}

impl UniproxySession {
    fn new(token: String) -> Self {
        let device_uuid = get_or_create_device_uuid();
        Self { token, device_uuid }
    }

    async fn connect_and_sync(&self) -> Result<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>> {
        let (mut ws, _) = connect_async(UNIPROXY_URL).await
            .context("Не удалось подключиться к Uniproxy")?;

        let sync_msg = json!({
            "event": {
                "header": {
                    "namespace": "System",
                    "name": "SynchronizeState",
                    "messageId": uuid_v4()
                },
                "payload": {
                    "uuid": self.device_uuid,
                    "lang": "ru-RU",
                    "voice": "shitova.us",
                    "format": "audio/x-pcm;bit=16;rate=48000",
                    "clientTime": iso_now(),
                    "timezone": "Europe/Moscow",
                    "auth_token": self.token
                }
            }
        });

        ws.send(Message::Text(sync_msg.to_string().into())).await?;
        // Ждём SynchronizeStateResponse: если начать Recognize раньше,
        // сервер отвечает пустыми Result (проверено).
        let _ = tokio::time::timeout(Duration::from_millis(2000), ws.next()).await;
        Ok(ws)
    }

    async fn recognize_pcm_stream(
        &self,
        audio_chunks: &[Vec<u8>],
        pre_ws: Option<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>>,
    ) -> Result<String> {
        let used_pre_ws = pre_ws.is_some();
        let (first_text, first_results, first_err) = match self.recognize_pcm_once(audio_chunks, pre_ws).await {
            Ok((t, cnt)) => (t, cnt, None),
            Err(e) => (String::new(), 0, Some(e)),
        };
        if !first_text.is_empty() {
            return Ok(first_text);
        }
        // Retry once on a fresh WebSocket if the pre-warmed socket went stale during a long utterance
        // or returned an empty recognition on valid speech audio (>= 25 chunks = 0.5s).
        if used_pre_ws && (first_err.is_some() || first_results == 0 || audio_chunks.len() >= 25) {
            if let Some(ref e) = first_err {
                eprintln!("[ASR] Повтор на свежем соединении после ошибки pre-warm: {e}");
            } else {
                eprintln!("[ASR] Повтор на свежем соединении (пусто, директив: {first_results})...");
            }
            return self.recognize_pcm_once(audio_chunks, None).await.map(|(t, _)| t);
        }
        if let Some(e) = first_err {
            return Err(e);
        }
        Ok(first_text)
    }

    async fn recognize_pcm_once(
        &self,
        audio_chunks: &[Vec<u8>],
        pre_ws: Option<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>>,
    ) -> Result<(String, usize)> {
        let mut ws = match pre_ws {
            Some(w) => w,
            None => self.connect_and_sync().await?,
        };
        let msg_id = uuid_v4();
        let stream_id = 1u32;

        let asr_req = json!({
            "event": {
                "header": {
                    "namespace": "ASR",
                    "name": "Recognize",
                    "messageId": msg_id,
                    "streamId": stream_id
                },
                "payload": {
                    "lang": "ru-RU",
                    "topic": "dialog-general",
                    "format": "audio/x-pcm;bit=16;rate=16000",
                    "punctuation": false
                }
            }
        });

        ws.send(Message::Text(asr_req.to_string().into())).await?;

        // Group 20ms chunks into 100ms packets (3200 bytes) and burst immediately
        let mut combined_buf = Vec::with_capacity(3200);
        for chunk in audio_chunks {
            combined_buf.extend_from_slice(chunk);
            if combined_buf.len() >= 3200 {
                let mut packet = Vec::with_capacity(4 + combined_buf.len());
                packet.extend_from_slice(&stream_id.to_be_bytes());
                packet.extend_from_slice(&combined_buf);
                ws.send(Message::Binary(packet.into())).await?;
                combined_buf.clear();
            }
        }
        if !combined_buf.is_empty() {
            let mut packet = Vec::with_capacity(4 + combined_buf.len());
            packet.extend_from_slice(&stream_id.to_be_bytes());
            packet.extend_from_slice(&combined_buf);
            ws.send(Message::Binary(packet.into())).await?;
        }

        // Send brief 80ms trailing silence padding (buffer already ends with 1.2s tail)
        let silence = vec![0u8; (SAMPLE_RATE_REC as usize) * 2 * 8 / 100];
        let mut packet = Vec::with_capacity(4 + silence.len());
        packet.extend_from_slice(&stream_id.to_be_bytes());
        packet.extend_from_slice(&silence);
        let _ = ws.send(Message::Binary(packet.into())).await;

        // CloseStream
        let close_req = json!({
            "event": {
                "header": {
                    "namespace": "StreamControl",
                    "name": "CloseStream",
                    "messageId": uuid_v4()
                },
                "payload": {
                    "streamId": stream_id
                }
            }
        });
        let _ = ws.send(Message::Text(close_req.to_string().into())).await;

        // Wait for final result
        let mut final_text = String::new();
        let mut result_count = 0usize;
        let deadline = Instant::now() + Duration::from_millis(3500);

        while Instant::now() < deadline {
            let wait_dur = if final_text.is_empty() { Duration::from_millis(1400) } else { Duration::from_millis(250) };
            match tokio::time::timeout(wait_dur, ws.next()).await {
                Ok(Some(Ok(Message::Text(txt)))) => {
                    if let Ok(v) = serde_json::from_str::<Value>(txt.as_str()) {
                        if v.pointer("/directive/header/name").and_then(|n| n.as_str()) == Some("Result") {
                            result_count += 1;
                            if let Some(recs) = v.pointer("/directive/payload/recognition").and_then(|r| r.as_array()) {
                                for r in recs {
                                    if let Some(norm) = r.get("normalized").and_then(|n| n.as_str()) {
                                        if !norm.is_empty() {
                                            final_text = norm.to_string();
                                            break;
                                        }
                                    }
                                    if let Some(words) = r.get("words").and_then(|w| w.as_array()) {
                                        let vals: Vec<String> = words.iter()
                                            .filter_map(|w| w.get("value").and_then(|v| v.as_str()).map(|s| s.to_string()))
                                            .collect();
                                        if !vals.is_empty() {
                                            final_text = vals.join(" ");
                                            break;
                                        }
                                    }
                                }
                            }
                            if v.pointer("/directive/payload/endOfUtt").and_then(|e| e.as_bool()) == Some(true) {
                                if !final_text.is_empty() {
                                    break;
                                }
                            }
                        }
                        if v.pointer("/streamcontrol/action").and_then(|a| a.as_i64()) == Some(0) {
                            break;
                        }
                    }
                }
                Ok(Some(Ok(_))) => {}
                Ok(Some(Err(e))) => {
                    eprintln!("[ASR Error in stream]: {e}");
                    break;
                }
                Ok(None) => break,
                Err(_) => {
                    if !final_text.is_empty() {
                        break;
                    }
                }
            }
        }

        let _ = ws.close(None).await;
        if final_text.is_empty() {
            eprintln!("[ASR] Пустой результат (Result-директив получено: {result_count})");
        }
        Ok((final_text, result_count))
    }

    fn build_tts_generate_req(&self, text: &str, msg_id: &str) -> Value {
        let whisper_on = is_whisper_tts();
        if whisper_on {
            set_whisper_dim(Duration::from_secs(7));
        }
        // Uniproxy TTS ignores "emotion":"whisper" on shitova.us; <speaker is_whisper="true">
        // triggers genuine neural whisper synthesis.
        let tts_text = if whisper_on && !text.contains("<speaker") {
            format!("<speaker is_whisper=\"true\">{text}")
        } else {
            text.to_string()
        };
        json!({
            "event": {
                "header": {
                    "namespace": "TTS",
                    "name": "Generate",
                    "messageId": msg_id
                },
                "payload": {
                    "voice": "shitova.us",
                    "lang": "ru-RU",
                    "format": "audio/x-pcm;bit=16;rate=48000",
                    "emotion": "neutral",
                    "quality": "Normal",
                    "text": tts_text,
                    "auth_token": self.token
                }
            }
        })
    }

    /// Полный конвейер «вопрос → Vins → TTS» в ОДНОМ WebSocket-соединении.
    /// Аудио отдаётся потоком в `audio_tx` по мере прихода: воспроизведение
    /// начинается на первом чанке, не дожидаясь конца синтеза.
    async fn ask_vins_and_stream(
        &self,
        text: &str,
        audio_tx: Option<std::sync::mpsc::Sender<Vec<u8>>>,
        mut pre_ws: Option<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>>,
        is_followup: bool,
    ) -> Result<VinsStreamResult> {
        let mut ws = match pre_ws.take() {
            Some(w) => w,
            None => self.connect_and_sync().await?,
        };
        let t_vins_start = Instant::now();
        let whisper = is_whisper_tts();
        let mut vins_resp_at: Option<Instant> = None;
        let mut tts_sent_at: Option<Instant> = None;
        let mut first_audio_at: Option<Instant> = None;
        let mut last_audio_at: Option<Instant> = None;
        let mut odd_byte_carry: Option<u8> = None;

        // 1. Send Vins TextInput
        let vins_msg_id = uuid_v4();
        let vins_payload = json!({
            "request": {
                "voice_session": true,
                "reset_session": !is_followup,
                "event": {
                    "type": "text_input",
                    "text": text
                },
                "additional_options": {
                    "oauth_token": self.token
                },
                // device_state нужен Vins, чтобы отвечать как станция
                // (иначе часть вопросов уходит в общий шаблон).
                "device_state": build_device_state()
            },
            "application": {
                "app_id": "ru.yandex.quasar.mini2",
                "app_version": "2.0",
                "os_version": "Linux",
                "platform": "linux",
                "uuid": self.device_uuid,
                "lang": "ru-RU",
                "client_time": iso_now(),
                "timezone": "Europe/Moscow",
                "timestamp": epoch_secs().to_string()
            }
        });

        ws.send(Message::Text(json!({
            "event": {
                "header": {
                    "namespace": "Vins",
                    "name": "TextInput",
                    "messageId": vins_msg_id
                },
                "payload": vins_payload
            }
        }).to_string().into())).await?;

        // 2. Ждём VinsResponse и поток TTS (принимаем ТОЛЬКО подтверждённый 48kHz PCM!)
        let mut reply_text = String::new();
        let mut vr_speech_text = String::new();
        let mut replaced_reply = false;
        let mut has_music = false;
        let mut has_pause = false;
        let mut has_timer_dir = false;
        let mut vins_should_listen = false;
        let mut detected_temp = false;
        let mut track_id: Option<String> = None;
        let mut total_pcm = 0usize;
        let mut tts_requested = false;
        let mut custom_tts_msg_id: Option<String> = None;
        let mut active_pcm_sid: Option<u32> = None;
        let mut auto_speak_sid: Option<(u32, bool)> = None;
        let mut got_audio = false;
        // Генеративные ответы (YandexGPT) формируются до 9 с, затем до 15 с на поток TTS.
        let mut deadline = Instant::now() + Duration::from_millis(9000);

        while Instant::now() < deadline {
            // Если VinsResponse уже пришёл, а авто-TTS от Vins в PCM не стартовал за 450 мс,
            // запрашиваем TTS.Generate явно (иначе остаёмся без озвучки).
            if vins_resp_at.is_some()
                && !tts_requested
                && active_pcm_sid.is_none()
                && vins_resp_at.unwrap().elapsed() >= Duration::from_millis(450)
            {
                let msg_id = uuid_v4();
                let tts_req = self.build_tts_generate_req(&reply_text, &msg_id);
                ws.send(Message::Text(tts_req.to_string().into())).await?;
                custom_tts_msg_id = Some(msg_id);
                tts_requested = true;
                tts_sent_at = Some(Instant::now());
                deadline = Instant::now() + Duration::from_millis(15000);
            }

            if (tts_requested || active_pcm_sid.is_some()) && got_audio {
                if let Some(ts) = last_audio_at {
                    if ts.elapsed() > Duration::from_millis(1200) {
                        break;
                    }
                }
            }
            if tts_requested && !got_audio {
                if let Some(ts) = tts_sent_at {
                    if ts.elapsed() > Duration::from_millis(4500) {
                        eprintln!("[Latency] TTS timeout: нет аудио за 4500 мс");
                        break;
                    }
                }
            }
            let step_timeout = if tts_requested || active_pcm_sid.is_some() {
                Duration::from_millis(400)
            } else if vins_resp_at.is_some() {
                Duration::from_millis(150)
            } else {
                Duration::from_millis(1200)
            };

            match tokio::time::timeout(step_timeout, ws.next()).await {
                Ok(Some(Ok(Message::Text(txt)))) => {
                    if let Ok(v) = serde_json::from_str::<Value>(txt.as_str()) {
                        let dns = v.pointer("/directive/header/namespace").and_then(|n| n.as_str()).unwrap_or("");
                        let dname = v.pointer("/directive/header/name").and_then(|n| n.as_str()).unwrap_or("");

                        if dns == "Vins" && dname == "VinsResponse" && vins_resp_at.is_none() {
                            let pl = v.pointer("/directive/payload");
                            let resp = pl.and_then(|p| p.get("response"));
                            vins_should_listen = pl
                                .and_then(|p| p.pointer("/voice_response/should_listen"))
                                .and_then(Value::as_bool)
                                .unwrap_or(false);
                            vr_speech_text = pl
                                .and_then(|p| p.pointer("/voice_response/output_speech/text"))
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();
                            if let Some(cards) = resp.and_then(|r| r.get("cards")).and_then(|c| c.as_array()) {
                                for card in cards {
                                    if let Some(t) = card.get("text").and_then(|s| s.as_str()) {
                                        reply_text = t.to_string();
                                        break;
                                    }
                                }
                            }
                            if reply_text.is_empty() {
                                if let Some(t) = resp.and_then(|r| r.pointer("/card/text")).and_then(|s| s.as_str()) {
                                    reply_text = t.to_string();
                                }
                            }
                            if reply_text.is_empty() && !vr_speech_text.is_empty() {
                                reply_text = vr_speech_text.clone();
                            }
                            if let Some(dirs) = resp.and_then(|r| r.get("directives")).and_then(|d| d.as_array()) {
                                for dir_item in dirs {
                                    let dn = dir_item.get("name").and_then(|n| n.as_str()).unwrap_or("");
                                    let dp = dir_item.get("payload");
                                    if dn == "music_play" || dn == "radio_play" {
                                        has_music = true;
                                        track_id = dp.and_then(|p| p.get("first_track_id")).and_then(|id| id.as_str()).map(|s| s.to_string());
                                    } else if dn == "player_pause" || dn == "player_stop" {
                                        has_pause = true;
                                    } else if matches!(dn, "set_timer" | "set_alarm" | "timer_stop" | "alarm_stop") {
                                        has_timer_dir = true;
                                    }
                                }
                            }

                            if reply_text.is_empty() {
                                reply_text = next_vins_fallback_reply().to_string();
                                replaced_reply = true;
                            } else {
                                detected_temp = record_weather_temp(text, &reply_text, audio_tx.is_some()).is_some();
                            }
                            // Vins иногда отдаёт служебный отказ вместо ответа.
                            // Не озвучиваем его: используем пул естественных коротких ответов.
                            if reply_text.contains("Не придумала") || reply_text.contains("не придумала") {
                                println!("[Vins] Получен служебный отказ, используем запасную фразу.");
                                reply_text = next_vins_fallback_reply().to_string();
                                replaced_reply = true;
                            }

                            vins_resp_at = Some(Instant::now());
                            deadline = Instant::now() + Duration::from_millis(15000);

                            // Если авто-TTS от Vins пришёл в неподдерживаемом формате или нужен свой текст/шёпот — шлём TTS.Generate.
                            let need_explicit_tts = replaced_reply
                                || whisper
                                || matches!(auto_speak_sid, Some((_, false)));
                            if need_explicit_tts {
                                active_pcm_sid = None;
                                let msg_id = uuid_v4();
                                let tts_req = self.build_tts_generate_req(&reply_text, &msg_id);
                                ws.send(Message::Text(tts_req.to_string().into())).await?;
                                custom_tts_msg_id = Some(msg_id);
                                tts_requested = true;
                                tts_sent_at = Some(Instant::now());
                            } else if let Some((sid, true)) = auto_speak_sid {
                                active_pcm_sid = Some(sid);
                                tts_requested = true;
                                tts_sent_at = vins_resp_at;
                            }
                        } else if dns == "TTS" && dname == "Speak" {
                            let sid = v.pointer("/directive/header/streamId").and_then(|s| s.as_u64()).map(|u| u as u32);
                            let ref_id = v.pointer("/directive/header/refMessageId").and_then(|s| s.as_str()).unwrap_or("");
                            let fmt = v.pointer("/directive/payload/format").and_then(|s| s.as_str()).unwrap_or("");
                            let is_pcm_48k = fmt.contains("audio/x-pcm") && fmt.contains("48000");

                            if let Some(ref want_id) = custom_tts_msg_id {
                                if ref_id == want_id && is_pcm_48k {
                                    active_pcm_sid = sid;
                                }
                            } else if let Some(s) = sid {
                                if !replaced_reply && !whisper && is_pcm_48k {
                                    auto_speak_sid = Some((s, true));
                                    active_pcm_sid = Some(s);
                                    tts_requested = true;
                                    if tts_sent_at.is_none() {
                                        tts_sent_at = Some(vins_resp_at.unwrap_or_else(Instant::now));
                                    }
                                } else {
                                    auto_speak_sid = Some((s, false));
                                    println!("[TTS] Игнорируем поток streamId={s} ({fmt}); ждём 48kHz PCM.");
                                    if vins_resp_at.is_some() && !tts_requested {
                                        let msg_id = uuid_v4();
                                        let tts_req = self.build_tts_generate_req(&reply_text, &msg_id);
                                        ws.send(Message::Text(tts_req.to_string().into())).await?;
                                        custom_tts_msg_id = Some(msg_id);
                                        tts_requested = true;
                                        tts_sent_at = Some(Instant::now());
                                        deadline = Instant::now() + Duration::from_millis(15000);
                                    }
                                }
                            }
                        } else if v.pointer("/streamcontrol/action").and_then(|a| a.as_i64()) == Some(0) {
                            let closed_sid = v.pointer("/streamcontrol/streamId").and_then(|s| s.as_u64()).map(|u| u as u32);
                            if let (Some(cur_sid), Some(csid)) = (active_pcm_sid, closed_sid) {
                                if cur_sid == csid {
                                    println!("[TTS] Сервер завершил аудиопоток (streamId={cur_sid}, получено {total_pcm} байт).");
                                    break;
                                }
                            } else if vins_resp_at.is_none() && !tts_requested {
                                if reply_text.is_empty() {
                                    reply_text = next_vins_fallback_reply().to_string();
                                }
                                let msg_id = uuid_v4();
                                let tts_req = self.build_tts_generate_req(&reply_text, &msg_id);
                                ws.send(Message::Text(tts_req.to_string().into())).await?;
                                custom_tts_msg_id = Some(msg_id);
                                tts_requested = true;
                                tts_sent_at = Some(Instant::now());
                                deadline = Instant::now() + Duration::from_millis(15000);
                            }
                        }
                    }
                }
                Ok(Some(Ok(Message::Binary(bin)))) => {
                    if bin.len() > 4 {
                        let sid = u32::from_be_bytes([bin[0], bin[1], bin[2], bin[3]]);
                        // Жесткий фильтр: отправляем в pacat ТОЛЬКО поток с подтверждённым 48kHz PCM!
                        if Some(sid) != active_pcm_sid {
                            continue;
                        }
                        let mut chunk = Vec::with_capacity(bin.len() - 3);
                        if let Some(prev) = odd_byte_carry.take() {
                            chunk.push(prev);
                        }
                        chunk.extend_from_slice(&bin[4..]);
                        if chunk.len() % 2 != 0 {
                            odd_byte_carry = chunk.pop();
                        }
                        if chunk.is_empty() {
                            continue;
                        }
                        total_pcm += chunk.len();
                        got_audio = true;
                        last_audio_at = Some(Instant::now());
                        if first_audio_at.is_none() {
                            first_audio_at = Some(Instant::now());
                            if audio_tx.is_some() {
                                set_ring("speak");
                            }
                            if let Some(ts) = tts_sent_at {
                                println!("[Latency] TTS first chunk: {} ms (Vins+WS total: {} ms, streamId={sid})",
                                         ts.elapsed().as_millis(), t_vins_start.elapsed().as_millis());
                            }
                        }
                        if let Some(ref tx) = audio_tx {
                            // Не блокируем сетевой цикл на диске/stdin.
                            let _ = tx.send(chunk);
                        }
                    }
                }
                Ok(Some(Ok(_))) => {}
                Ok(Some(Err(e))) => {
                    eprintln!("[Vins+TTS Error in stream]: {e}");
                    break;
                }
                Ok(None) => break,
                Err(_) => {
                    if (tts_requested || active_pcm_sid.is_some()) && got_audio {
                        if let Some(ts) = last_audio_at {
                            if ts.elapsed() > Duration::from_millis(1000) {
                                break;
                            }
                        }
                    }
                }
            }
        }

        let _ = ws.close(None).await;
        if (tts_requested || active_pcm_sid.is_some()) && !got_audio {
            return Err(anyhow::anyhow!("TTS не вернул аудио"));
        }
        if reply_text.is_empty() {
            reply_text = "Я вас слушаю!".to_string();
        }
        let suppress_followup = has_music
            || has_pause
            || has_timer_dir
            || detected_temp
            || is_weather_query(text)
            || is_smart_home_intent(text, &vr_speech_text);
        let allow_followup = vins_should_listen && !suppress_followup;
        println!(
            "[Vins Listen] should_listen={vins_should_listen} suppress={suppress_followup} -> followup={allow_followup}"
        );
        let played_so_far = first_audio_at.map(|t| t.elapsed()).unwrap_or(Duration::ZERO);
        Ok(VinsStreamResult {
            reply: reply_text,
            duration: pcm_duration(total_pcm, SAMPLE_RATE_PLAY),
            played_so_far,
            has_music,
            has_pause,
            track_id,
            allow_followup,
        })
    }

    /// Silent background Vins TextInput query to populate outdoor temperature on the front LED clock.
    async fn fetch_weather_silent(&self) -> Option<i32> {
        tokio::time::timeout(Duration::from_millis(6000), async {
            let mut ws = self.connect_and_sync().await.ok()?;
            let msg_id = uuid_v4();
            let req = json!({
                "event": {
                    "header": {
                        "namespace": "Vins",
                        "name": "TextInput",
                        "messageId": msg_id
                    },
                    "payload": {
                        "request": {
                            "voice_session": false,
                            "reset_session": true,
                            "event": {
                                "type": "text_input",
                                "text": "какая сейчас погода"
                            },
                            "additional_options": {
                                "oauth_token": self.token
                            },
                            "device_state": build_device_state()
                        },
                        "application": {
                            "app_id": "ru.yandex.quasar.mini2",
                            "app_version": "2.0",
                            "os_version": "Linux",
                            "platform": "linux",
                            "uuid": self.device_uuid,
                            "lang": "ru-RU",
                            "client_time": iso_now(),
                            "timezone": "Europe/Moscow",
                            "timestamp": epoch_secs().to_string()
                        }
                    }
                }
            });
            ws.send(Message::Text(req.to_string().into())).await.ok()?;
            let mut found = None;
            while let Ok(Some(Ok(msg))) = tokio::time::timeout(Duration::from_millis(3500), ws.next()).await {
                if let Message::Text(txt) = msg {
                    if let Ok(v) = serde_json::from_str::<Value>(txt.as_str()) {
                        let dname = v.pointer("/directive/header/name").and_then(Value::as_str).unwrap_or("");
                        if dname == "VinsResponse" {
                            let resp = v.pointer("/directive/payload/response");
                            let text = resp
                                .and_then(|r| r.pointer("/card/text"))
                                .or_else(|| resp.and_then(|r| r.pointer("/voice_response/output_speech/text")))
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            found = record_weather_temp("какая сейчас погода", text, false);
                            break;
                        }
                    }
                }
            }
            let _ = ws.close(None).await;
            found
        })
        .await
        .ok()
        .flatten()
    }

    /// Быстрый запрос в Yandex SearchPlugin для распознавания разговорных названий радиостанций
    /// (возвращает slug из open_uri вида http://music.yandex.ru/fm/<slug> и естественную фразу Алисы).
    async fn resolve_radio_via_alice(&self, query_phrase: &str) -> Option<(Option<String>, Option<String>)> {
        let res = tokio::time::timeout(Duration::from_millis(3200), async {
            let mut ws = self.connect_and_sync().await.ok()?;
            let req = json!({
                "event": {
                    "header": {
                        "namespace": "Vins",
                        "name": "TextInput",
                        "messageId": uuid_v4()
                    },
                    "payload": {
                        "request": {
                            "voice_session": true,
                            "event": {
                                "type": "text_input",
                                "text": query_phrase
                            },
                            "additional_options": {
                                "oauth_token": self.token
                            },
                            "device_state": {
                                "sound_level": 5,
                                "sound_max_level": 10,
                                "is_muted": false
                            }
                        },
                        "application": {
                            "app_id": "ru.yandex.searchplugin",
                            "app_version": "24.12",
                            "os_version": "14",
                            "platform": "android",
                            "uuid": self.device_uuid,
                            "lang": "ru-RU",
                            "client_time": iso_now(),
                            "timezone": "Europe/Moscow",
                            "timestamp": epoch_secs().to_string()
                        }
                    }
                }
            });
            ws.send(Message::Text(req.to_string().into())).await.ok()?;
            let mut found: Option<(Option<String>, Option<String>)> = None;
            while let Ok(Some(Ok(msg))) = tokio::time::timeout(Duration::from_millis(1800), ws.next()).await {
                if let Message::Text(txt) = msg {
                    if let Ok(v) = serde_json::from_str::<Value>(txt.as_str()) {
                        let dname = v.pointer("/directive/header/name").and_then(Value::as_str).unwrap_or("");
                        if dname == "VinsResponse" {
                            let resp = v.pointer("/directive/payload/response").unwrap_or(&Value::Null);
                            let card = resp.pointer("/card/text").and_then(Value::as_str).map(str::to_string);
                            let mut fm_slug: Option<String> = None;
                            if let Some(dirs) = resp.get("directives").and_then(Value::as_array) {
                                for d in dirs {
                                    if d.get("name").and_then(Value::as_str) == Some("open_uri") {
                                        let uri = d.pointer("/payload/uri").and_then(Value::as_str).unwrap_or("");
                                        if let Some(rest) = uri
                                            .strip_prefix("https://music.yandex.ru/fm/")
                                            .or_else(|| uri.strip_prefix("http://music.yandex.ru/fm/"))
                                        {
                                            let slug = rest.split(['/', '?', '#']).next().unwrap_or("").trim();
                                            if !slug.is_empty() {
                                                fm_slug = Some(slug.to_string());
                                                break;
                                            }
                                        }
                                    }
                                }
                            }
                            found = Some((fm_slug, card));
                            break;
                        }
                    }
                }
            }
            let _ = ws.close(None).await;
            found
        })
        .await;
        res.ok().flatten()
    }

    async fn stream_tts_pcm(
        &self,
        text: &str,
        pre_ws: Option<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>>,
        audio_tx: Option<std::sync::mpsc::Sender<Vec<u8>>>,
    ) -> Result<(usize, Duration)> {
        let mut candidate_ws = pre_ws;
        for attempt in 0..2 {
            let is_warm = candidate_ws.is_some();
            let mut ws = match candidate_ws.take() {
                Some(w) => w,
                None => self.connect_and_sync().await?,
            };
            let msg_id = uuid_v4();
            let tts_req = self.build_tts_generate_req(text, &msg_id);
            if let Err(e) = ws.send(Message::Text(tts_req.to_string().into())).await {
                if is_warm && attempt == 0 {
                    continue;
                }
                return Err(e.into());
            }

            let mut total_pcm = 0usize;
            let mut active_sid: Option<u32> = None;
            let mut odd_byte_carry: Option<u8> = None;
            let mut first_audio_at: Option<Instant> = None;
            let mut last_audio_at: Option<Instant> = None;
            let deadline = Instant::now() + Duration::from_millis(15000);
            let mut retry_fresh = false;

            while Instant::now() < deadline {
                match tokio::time::timeout(Duration::from_millis(1500), ws.next()).await {
                    Ok(Some(Ok(Message::Binary(bin)))) => {
                        if bin.len() > 4 {
                            let sid = u32::from_be_bytes([bin[0], bin[1], bin[2], bin[3]]);
                            if active_sid.is_some() && Some(sid) != active_sid {
                                continue;
                            }
                            if active_sid.is_none() {
                                // Only play binary audio after confirmed audio/x-pcm Speak directive
                                continue;
                            }
                            let mut chunk = Vec::with_capacity(bin.len() - 3);
                            if let Some(prev) = odd_byte_carry.take() {
                                chunk.push(prev);
                            }
                            chunk.extend_from_slice(&bin[4..]);
                            if chunk.len() % 2 != 0 {
                                odd_byte_carry = chunk.pop();
                            }
                            if chunk.is_empty() {
                                continue;
                            }
                            total_pcm += chunk.len();
                            last_audio_at = Some(Instant::now());
                            if first_audio_at.is_none() {
                                first_audio_at = Some(Instant::now());
                                if audio_tx.is_some() {
                                    set_ring("speak");
                                }
                            }
                            if let Some(ref tx) = audio_tx {
                                let _ = tx.send(chunk);
                            }
                        }
                    }
                    Ok(Some(Ok(Message::Text(txt)))) => {
                        if let Ok(v) = serde_json::from_str::<Value>(txt.as_str()) {
                            let dname = v.pointer("/directive/header/name").and_then(|n| n.as_str()).unwrap_or("");
                            if dname == "Speak" {
                                let ref_id = v.pointer("/directive/header/refMessageId").and_then(|s| s.as_str()).unwrap_or("");
                                let fmt = v.pointer("/directive/payload/format").and_then(|s| s.as_str()).unwrap_or("");
                                if ref_id == msg_id && fmt.contains("audio/x-pcm") {
                                    active_sid = v.pointer("/directive/header/streamId").and_then(|s| s.as_u64()).map(|u| u as u32);
                                }
                            } else if v.pointer("/streamcontrol/action").and_then(|a| a.as_i64()) == Some(0) {
                                let csid = v.pointer("/streamcontrol/streamId").and_then(|s| s.as_u64()).map(|u| u as u32);
                                if active_sid.is_none() || active_sid == csid {
                                    break;
                                }
                            }
                        }
                    }
                    Ok(Some(Ok(_))) => {}
                    Ok(Some(Err(e))) => {
                        if first_audio_at.is_none() && is_warm && attempt == 0 {
                            retry_fresh = true;
                        } else {
                            eprintln!("[TTS Error in stream]: {e}");
                        }
                        break;
                    }
                    Ok(None) => {
                        if first_audio_at.is_none() && is_warm && attempt == 0 {
                            retry_fresh = true;
                        }
                        break;
                    }
                    Err(_) => {
                        if let Some(ts) = last_audio_at {
                            if ts.elapsed() > Duration::from_millis(800) {
                                break;
                            }
                        }
                    }
                }
            }

            let _ = ws.close(None).await;
            if retry_fresh {
                continue;
            }
            if total_pcm == 0 {
                return Err(anyhow::anyhow!("TTS не вернул аудио"));
            }
            let played_so_far = first_audio_at.map(|t| t.elapsed()).unwrap_or(Duration::ZERO);
            return Ok((total_pcm, played_so_far));
        }
        Err(anyhow::anyhow!("TTS не вернул аудио"))
    }
}

// ---------------------------------------------------------------------------
// 7. Helpers: UUID, ISO Date, RMS, Russian Plural
// ---------------------------------------------------------------------------
fn uuid_v4() -> String {
    let mut b = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut b);
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]
    )
}

fn uuid_v4_hex() -> String {
    uuid_v4().replace('-', "")
}

fn get_or_create_device_uuid() -> String {
    let path = "/data/capsula-yandex/device_uuid";
    if let Ok(id) = fs::read_to_string(path) {
        let trimmed = id.trim();
        if trimmed.len() >= 16 {
            return trimmed.to_string();
        }
    }
    let new_uuid = uuid_v4_hex();
    let _ = fs::write(path, &new_uuid);
    new_uuid
}

fn iso_now() -> String {
    unsafe {
        let mut t: libc::time_t = 0;
        libc::time(&mut t);
        let mut tm: libc::tm = std::mem::zeroed();
        libc::gmtime_r(&t, &mut tm);
        format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
            tm.tm_year + 1900,
            tm.tm_mon + 1,
            tm.tm_mday,
            tm.tm_hour,
            tm.tm_min,
            tm.tm_sec
        )
    }
}

fn compute_rms(samples: &[i16]) -> f32 {
    if samples.is_empty() {
        return 0.0;
    }
    let sum_sq: f64 = samples.iter().map(|&s| (s as f64) * (s as f64)).sum();
    ((sum_sq / (samples.len() as f64)).sqrt()) as f32
}

// Keyboard clicks and knocks have a much higher peak/RMS ratio than speech.
fn compute_peak(samples: &[i16]) -> f32 {
    samples
        .iter()
        .map(|&s| if s < 0 { -(s as f32) } else { s as f32 })
        .fold(0.0f32, f32::max)
}

fn decode_chunk_samples(chunk: &[u8]) -> Vec<i16> {
    let n = chunk.len() / 2;
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        out.push(i16::from_le_bytes([chunk[i * 2], chunk[i * 2 + 1]]));
    }
    out
}

/// Computes (rms, crest, zero_crossing_rate, first_diff_rms_ratio) for a 16 kHz PCM frame.
fn frame_spectral_features(samples: &[i16]) -> (f32, f32, f32, f32) {
    if samples.len() < 2 {
        return (0.0, 0.0, 0.0, 0.0);
    }
    let rms = compute_rms(samples);
    let crest = compute_peak(samples) / rms.max(1.0);
    let mut zc = 0usize;
    let mut diff_sq = 0.0f64;
    for w in samples.windows(2) {
        if (w[0] >= 0) != (w[1] >= 0) {
            zc += 1;
        }
        let d = (w[1] as f64) - (w[0] as f64);
        diff_sq += d * d;
    }
    let denom = (samples.len() - 1) as f32;
    let zcr = (zc as f32) / denom;
    let diff_rms = ((diff_sq / denom as f64).sqrt()) as f32;
    let diff_ratio = diff_rms / rms.max(1.0);
    (rms, crest, zcr, diff_ratio)
}

/// Estimates pitch periodicity (0.0..1.0) over 100..444 Hz lags (36..160 samples at 16 kHz).
/// Modal speech (even quiet/distant) keeps strong harmonic periodicity, whereas whispered
/// turbulent airflow lacks glottal pulse periodicity.
fn frame_pitch_periodicity(samples: &[i16]) -> f32 {
    let n = samples.len();
    if n < 200 {
        return 0.0;
    }
    let eval_lag = |lag: usize| -> f32 {
        let len = n - lag;
        let (mut num, mut e1, mut e2) = (0.0f64, 0.0f64, 0.0f64);
        for i in 0..len {
            let a = samples[i] as f64;
            let b = samples[i + lag] as f64;
            num += a * b;
            e1 += a * a;
            e2 += b * b;
        }
        let den = (e1 * e2).sqrt();
        if den <= 1.0 { 0.0 } else { (num / den) as f32 }
    };

    let mut best_lag = 36usize;
    let mut best_corr = 0.0f32;
    for lag in (36..=160).step_by(2) {
        let c = eval_lag(lag);
        if c > best_corr {
            best_corr = c;
            best_lag = lag;
        }
    }
    for lag in best_lag.saturating_sub(1)..=(best_lag + 1).min(160) {
        let c = eval_lag(lag);
        if c > best_corr {
            best_corr = c;
        }
    }
    best_corr.clamp(0.0, 1.0)
}

/// Detects short percussive transients (keyboard switches, desk knocks, mouse clicks)
/// whose peak energy is tightly concentrated inside a 2.5 ms subframe rather than spread
/// across speech or continuous breathy whisper.
fn is_impulsive_click(samples: &[i16], crest: f32) -> bool {
    if samples.len() < 160 {
        return false;
    }
    let chunk_len = samples.len() / 8;
    let mut sub_peaks = [0.0f32; 8];
    for (idx, peak_out) in sub_peaks.iter_mut().enumerate() {
        let start = idx * chunk_len;
        let end = ((idx + 1) * chunk_len).min(samples.len());
        *peak_out = compute_peak(&samples[start..end]);
    }
    sub_peaks.sort_by(f32::total_cmp);
    let median = ((sub_peaks[3] + sub_peaks[4]) * 0.5).max(1.0);
    let max_sub = sub_peaks[7];
    // Reject both high-crest clicks (crest >= 4.0, 3.4x) and intense 2-4ms keystrokes surrounded by silence (5x)
    (crest >= 4.0 && max_sub >= median * 3.4) || max_sub >= median.max(60.0) * 5.0
}

fn is_vad_active_frame_with_whisper(
    samples: &[i16],
    noise_floor: f32,
    rms_thresh: f32,
    allow_whisper: bool,
) -> (bool, f32, f32) {
    let (rms, crest, zcr, diff_ratio) = frame_spectral_features(samples);
    if crest >= 5.2 || is_impulsive_click(samples, crest) {
        return (false, rms, crest);
    }
    let normal_speech = rms > rms_thresh;
    let whisper_gate = allow_whisper
        && rms > (noise_floor * 1.12).max(255.0)
        && crest < 4.5
        && zcr >= 0.155
        && diff_ratio >= 0.58;
    (normal_speech || whisper_gate, rms, crest)
}

/// Evaluates a 20 ms frame during listen/followup windows. Allows soft breathy whispers
/// (elevated ZCR and high-frequency energy) even when RMS is below normal speech threshold,
/// while rejecting flat low-frequency room hum, keyboard clicks, and sharp knocks.
fn is_vad_active_frame(samples: &[i16], noise_floor: f32, rms_thresh: f32) -> (bool, f32, f32) {
    is_vad_active_frame_with_whisper(samples, noise_floor, rms_thresh, AUTO_WHISPER.load(Ordering::SeqCst))
}

#[derive(Debug, Clone, Copy)]
struct WhisperDecision {
    is_whisper: bool,
    active_frames: usize,
    rms_p75: f32,
    med_zcr: f32,
    med_diff: f32,
    med_voicing: f32,
}

fn percentile_sorted(sorted: &[f32], num: usize, den: usize) -> f32 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = (sorted.len().saturating_sub(1) * num) / den.max(1);
    sorted[idx.min(sorted.len() - 1)]
}

fn classify_utterance_whisper(chunks: &[Vec<u8>], noise_floor: f32) -> WhisperDecision {
    let min_active_rms = (noise_floor * 1.12).max(255.0);
    let mut rms_vals = Vec::new();
    let mut zcr_vals = Vec::new();
    let mut diff_vals = Vec::new();
    let mut voice_vals = Vec::new();
    let mut breathy_frames = 0usize;

    for chunk in chunks {
        let samples = decode_chunk_samples(chunk);
        if samples.len() < 160 {
            continue;
        }
        let (rms, crest, zcr, diff_ratio) = frame_spectral_features(&samples);
        if rms <= min_active_rms || crest >= 7.5 {
            continue;
        }
        let voicing = frame_pitch_periodicity(&samples);
        rms_vals.push(rms);
        zcr_vals.push(zcr);
        diff_vals.push(diff_ratio);
        voice_vals.push(voicing);
        if zcr >= 0.155 && diff_ratio >= 0.56 && voicing < 0.44 {
            breathy_frames += 1;
        }
    }

    let active_frames = rms_vals.len();
    if active_frames < 5 {
        return WhisperDecision {
            is_whisper: false,
            active_frames,
            rms_p75: 0.0,
            med_zcr: 0.0,
            med_diff: 0.0,
            med_voicing: 0.0,
        };
    }

    rms_vals.sort_by(f32::total_cmp);
    zcr_vals.sort_by(f32::total_cmp);
    diff_vals.sort_by(f32::total_cmp);
    voice_vals.sort_by(f32::total_cmp);

    let rms_p75 = percentile_sorted(&rms_vals, 3, 4);
    let med_zcr = percentile_sorted(&zcr_vals, 1, 2);
    let med_diff = percentile_sorted(&diff_vals, 1, 2);
    let med_voicing = percentile_sorted(&voice_vals, 1, 2);
    let breathy_share = (breathy_frames as f32) / (active_frames as f32);

    // Athena DSP speex mic applies high AGC gain, so close-up whispers reach ~2500..6000 RMS;
    // rely primarily on lack of glottal voicing + high-frequency tilt rather than tight RMS caps.
    let loud_ceiling = (noise_floor * 32.0).max(9500.0);
    let is_modal_voice = med_voicing >= 0.43 && med_zcr < 0.18 && med_diff < 0.62;
    let is_whisper = rms_p75 <= loud_ceiling
        && !is_modal_voice
        && ((med_diff >= 0.54 && med_zcr >= 0.15 && med_voicing < 0.43)
            || (breathy_share >= 0.50 && med_diff >= 0.50 && med_voicing < 0.42));

    WhisperDecision {
        is_whisper,
        active_frames,
        rms_p75,
        med_zcr,
        med_diff,
        med_voicing,
    }
}

fn parse_russian_num(s: &str) -> Option<u64> {
    if let Ok(v) = s.parse::<u64>() {
        return Some(v);
    }
    match s {
        "один" | "одну" | "одна" | "одним" => Some(1),
        "два" | "две" | "двумя" => Some(2),
        "три" | "тремя" => Some(3),
        "четыре" | "четырьмя" => Some(4),
        "пять" => Some(5),
        "шесть" => Some(6),
        "семь" => Some(7),
        "восемь" => Some(8),
        "девять" => Some(9),
        "десять" => Some(10),
        "одиннадцать" => Some(11),
        "двенадцать" => Some(12),
        "тринадцать" => Some(13),
        "четырнадцать" => Some(14),
        "пятнадцать" => Some(15),
        "шестнадцать" => Some(16),
        "семнадцать" => Some(17),
        "восемнадцать" => Some(18),
        "девятнадцать" => Some(19),
        "двадцать" => Some(20),
        "тридцать" => Some(30),
        "сорок" => Some(40),
        "пятьдесят" => Some(50),
        "шестьдесят" => Some(60),
        _ => None,
    }
}

enum TimerAction {
    Set(u64, String),
    Status,
    Cancel,
}

fn parse_timer_command(cmd: &str) -> Option<TimerAction> {
    if !cmd.contains("таймер") && !cmd.contains("засеки") {
        return None;
    }
    if cmd.contains("отмен") || cmd.contains("сброс") || cmd.contains("удали") || cmd.contains("выключ") {
        return Some(TimerAction::Cancel);
    }
    if cmd.contains("сколько") || cmd.contains("осталось") || cmd.contains("статус") {
        return Some(TimerAction::Status);
    }
    if cmd.contains("полчаса") {
        return Some(TimerAction::Set(1800, "30 минут".to_string()));
    }
    if cmd.contains("полтора часа") {
        return Some(TimerAction::Set(5400, "полтора часа".to_string()));
    }

    let tokens: Vec<&str> = cmd.split_whitespace().collect();
    let mut total_secs: u64 = 0;
    let mut i = 0;
    while i < tokens.len() {
        if let Some(num) = parse_russian_num(tokens[i]) {
            if i + 1 < tokens.len() {
                let next_token = tokens[i + 1];
                if next_token.starts_with("сек") {
                    total_secs += num;
                    i += 2;
                    continue;
                } else if next_token.starts_with("мин") {
                    total_secs += num * 60;
                    i += 2;
                    continue;
                } else if next_token.starts_with("час") {
                    total_secs += num * 3600;
                    i += 2;
                    continue;
                }
            }
            total_secs += num * 60;
        }
        i += 1;
    }

    if total_secs > 0 {
        let label = if total_secs >= 60 {
            let m = total_secs / 60;
            plural_russian(m as u32, "минуту", "минуты", "минут")
        } else {
            plural_russian(total_secs as u32, "секунду", "секунды", "секунд")
        };
        Some(TimerAction::Set(total_secs, label))
    } else {
        None
    }
}

/// Feature 5: «напомни мне через 10 минут выключить плиту» -> (600, "выключить плиту").
fn parse_reminder_command(cmd: &str) -> Option<(u64, String)> {
    if !cmd.contains("напомни") && !cmd.contains("напоминани") {
        return None;
    }
    if cmd.contains("отмен") || cmd.contains("сброс") || cmd.contains("удали") {
        return None;
    }
    let tokens: Vec<&str> = cmd.split_whitespace().collect();
    let mut total_secs: u64 = 0;
    let mut consumed = vec![false; tokens.len()];
    let mut i = 0;
    while i < tokens.len() {
        if let Some(num) = parse_russian_num(tokens[i]) {
            let unit = if i + 1 < tokens.len() { tokens[i + 1] } else { "" };
            if unit.starts_with("сек") {
                total_secs += num;
                consumed[i] = true;
                consumed[i + 1] = true;
                i += 2;
                continue;
            } else if unit.starts_with("мин") {
                total_secs += num * 60;
                consumed[i] = true;
                consumed[i + 1] = true;
                i += 2;
                continue;
            } else if unit.starts_with("час") {
                total_secs += num * 3600;
                consumed[i] = true;
                consumed[i + 1] = true;
                i += 2;
                continue;
            }
        }
        i += 1;
    }
    if total_secs == 0 {
        return None;
    }
    let text: Vec<&str> = tokens
        .iter()
        .enumerate()
        .filter(|(idx, _)| !consumed[*idx])
        .map(|(_, t)| *t)
        .filter(|t| {
            !matches!(
                *t,
                "напомни" | "напомнить" | "напоминание" | "мне" | "через" | "и" | "да" | "пожалуйста"
            )
        })
        .collect();
    let what = if text.is_empty() {
        "что-то".to_string()
    } else {
        text.join(" ")
    };
    Some((total_secs, what))
}

enum AlarmAction {
    Set(u32, u32, String),
    Status,
    Cancel,
}

fn parse_alarm_command(cmd: &str) -> Option<AlarmAction> {
    if !cmd.contains("будильник") && !cmd.contains("разбуди") {
        return None;
    }
    if cmd.contains("отмен") || cmd.contains("сброс") || cmd.contains("удали") || cmd.contains("выключ") {
        return Some(AlarmAction::Cancel);
    }
    if cmd.contains("сколько") || cmd.contains("когда") || cmd.contains("статус") {
        return Some(AlarmAction::Status);
    }

    for part in cmd.split_whitespace() {
        if let Some((h_str, m_str)) = part.split_once(':') {
            if let (Ok(h), Ok(m)) = (h_str.parse::<u32>(), m_str.parse::<u32>()) {
                if h < 24 && m < 60 {
                    return Some(AlarmAction::Set(h, m, format!("{h:02}:{m:02}")));
                }
            }
        }
    }

    let is_pm = cmd.contains("вечер") || cmd.contains("дня");
    let is_am = cmd.contains("утр") || cmd.contains("ночи");

    let tokens: Vec<&str> = cmd.split_whitespace().collect();
    let mut nums: Vec<u32> = Vec::new();
    for token in tokens {
        let clean = token.trim_matches(|c: char| !c.is_alphanumeric());
        if let Some(n) = parse_russian_num(clean) {
            nums.push(n as u32);
        }
    }

    if !nums.is_empty() {
        let mut h = nums[0];
        if is_pm && h < 12 {
            h += 12;
        } else if is_am && h == 12 {
            h = 0;
        }
        let m = if nums.len() >= 2 { nums[1] } else { 0 };
        if h < 24 && m < 60 {
            return Some(AlarmAction::Set(h, m, format!("{h:02}:{m:02}")));
        }
    }
    None
}

fn get_local_h_m_s() -> (u32, u32, u32) {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    let total_secs = now.as_secs() + 3 * 3600; // MSK UTC+3
    let h = ((total_secs % 86400) / 3600) as u32;
    let m = ((total_secs % 3600) / 60) as u32;
    let s = (total_secs % 60) as u32;
    (h, m, s)
}

fn calculate_alarm_diff_secs(target_h: u32, target_m: u32) -> u64 {
    let (cur_h, cur_m, cur_s) = get_local_h_m_s();
    let cur_total_secs = (cur_h * 3600 + cur_m * 60 + cur_s) as i64;
    let target_total_secs = (target_h * 3600 + target_m * 60) as i64;
    let mut diff = target_total_secs - cur_total_secs;
    if diff <= 0 {
        diff += 86400; // tomorrow
    }
    diff as u64
}

fn resolve_alarm_sound_path(kind: &str) -> &'static str {
    let candidates: [&str; 2] = if kind == "alarm" {
        ["/usr/share/sounds/alarm_ring.wav", "/usr/share/voice-agent/09_alarm.opus"]
    } else {
        ["/usr/share/sounds/timer_ring.wav", "/usr/share/voice-agent/10_timer_1.opus"]
    };
    candidates
        .iter()
        .copied()
        .find(|p| Path::new(p).exists())
        .unwrap_or(candidates[0])
}

fn play_alarm_sound(kind: &str) {
    let sock = find_pulse_socket();
    let mut cmd = Command::new("paplay");
    let file = resolve_alarm_sound_path(kind);
    cmd.args(["--device=master", file]);
    if let Some(ref s) = sock {
        cmd.env("PULSE_SERVER", format!("unix:{s}"));
    }
    spawn_reaped(&mut cmd);
}

fn send_bt_ipc(cmd: &str) -> Option<String> {
    use std::io::{BufRead, BufReader};
    let mut stream = std::os::unix::net::UnixStream::connect("/run/capsula-bt/control.sock").ok()?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(1)));
    stream.write_all(format!("{cmd}\n").as_bytes()).ok()?;
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).ok()?;
    let trimmed = line.trim();
    if trimmed.is_empty() { None } else { Some(trimmed.to_string()) }
}

fn enable_bluetooth() -> String {
    if let Some(reply) = send_bt_ipc("ENABLE") {
        return reply;
    }
    let _ = Command::new("hciconfig").args(["hci0", "up"]).status();
    let _ = Command::new("hciconfig").args(["hci0", "name", BT_DEVICE_NAME]).status();
    let _ = Command::new("hciconfig").args(["hci0", "class", "0x200414"]).status();
    let _ = Command::new("hciconfig").args(["hci0", "sspmode", "1"]).status();
    let _ = Command::new("hciconfig").args(["hci0", "piscan"]).status();
    let _ = Command::new("dbus-send")
        .args(["--system", "--dest=org.bluez", "/org/bluez/hci0", "org.freedesktop.DBus.Properties.Set", "string:org.bluez.Adapter1", "string:Powered", "variant:boolean:true"])
        .status();
    let _ = Command::new("dbus-send")
        .args(["--system", "--dest=org.bluez", "/org/bluez/hci0", "org.freedesktop.DBus.Properties.Set", "string:org.bluez.Adapter1", "string:Pairable", "variant:boolean:true"])
        .status();
    let _ = Command::new("dbus-send")
        .args(["--system", "--dest=org.bluez", "/org/bluez/hci0", "org.freedesktop.DBus.Properties.Set", "string:org.bluez.Adapter1", "string:Discoverable", "variant:boolean:true"])
        .status();
    if let Some(s) = find_pulse_socket() {
        let env_s = format!("unix:{s}");
        let _ = Command::new("pactl").env("PULSE_SERVER", &env_s).args(["load-module", "module-bluetooth-discover", "headset=native"]).status();
        let _ = Command::new("pactl").env("PULSE_SERVER", &env_s).args(["load-module", "module-bluetooth-policy"]).status();
    }
    format!("Блютуз включен. Имя колонки — {BT_DEVICE_NAME}. Теперь вы можете подключиться с телефона.")
}

fn disable_bluetooth() {
    if send_bt_ipc("DISABLE").is_some() {
        return;
    }
    let _ = Command::new("dbus-send")
        .args(["--system", "--dest=org.bluez", "/org/bluez/hci0", "org.freedesktop.DBus.Properties.Set", "string:org.bluez.Adapter1", "string:Discoverable", "variant:boolean:false"])
        .status();
    let _ = Command::new("dbus-send")
        .args(["--system", "--dest=org.bluez", "/org/bluez/hci0", "org.freedesktop.DBus.Properties.Set", "string:org.bluez.Adapter1", "string:Pairable", "variant:boolean:false"])
        .status();
    let _ = Command::new("hciconfig").args(["hci0", "noscan"]).status();
}

fn get_bluetooth_status() -> String {
    if let Some(reply) = send_bt_ipc("STATUS") {
        return reply;
    }
    let out = Command::new("hciconfig").args(["hci0"]).output();
    if let Ok(o) = out {
        let text = String::from_utf8_lossy(&o.stdout);
        if text.contains("ISCAN") {
            let conn = Command::new("hcitool").args(["con"]).output();
            if let Ok(co) = conn {
                let co_text = String::from_utf8_lossy(&co.stdout);
                if co_text.contains("ACL") {
                    return "К колонке подключено устройство по блютуз.".to_string();
                }
            }
            return format!("Блютуз включен. Имя колонки — {BT_DEVICE_NAME}. Колонка готова к подключению.");
        }
    }
    "Блютуз выключен.".to_string()
}

fn plural_russian(n: u32, one: &str, two_four: &str, five_many: &str) -> String {
    let n100 = n % 100;
    let n10 = n % 10;
    if (11..=19).contains(&n100) {
        format!("{n} {five_many}")
    } else if n10 == 1 {
        format!("{n} {one}")
    } else if (2..=4).contains(&n10) {
        format!("{n} {two_four}")
    } else {
        format!("{n} {five_many}")
    }
}

// ---------------------------------------------------------------------------
// 8. Touch & Hardware Button Monitor Task
// ---------------------------------------------------------------------------
// Громкость — целиком прерогатива штатного voice-agent (Маруси):
// она хранит master_volume в /data/voice-agent/device_settings.json и сама
// обрабатывает кнопки Vol+/Vol-. Алиса раньше держала свой счётчик от 50% и
// перетирала настройку Маруси абсолютным значением. Здесь НЕ трогаем громкость.

#[cfg_attr(not(feature = "base"), allow(dead_code))]
fn wrap_angle_delta(mut delta: f32) -> f32 {
    while delta > std::f32::consts::PI {
        delta -= 2.0 * std::f32::consts::PI;
    }
    while delta < -std::f32::consts::PI {
        delta += 2.0 * std::f32::consts::PI;
    }
    delta
}

#[cfg_attr(not(feature = "base"), allow(dead_code))]
#[derive(Default)]
struct TouchRingTracker {
    pressed: bool,
    cur_x: i32,
    cur_y: i32,
    has_x: bool,
    has_y: bool,
    frame_dirty: bool,
    start_xy: Option<(f32, f32)>,
    last_xy: Option<(f32, f32)>,
    max_travel: f32,
    prev_angle: Option<f32>,
    accum_rad: f32,
    drag_steps: u32,
}

#[cfg_attr(not(feature = "base"), allow(dead_code))]
impl TouchRingTracker {
    const CENTER: f32 = 275.0;
    const RING_MIN_RADIUS: f32 = 55.0;
    const MAX_FRAME_JUMP: f32 = 160.0;
    const STEP_RAD: f32 = 0.42;

    fn begin_touch(&mut self) {
        self.pressed = true;
        self.has_x = false;
        self.has_y = false;
        self.frame_dirty = false;
        self.start_xy = None;
        self.last_xy = None;
        self.max_travel = 0.0;
        self.prev_angle = None;
        self.accum_rad = 0.0;
        self.drag_steps = 0;
    }

    fn push_x(&mut self, x: i32) {
        self.cur_x = x;
        self.has_x = true;
        self.frame_dirty = true;
    }

    fn push_y(&mut self, y: i32) {
        self.cur_y = y;
        self.has_y = true;
        self.frame_dirty = true;
    }

    /// Processes a coordinate frame and returns volume step deltas (-1 or +1 per 5% notch).
    fn commit_point(&mut self) -> i32 {
        if !self.pressed || !self.has_x || !self.has_y || !self.frame_dirty {
            self.frame_dirty = false;
            return 0;
        }
        self.frame_dirty = false;
        let x = self.cur_x as f32;
        let y = self.cur_y as f32;
        if let Some((lx, ly)) = self.last_xy {
            let jump = ((x - lx).powi(2) + (y - ly).powi(2)).sqrt();
            if jump > Self::MAX_FRAME_JUMP {
                // Multi-finger / phantom contact teleport: re-anchor without stepping volume.
                self.last_xy = Some((x, y));
                self.prev_angle = None;
                self.accum_rad = 0.0;
                return 0;
            }
        }
        self.last_xy = Some((x, y));
        let (sx, sy) = *self.start_xy.get_or_insert((x, y));
        let travel = ((x - sx).powi(2) + (y - sy).powi(2)).sqrt();
        if travel > self.max_travel {
            self.max_travel = travel;
        }
        let dx = x - Self::CENTER;
        let dy = y - Self::CENTER;
        let radius = (dx * dx + dy * dy).sqrt();
        if radius < Self::RING_MIN_RADIUS {
            self.prev_angle = None;
            return 0;
        }
        let angle = dy.atan2(dx);
        let mut notch_delta = 0;
        if let Some(prev) = self.prev_angle {
            let d = wrap_angle_delta(angle - prev);
            if d.abs() <= 1.2 {
                self.accum_rad += d;
                while self.accum_rad >= Self::STEP_RAD {
                    self.accum_rad -= Self::STEP_RAD;
                    self.drag_steps += 1;
                    notch_delta += 1;
                }
                while self.accum_rad <= -Self::STEP_RAD {
                    self.accum_rad += Self::STEP_RAD;
                    self.drag_steps += 1;
                    notch_delta -= 1;
                }
            }
        }
        self.prev_angle = Some(angle);
        notch_delta
    }

    /// Ends touch and resets tracking state. Returns true if touch stayed inside center tap zone.
    fn end_touch(&mut self) -> bool {
        let was_tap = self.pressed && self.drag_steps == 0 && self.max_travel < Self::RING_MIN_RADIUS;
        self.pressed = false;
        self.frame_dirty = false;
        self.last_xy = None;
        self.prev_angle = None;
        self.accum_rad = 0.0;
        was_tap
    }
}

#[cfg(feature = "base")]
fn read_base_mic_muted() -> Option<bool> {
    use std::os::unix::io::AsRawFd;
    let file = File::open("/dev/input/event1").ok()?;
    let mut sw_bits = [0u8; 8];
    // EVIOCGSW(8) = _IOC(_IOC_READ=2, 'E'=0x45, 0x1b, 8) = 0x8008_451b
    const EVIOCGSW_8: libc::c_ulong = 0x8008_451b;
    let ret = unsafe { libc::ioctl(file.as_raw_fd(), EVIOCGSW_8 as _, sw_bits.as_mut_ptr()) };
    if ret >= 0 {
        // SW_MICROPHONE_INSERT (code 4): hardware reports 1=mic ON, 0=mic MUTED
        let on = (sw_bits[0] & (1 << 4)) != 0;
        Some(!on)
    } else {
        None
    }
}

#[cfg(feature = "base")]
async fn spawn_touch_monitor(_wake_tx: mpsc::Sender<()>) {
    tokio::spawn(async move {
        println!("[Touch] Base Capsule: сенсорная панель {} (круговой свайп=громкость, тап отключён) активна.", INPUT_EVENT_DEV);
        let mut file = match tokio::fs::File::open(INPUT_EVENT_DEV).await {
            Ok(f) => f,
            Err(e) => {
                eprintln!("[Touch] Не удалось открыть {}: {e}", INPUT_EVENT_DEV);
                return;
            }
        };

        let mut buf = [0u8; 24];
        let mut tracker = TouchRingTracker::default();
        while file.read_exact(&mut buf).await.is_ok() {
            let ev_type = u16::from_le_bytes([buf[16], buf[17]]);
            let ev_code = u16::from_le_bytes([buf[18], buf[19]]);
            let ev_val = i32::from_le_bytes([buf[20], buf[21], buf[22], buf[23]]);

            match (ev_type, ev_code) {
                (1, 330) => {
                    if ev_val == 1 {
                        tracker.begin_touch();
                    } else if ev_val == 0 {
                        let _ = tracker.end_touch();
                    }
                }
                (3, 53) => tracker.push_x(ev_val),
                (3, 54) => tracker.push_y(ev_val),
                // hy46xx_ts can emit SYN_MT_REPORT (0,2) with or without SYN_REPORT (0,0);
                // frame_dirty inside commit_point prevents double-processing the same point.
                (0, 0) | (0, 2) => {
                    let steps = tracker.commit_point();
                    if steps != 0 {
                        *LAST_VOLUME_TOUCH.lock().unwrap() = Some(Instant::now());
                        let cur = CURRENT_VOLUME.load(Ordering::SeqCst) as i32;
                        let new_vol = (cur + steps * 5).clamp(0, 100) as u32;
                        if new_vol != cur as u32 {
                            set_volume_level(new_vol);
                            println!("[Touch] Круговой жест громкости: {new_vol}%");
                        }
                    }
                }
                _ => {}
            }
        }
    });

    tokio::spawn(async move {
        println!("[Mic Switch] Base Capsule: мониторинг аппаратного переключателя /dev/input/event1 активен.");
        let mut sw_file = match tokio::fs::File::open("/dev/input/event1").await {
            Ok(f) => f,
            Err(e) => {
                eprintln!("[Mic Switch] Не удалось открыть /dev/input/event1: {e}");
                return;
            }
        };
        let mut buf = [0u8; 24];
        while sw_file.read_exact(&mut buf).await.is_ok() {
            let ev_type = u16::from_le_bytes([buf[16], buf[17]]);
            let ev_code = u16::from_le_bytes([buf[18], buf[19]]);
            let ev_val = i32::from_le_bytes([buf[20], buf[21], buf[22], buf[23]]);
            if ev_type == 5 && ev_code == 4 {
                let mute = ev_val == 0;
                println!("\n[Mic Switch] Аппаратный переключатель микрофона -> {}", if mute { "MUTE" } else { "UNMUTE" });
                apply_mic_mute(mute, true);
            }
        }
    });
}

#[cfg(not(feature = "base"))]
async fn spawn_touch_monitor(wake_tx: mpsc::Sender<()>) {
    tokio::spawn(async move {
        println!("[Touch] Мониторинг сенсорной панели /dev/input/event0 активен.");
        let mut file = match tokio::fs::File::open(INPUT_EVENT_DEV).await {
            Ok(f) => f,
            Err(e) => {
                eprintln!("[Touch] Не удалось открыть {}: {e}", INPUT_EVENT_DEV);
                return;
            }
        };

        let mut buf = [0u8; 24]; // sizeof(struct input_event) on 64-bit Linux
        while file.read_exact(&mut buf).await.is_ok() {
            let ev_type = u16::from_le_bytes([buf[16], buf[17]]);
            let ev_code = u16::from_le_bytes([buf[18], buf[19]]);
            let ev_val = i32::from_le_bytes([buf[20], buf[21], buf[22], buf[23]]);

            if ev_type == 1 && (ev_val == 1 || ev_val == 2) {
                match ev_code {
                    704 | 164 => {
                        if ev_val == 1 {
                            if MIC_MUTED.load(Ordering::SeqCst) {
                                println!("\n[Touch] Кнопка действие нажата при выключенном микрофоне.");
                                set_ring("mute");
                            } else {
                                println!("\n[Touch] Кнопка действие (code={}): пробуждение Алисы!", ev_code);
                                stop_speech();
                                set_ring("listen");
                                let _ = wake_tx.try_send(());
                            }
                        }
                    }
                    248 => {
                        // Кнопка включения/выключения микрофона на верхней панели
                        if ev_val == 1 {
                            let now = Instant::now();
                            // Проверяем, не было ли свайпа регулировки громкости за последние 500мс
                            let is_vol_swipe = LAST_VOLUME_TOUCH.lock().unwrap()
                                .map(|t| now.duration_since(t) < Duration::from_millis(500))
                                .unwrap_or(false);
                            if is_vol_swipe {
                                println!("[Touch] Код 248 проигнорирован (свайп регулировки громкости).");
                                continue;
                            }

                            // Дебаунс 500мс против дребезга касания
                            let mut last_toggle = LAST_MIC_MUTE_TOGGLE.lock().unwrap();
                            if let Some(prev) = *last_toggle {
                                if now.duration_since(prev) < Duration::from_millis(500) {
                                    continue;
                                }
                            }
                            *last_toggle = Some(now);
                            drop(last_toggle);

                            let current = MIC_MUTED.load(Ordering::SeqCst);
                            let new_state = !current;
                            println!("\n[Touch] Кнопка микрофона (code 248): переключение в {}!",
                                if new_state { "MUTE (выключен)" } else { "UNMUTE (включен)" }
                            );
                            apply_mic_mute(new_state, true);
                        }
                    }
                    114 => {
                        // Volume Down
                        *LAST_VOLUME_TOUCH.lock().unwrap() = Some(Instant::now());
                        let new_vol = CURRENT_VOLUME.load(Ordering::SeqCst).saturating_sub(5);
                        set_volume_level(new_vol);
                        println!("[Touch] Кнопка Vol-: {}%", new_vol);
                    }
                    115 => {
                        // Volume Up
                        *LAST_VOLUME_TOUCH.lock().unwrap() = Some(Instant::now());
                        let new_vol = (CURRENT_VOLUME.load(Ordering::SeqCst) + 5).min(100);
                        set_volume_level(new_vol);
                        println!("[Touch] Кнопка Vol+: {}%", new_vol);
                    }
                    _ => {}
                }
            }
        }
    });
}

// ---------------------------------------------------------------------------
// 9. Main Alice Voice Daemon
// ---------------------------------------------------------------------------
#[tokio::main]
async fn main() -> Result<()> {
    println!("\n=======================================================");
    if cfg!(feature = "base") {
        println!(">>> NATIVE RUST ALICE DAEMON FOR VK CAPSULE BASE <<<");
    } else {
        println!(">>> NATIVE RUST ALICE DAEMON FOR VK CAPSULE MINI <<<");
    }
    println!("100% Автономная работа на устройстве (без компьютера)");
    println!("Архитектура: aarch64-unknown-linux-musl (модель: {MODEL_ID})");
    println!("=======================================================\n");

    // Start background clock daemon (front matrix on Mini; ring clock in ring_daemon on Base)
    spawn_clock_daemon();
    if !cfg!(feature = "base") {
        println!("[Screen] Цифровые часы запущены на передней матрице (IS31FL3236).");
    }
    load_auto_whisper();

    // 0. Locate PulseAudio Socket and export PULSE_SERVER
    if let Some(sock) = find_pulse_socket() {
        println!("[PulseAudio] Обнаружен сокет: {sock}");
        std::env::set_var("PULSE_SERVER", format!("unix:{sock}"));
    } else {
        eprintln!("[PulseAudio] Предупреждение: PulseAudio сокет (/tmp/pulse-*/native или /run/pulse/native) не найден сразу.");
    }
    if let Some(vol) = read_pulse_master_volume() {
        CURRENT_VOLUME.store(vol, Ordering::SeqCst);
        println!("[Audio] Текущая громкость динамика: {vol}%");
        #[cfg(feature = "base")]
        apply_volume(vol);
    } else {
        apply_volume(CURRENT_VOLUME.load(Ordering::SeqCst));
    }

    // 1. Silent startup: no chime
    set_ring("off");

    // 2. Load token
    let token = match find_yandex_token() {
        Some(t) => {
            println!("[Auth] Токен Яндекс найден: {}...", &t[..t.len().min(10)]);
            t
        }
        None => {
            eprintln!("[Auth] Внимание: /etc/alice/yandex_credentials.json не найден!");
            eprintln!("[Auth] Алиса переходит в режим ожидания первичной настройки через Onboarding Web Portal.");
            loop {
                sleep(Duration::from_secs(3)).await;
                if let Some(t) = find_yandex_token() {
                    break t;
                }
            }
        }
    };

    // 3. Unmute speex source and mute Marusia in PulseAudio.
    // single_plugin already runs Speex AGC at -3 dBFS (23100): keep PulseAudio at 100% (65536 = 0 dB)
    // because 150% (98304, +10.57 dB cubic) clipped normal speech into square waves.
    const SPEEX_SOURCE_VOL: &str = "65536";
    let mic_setup_script = format!(r#"
SOCK=$(grep -oE '/tmp/pulse-[^/]*/native|/run/pulse/native|/var/run/pulse/native' /proc/net/unix | head -n 1)
if [ -z "$SOCK" ] && [ -S /run/pulse/native ]; then SOCK=/run/pulse/native; fi
if [ -n "$SOCK" ]; then
    pactl --server=unix:$SOCK set-source-volume speex {SPEEX_SOURCE_VOL} 2>/dev/null
    pactl --server=unix:$SOCK set-source-mute speex 0 2>/dev/null
    pactl --server=unix:$SOCK list sinks short 2>/dev/null | grep -q "silence" || \
        pactl --server=unix:$SOCK load-module module-null-sink sink_name=silence >/dev/null 2>&1
    pactl --server=unix:$SOCK set-default-source speex 2>/dev/null
    CURRENT=""
    pactl --server=unix:$SOCK list source-outputs 2>/dev/null | while IFS= read -r LINE; do
        case "$LINE" in
            "Source Output #"*) CURRENT=${{LINE#Source Output #}} ;;
            *'application.name ='*)
                if echo "$LINE" | grep -qi "Mailru"; then
                    [ -n "$CURRENT" ] && echo "$CURRENT"
                fi
                ;;
        esac
    done | while read -r SO; do
        pactl --server=unix:$SOCK move-source-output "$SO" silence.monitor 2>/dev/null
        pactl --server=unix:$SOCK set-source-output-mute "$SO" 1 2>/dev/null
    done
fi
"#);
    let mut mic_setup = Command::new("sh");
    mic_setup.arg("-c").arg(mic_setup_script);
    spawn_reaped(&mut mic_setup);

    // 4. Setup touch monitor & mic control
    let (wake_tx, mut wake_rx) = mpsc::channel(8);
    spawn_touch_monitor(wake_tx.clone()).await;
    spawn_mic_control_listener();
    #[cfg(feature = "base")]
    let initial_muted = read_base_mic_muted().unwrap_or(false);
    #[cfg(not(feature = "base"))]
    let initial_muted = false;
    apply_mic_mute(initial_muted, false);

    // 5. Setup Uniproxy session & warm up Yandex Radio catalog in background
    let uniproxy = UniproxySession::new(token.clone());
    let warmup_token = token.clone();
    tokio::spawn(async move {
        warm_yandex_radio_catalog(&warmup_token).await;
    });
    spawn_alice_control_server(uniproxy.clone());

    // 6. Spawn PulseAudio microphone recorder with self-healing auto-respawn:
    //    parec --device=speex --rate=16000 --channels=1 --format=s16le
    println!("[Audio] Запуск захвата Athena DSP speex микрофона (16kHz 16-bit mono)...");
    let (pcm_tx, mut pcm_rx) = mpsc::channel::<Vec<u8>>(8);
    std::thread::spawn(move || {
        let mut buf = vec![0u8; CHUNK_BYTES];
        loop {
            let sock = find_pulse_socket();
            let mut parec_cmd = Command::new("parec");
            parec_cmd.args([
                "--device=speex",
                "--rate=16000",
                "--channels=1",
                "--format=s16le",
                "--latency-msec=20",
            ]);
            if let Some(ref s) = sock {
                parec_cmd.env("PULSE_SERVER", format!("unix:{s}"));
            }
            parec_cmd.stdout(Stdio::piped()).stderr(Stdio::null());

            match parec_cmd.spawn() {
                Ok(mut proc) => {
                    if let Some(mut stdout) = proc.stdout.take() {
                        while stdout.read_exact(&mut buf).is_ok() {
                            let _ = pcm_tx.try_send(buf.clone());
                        }
                    }
                    let _ = proc.kill();
                    let _ = proc.wait();
                }
                Err(e) => {
                    eprintln!("[Audio] Ошибка запуска parec: {e}");
                }
            }
            std::thread::sleep(Duration::from_millis(300));
        }
    });

    println!("[Daemon] Голосовой сервис активен. Слушаю «Алиса» или касание панели!\n");
    spawn_music_volume_applier();

    // 60 чанков = 1.2 с. Этого хватает, чтобы «Алиса, стоп», сказанная
    // одним дыханием, целиком попала в ASR даже при позднем wake-word триггере.
    let mut audio_pre_buffer: VecDeque<Vec<u8>> = VecDeque::with_capacity(60);
    // Аудио до детекции wake word: «Алиса привет» должно не терять «привет».
    let mut pending_seed: Vec<Vec<u8>> = Vec::new();
    let mut noise_floor = 300.0f32;
    let mut state = "WAITING_WAKEWORD";
    let mut followup_deadline = Instant::now();
    // Защита от эха собственного ответа в первые мгновения окна продолжения.
    let mut followup_guard_until = Instant::now();
    let mut followup_speech_chunks: usize = 0;
    let mut is_followup_turn = false;
    let mut followup_turns: usize = 0;
    let mut speech_end_time = Instant::now();
    let mut last_debug_log = Instant::now();
    // Локальный споттер пишет в этот файл; облачный ASR в ожидании не вызывается.
    let _ = std::fs::remove_file(WAKE_TRIGGER_FILE);
    let _ = File::create(WAKE_TRIGGER_FILE);
    let _ = std::fs::remove_file(MUSIC_PLAYING_FLAG);

    // Restore timers before the first loop iteration so an elapsed deadline
    // fires once, then clears itself in the normal trigger path.
    restore_timer_state();

    loop {
        // Read 100ms chunk from real-time channel
        let chunk_buf = match pcm_rx.recv().await {
            Some(b) => b,
            None => {
                sleep(Duration::from_millis(50)).await;
                continue;
            }
        };

        // Non-blocking mic mute: does not freeze state machine
        if MIC_MUTED.load(Ordering::SeqCst) {
            noise_floor = 280.0;
        }

        let mut samples = decode_chunk_samples(&chunk_buf);
        if samples.len() < CHUNK_SAMPLES {
            samples.resize(CHUNK_SAMPLES, 0);
        }

        let rms = compute_rms(&samples);
        // Отслеживаем реальный средний шумовой пол комнаты (исключая громкую речь > 2x пола):
        // старое 10%/0.5% занижало пол до минимумов (~220), из-за чего VAD никогда не видел паузу 1 с.
        if state == "WAITING_WAKEWORD" {
            if rms < noise_floor {
                noise_floor = 0.96 * noise_floor + 0.04 * rms;
            } else if rms < (noise_floor * 2.0).max(650.0) {
                noise_floor = 0.98 * noise_floor + 0.02 * rms;
            }
            noise_floor = noise_floor.clamp(80.0, 500.0);
        }

        // Feature 6: адаптивная громкость по шуму помещения (как smart_volume в Quasar).
        // Правило: не трогаем громкость, пока говорим/слушаем/звонит будильник,
        // и не перебиваем пользователя, если он сам менял громкость за последние 60 с.
        if ADAPTIVE_VOLUME.load(Ordering::SeqCst)
            && state == "WAITING_WAKEWORD"
            && !ALARM_RINGING.load(Ordering::SeqCst)
            && !MIC_MUTED.load(Ordering::SeqCst)
        {
            let due = LAST_ADAPTIVE_TICK.lock().unwrap()
                .map(|t| t.elapsed() >= Duration::from_secs(20))
                .unwrap_or(true);
            let user_touched = LAST_VOLUME_TOUCH.lock().unwrap()
                .map(|t| t.elapsed() < Duration::from_secs(60))
                .unwrap_or(false);
            if due && !user_touched {
                *LAST_ADAPTIVE_TICK.lock().unwrap() = Some(Instant::now());
                let base = ADAPTIVE_BASE_VOLUME.load(Ordering::SeqCst);
                let shift = ((noise_floor - 120.0) / 5.0) as i32;
                let target = ((base as i32) + shift).clamp(15, 45) as u32;
                let cur = CURRENT_VOLUME.load(Ordering::SeqCst);
                if target.abs_diff(cur) >= 3 {
                    let next = if target > cur { cur + 2 } else { cur - 2 };
                    CURRENT_VOLUME.store(next, Ordering::SeqCst);
                    apply_volume(next);
                    println!("[SmartVolume] фон {:.0} -> громкость {}%", noise_floor, next);
                }
            }
        }

        // Порог речи уверенно выше комнатного шума при 100% speex (без клиппинга).
        let speech_threshold = (noise_floor * 1.45 + 80.0).max(340.0);
        let silence_threshold = (noise_floor * 1.25 + 60.0).max(300.0);

        if audio_pre_buffer.len() >= 60 {
            audio_pre_buffer.pop_front();
        }
        audio_pre_buffer.push_back(chunk_buf.clone());

        // Periodic background level logging (every 15 seconds)
        if last_debug_log.elapsed() >= Duration::from_secs(15) && state == "WAITING_WAKEWORD" {
            println!("[Audio Monitor] Фон RMS: {:.0} (Порог речи: {:.0}, Порог тишины: {:.0})", noise_floor, speech_threshold, silence_threshold);
            last_debug_log = Instant::now();
        }

        // State-driven busy sync: inform wakewordd when Alice is active.
        let waker_should_listen = !MIC_MUTED.load(Ordering::SeqCst) && (state == "WAITING_WAKEWORD" || state == "SPEAKING" || state == "FOLLOWUP_LISTEN");
        set_alice_busy(!waker_should_listen);

        // Касание панели или локальный wake word (TFLM-споттер).
        let touch_woke = wake_rx.try_recv().is_ok();
        let mut local_wake = false;
        if waker_should_listen {
            if let Ok(meta) = std::fs::metadata(WAKE_TRIGGER_FILE) {
                if meta.len() > 0 {
                    local_wake = true;
                    let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
                }
            }
        } else {
            // Сбрасываем триггеры, пока Алиса записывает команду, ждёт продолжения или микрофон выключен
            let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
        }
        // --- Timers & Alarms Trigger Check ---
        if !ALARM_RINGING.load(Ordering::SeqCst) {
            let mut fired = false;
            let mut kind = String::new();
            {
                let mut t_lock = LOCAL_TIMER.lock().unwrap();
                if let Some(ref t) = *t_lock {
                    if Instant::now() >= t.deadline {
                        fired = true;
                        kind = "timer".to_string();
                        *t_lock = None;
                    }
                }
            }
            if !fired {
                let mut a_lock = LOCAL_ALARM.lock().unwrap();
                if let Some(ref a) = *a_lock {
                    if Instant::now() >= a.deadline {
                        fired = true;
                        kind = "alarm".to_string();
                        *a_lock = None;
                    }
                }
            }
            if fired {
                // Clear persisted state at the same moment the in-memory
                // timer is consumed, otherwise a restart would ring twice.
                persist_timer_state();
                if DND_MODE.load(Ordering::SeqCst) && kind == "alarm" {
                    println!("[Alarm] Будильник подавлен режимом «не беспокоить».");
                    continue;
                }
                println!("[Timer/Alarm] Сработал сигнал: {kind}!");
                ALARM_RINGING.store(true, Ordering::SeqCst);
                *ALARM_RINGING_KIND.lock().unwrap() = kind.clone();
                *LAST_ALARM_CHIME.lock().unwrap() = None;
                *ALARM_START_TIME.lock().unwrap() = Some(Instant::now());
                send_music_cmd("pause");
                // Используем чистый alert режим кольца (без залипания ночника)
                set_ring("alert");
            }
        }

        // If alarm/timer is ringing, play chime periodically (and auto-timeout after 60s)
        if ALARM_RINGING.load(Ordering::SeqCst) {
            let now = Instant::now();
            let timed_out = match *ALARM_START_TIME.lock().unwrap() {
                Some(start) => now >= start + Duration::from_secs(60),
                None => false,
            };
            if timed_out {
                println!("[Timer/Alarm] Авто-отключение сигнала по тайм-ауту 60 секунд.");
                ALARM_RINGING.store(false, Ordering::SeqCst);
                let _ = Command::new("killall").args(["-9", "paplay"]).status();
                set_ring("night_off");
                set_ring("off");
            } else {
                let should_play = match *LAST_ALARM_CHIME.lock().unwrap() {
                    Some(t) => now >= t + Duration::from_millis(2800),
                    None => true,
                };
                if should_play {
                    *LAST_ALARM_CHIME.lock().unwrap() = Some(now);
                    let k = ALARM_RINGING_KIND.lock().unwrap().clone();
                    play_alarm_sound(&k);
                }
            }
        }

        // --- Player / Radio Sleep Timer Check ---
        {
            let expired = SLEEP_TIMER_DEADLINE
                .lock()
                .ok()
                .and_then(|mut g| {
                    if g.map(|dl| Instant::now() >= dl).unwrap_or(false) {
                        *g = None;
                        Some(())
                    } else {
                        None
                    }
                })
                .is_some();
            if expired {
                println!("[SleepTimer] Таймер сна истёк: останавливаю воспроизведение.");
                stop_radio();
                pause_music();
                notify_bt_ipc_fire_and_forget("AVRCP|pause");
                set_ring_idle();
            }
        }

        let is_muted = MIC_MUTED.load(Ordering::SeqCst);
        let activated = !is_muted && (touch_woke || local_wake);

        // Stop ringing on user interaction (touch or wakeword)
        if activated && ALARM_RINGING.load(Ordering::SeqCst) {
            println!("[Timer/Alarm] Остановлен пользователем.");
            ALARM_RINGING.store(false, Ordering::SeqCst);
            let _ = Command::new("killall").args(["-9", "paplay"]).status();
            set_ring("night_off");
            set_ring("off");
            if touch_woke {
                set_alice_busy(false);
                let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
                state = "WAITING_WAKEWORD";
                continue;
            }
        }

        // -------------------------------------------------------------------
        // State 1: SPEAKING
        // -------------------------------------------------------------------
        if state == "SPEAKING" {
            // Watchdog: If pacat hangs or stays open past speech_end_time + 2s, force stop
            if Instant::now() >= speech_end_time + Duration::from_secs(2) && speech_still_playing() {
                println!("[Watchdog] Завершение зависшего воспроизведения речи pacat.");
                stop_speech();
            }
            let finished = Instant::now() >= speech_end_time && !speech_still_playing();
            if finished {
                if MIC_MUTED.load(Ordering::SeqCst) {
                    println!("[*] Алиса закончила ответ. Микрофон выключен (MUTE).");
                    unduck_music();
                    set_ring("mute");
                    set_alice_busy(false);
                    let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
                    followup_turns = 0;
                    state = "WAITING_WAKEWORD";
                    continue;
                }
                if MUSIC_PLAYING.load(Ordering::SeqCst) || RADIO_ACTIVE.load(Ordering::SeqCst) {
                    println!("[*] Алиса закончила ответ. Играет музыка/радио — ожидание слова «Алиса».");
                    unduck_music();
                    set_ring("music");
                    set_alice_busy(false);
                    let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
                    state = "WAITING_WAKEWORD";
                    is_followup_turn = false;
                    followup_turns = 0;
                    continue;
                }
                if !ALLOW_FOLLOWUP.load(Ordering::SeqCst) {
                    println!("[*] Алиса закончила ответ. Диалог завершён — ожидание слова «Алиса».");
                    unduck_music();
                    set_ring("off");
                    set_alice_busy(false);
                    let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
                    state = "WAITING_WAKEWORD";
                    is_followup_turn = false;
                    followup_turns = 0;
                    continue;
                }
                if followup_turns >= 5 {
                    println!("[*] Алиса закончила ответ. Диалог завершён (достигнут предел реплик).");
                    unduck_music();
                    set_ring("off");
                    set_alice_busy(false);
                    let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
                    followup_turns = 0;
                    state = "WAITING_WAKEWORD";
                    continue;
                }
                println!("[*] Алиса закончила ответ. Слушаю продолжение (окно 5.0 с)...");
                unduck_music();
                set_ring("listen");
                set_alice_busy(false);
                let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
                sleep(Duration::from_millis(250)).await;
                while pcm_rx.try_recv().is_ok() {}
                audio_pre_buffer.clear();
                followup_deadline = Instant::now() + FOLLOWUP_WINDOW;
                followup_guard_until = Instant::now() + Duration::from_millis(600);
                followup_speech_chunks = 0;
                state = "FOLLOWUP_LISTEN";
                continue;
            }

            // Прерывание (Barge-in) только по касанию или явному «Алиса».
            // Энергетическое прерывание убрано: телевизор/разговор в комнате
            // давали тот же crest и заставляли колонку отвечать на случайные слова.
            if touch_woke || local_wake {
                if touch_woke {
                    println!("\n[!] ПРЕРЫВАНИЕ КАСАНИЕМ ПАНЕЛИ.");
                } else {
                    println!("\n[!] ПРЕРЫВАНИЕ ГОЛОСОМ: «Алиса» во время ответа.");
                }
                stop_speech();
                duck_music();
                set_alice_busy(true);
                set_ring("listen");

                // Сохраняем начало фразы, которой пользователь перебил Алису.
                // Раньше эти чанки выбрасывались, и команда часто терялась.
                let mut seed: VecDeque<Vec<u8>> = audio_pre_buffer.clone();
                while let Ok(chunk) = pcm_rx.try_recv() {
                    if seed.len() >= 60 {
                        seed.pop_front();
                    }
                    seed.push_back(chunk);
                }
                pending_seed = seed.into_iter().collect();
                audio_pre_buffer.clear();
                state = "RECORDING_COMMAND";
                continue;
            }
            continue;
        }

        // -------------------------------------------------------------------
        // State 2: FOLLOWUP_LISTEN (Слушаем продолжение диалога)
        // -------------------------------------------------------------------
        if state == "FOLLOWUP_LISTEN" {
            if Instant::now() >= followup_deadline {
                println!("[*] Диалог завершен: продолжения нет. Возврат в ожидание.");
                unduck_music();
                set_ring_idle();
                set_alice_busy(false);
                let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
                state = "WAITING_WAKEWORD";
                is_followup_turn = false;
                followup_turns = 0;
                followup_speech_chunks = 0;
                while pcm_rx.try_recv().is_ok() {}
                audio_pre_buffer.clear();
                continue;
            }

            // Активация по явному «Алиса» или касанию верхней панели
            if activated {
                println!("[!] Активация продолжения диалога по триггеру «Алиса» / сенсору!");
                duck_music();
                set_alice_busy(true);
                set_ring("listen");
                pending_seed = audio_pre_buffer.iter().cloned().collect();
                audio_pre_buffer.clear();
                is_followup_turn = true;
                state = "RECORDING_COMMAND";
                continue;
            }

            // Первые 700 мс после ответа игнорируем звук (эхо спикера / реверберация комнаты)
            if Instant::now() < followup_guard_until {
                continue;
            }

            // Продолжение диалога: уверенная речь или шёпот (100 мс устойчиво — отсекает стук клавиш)
            let followup_threshold = (noise_floor * 1.70 + 130.0).max(680.0);
            let (f_active, f_rms, f_crest) = is_vad_active_frame(&samples, noise_floor, followup_threshold);
            if f_active {
                followup_speech_chunks += 1;
                if followup_speech_chunks >= 5 { // 100 мс устойчивой речи
                    println!("[!] Продолжение диалога: голос зафиксирован (RMS={:.0}, th={:.0}, crest={:.1})", f_rms, followup_threshold, f_crest);
                    duck_music();
                    set_alice_busy(true);
                    set_ring("listen");
                    // Забираем чанки из pre-buffer, чтобы не обрезать первое слово фразы
                    pending_seed = audio_pre_buffer.iter().cloned().collect();
                    audio_pre_buffer.clear();
                    is_followup_turn = true;
                    followup_turns += 1;
                    followup_speech_chunks = 0;
                    state = "RECORDING_COMMAND";
                    continue;
                }
            } else {
                followup_speech_chunks = 0;
            }
            continue;
        }

        // -------------------------------------------------------------------
        // State 3: WAITING_WAKEWORD
        // -------------------------------------------------------------------
        if state == "WAITING_WAKEWORD" {
            if is_muted {
                let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
                continue;
            }
            if activated {
                if local_wake {
                    println!("\n[!] АКТИВАЦИЯ: wake word «Алиса».");
                } else {
                    println!("\n[!] АКТИВАЦИЯ ПО КАСАНИЮ ВЕРХНЕЙ ПАНЕЛИ!");
                    // Гасим акустический щелчок от пальца по пластику корпуса
                    sleep(Duration::from_millis(250)).await;
                    while pcm_rx.try_recv().is_ok() {}
                    audio_pre_buffer.clear();
                }
                set_alice_busy(true);
                let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
                duck_music();
                set_ring("listen");
                // Сохраняем preacher-чанки и НЕ выбрасываем уже пришедший PCM:
                // иначе «Алиса привет» теряет вторую часть фразы.
                pending_seed = audio_pre_buffer.iter().cloned().collect();
                audio_pre_buffer.clear();
                is_followup_turn = false;
                followup_turns = 0;
                state = "RECORDING_COMMAND";
                continue;
            }

            continue;
        }

        // -------------------------------------------------------------------
        // State 4: RECORDING_COMMAND (User is speaking their command)
        // -------------------------------------------------------------------
        if state == "RECORDING_COMMAND" {
            // Кольцо уже переведено в listen блоком активации/прерывания.
            // Повторная команда сбрасывала бы анимацию на первый кадр.
            let t_record_start = Instant::now();

            // Заранее устанавливаем ДВА WebSocket, пока пользователь произносит команду:
            // один для ASR, второй для Vins. Раньше Vins-канал открывался только после
            // ASR, и cold-connect съедал ~20 с — ответ приходил через 21 с после активации.
            let up_asr = uniproxy.clone();
            let warm_ws_task = tokio::spawn(async move {
                up_asr.connect_and_sync().await
            });
            let up_vins = uniproxy.clone();
            let warm_vins_ws_task = tokio::spawn(async move {
                up_vins.connect_and_sync().await
            });

            let mut command_chunks: Vec<Vec<u8>> = Vec::with_capacity(750);
            if pending_seed.len() > 45 {
                let drop_n = pending_seed.len() - 45;
                pending_seed.drain(..drop_n);
            }
            let initial_seed: Vec<Vec<u8>> = pending_seed.drain(..).collect();

            let media_active = MUSIC_PLAYING.load(Ordering::SeqCst) || RADIO_ACTIVE.load(Ordering::SeqCst);
            let allow_whisper = AUTO_WHISPER.load(Ordering::SeqCst) && !media_active;
            // After duck_music() drops music to ~21%, do not keep pre-duck music floor
            // pinned high, otherwise quiet word endings ("дела", "волну", "20") get chopped off.
            let rec_floor = if media_active {
                (noise_floor * 0.55).max(160.0)
            } else {
                noise_floor
            };
            let cmd_speech_threshold = if media_active {
                (rec_floor * 1.65 + 90.0).max(440.0)
            } else {
                (rec_floor * 1.45 + 80.0).max(340.0)
            };
            let base_silence_threshold = if media_active {
                (rec_floor * 1.35 + 70.0).max(380.0)
            } else {
                (rec_floor * 1.25 + 60.0).max(300.0)
            };

            let trailing_speech_chunks = initial_seed
                .iter()
                .rev()
                .take(8)
                .filter(|chunk| {
                    let s = decode_chunk_samples(chunk);
                    is_vad_active_frame_with_whisper(&s, noise_floor, cmd_speech_threshold, allow_whisper).0
                })
                .count();

            let mut speech_consecutive: usize = 0;
            let mut silence_chunks: usize = 0;
            let mut active_burst_chunks: usize = 0;
            let mut speech_rms_ema: f32 = 0.0;
            let mut speech_frames_total: usize = 0;
            let mut post_trigger_speech_chunks: usize = 0;
            let mut post_trigger_start_idx: usize = 0;
            // Если речь продолжалась слитно без паузы (хвост пребуфера активен)
            let mut user_started_speaking = trailing_speech_chunks >= 4;
            let mut heard_speech = false;

            let mut pre_roll: VecDeque<Vec<u8>> = VecDeque::with_capacity(20);
            for chunk in initial_seed.iter().rev().take(12).rev() {
                pre_roll.push_back(chunk.clone());
            }

            let wait_window_deadline = Instant::now() + COMMAND_LISTEN_WINDOW;
            let mut listen_deadline;
            if user_started_speaking {
                for chunk in &initial_seed {
                    let s = decode_chunk_samples(chunk);
                    let (act, r, _) = is_vad_active_frame_with_whisper(&s, noise_floor, cmd_speech_threshold, allow_whisper);
                    if act {
                        speech_frames_total += 1;
                        speech_rms_ema = if speech_rms_ema == 0.0 {
                            r
                        } else {
                            0.85 * speech_rms_ema + 0.15 * r
                        };
                    }
                }
                command_chunks.extend(initial_seed.into_iter());
                post_trigger_start_idx = command_chunks.len();
                listen_deadline = Instant::now() + Duration::from_secs(20);
                println!("[*] Речь продолжается непрерывно ({} чанков в конце) — ведём запись команды.", trailing_speech_chunks);
            } else {
                // Пользователь сделал паузу после wake word:
                // слушаем сначала 5 секунд до тех пор, пока пользователь не начнет говорить!
                listen_deadline = wait_window_deadline;
                println!("[*] Ожидание команды: слушаю сначала 5 секунд (до начала речи)...");
            }

            while Instant::now() < listen_deadline {
                let remaining = listen_deadline.saturating_duration_since(Instant::now());
                let wait = remaining.min(Duration::from_millis(100));
                match tokio::time::timeout(wait, pcm_rx.recv()).await {
                    Ok(Some(next_chunk)) => {
                        let cur_samples = decode_chunk_samples(&next_chunk);
                        let (is_active, cur_rms, cur_crest) =
                            is_vad_active_frame_with_whisper(&cur_samples, noise_floor, cmd_speech_threshold, allow_whisper);

                        if !user_started_speaking {
                            if pre_roll.len() >= 20 {
                                pre_roll.pop_front();
                            }
                            pre_roll.push_back(next_chunk.clone());

                            if is_active {
                                speech_consecutive += 1;
                                if speech_consecutive >= 3 { // 60 мс речи + 400 мс pre_roll сохраняют мягкие согласные старта («х», «ф», «в»)
                                    user_started_speaking = true;
                                    post_trigger_start_idx = command_chunks.len();
                                    command_chunks.extend(pre_roll.drain(..));
                                    listen_deadline = Instant::now() + Duration::from_secs(20);
                                    silence_chunks = 0;
                                    active_burst_chunks = 3;
                                    post_trigger_speech_chunks = 3;
                                    speech_rms_ema = cur_rms;
                                    speech_frames_total = 1;
                                    println!("[*] Начало команды зафиксировано (RMS={:.0}, th={:.0}, crest={:.1}). Слушаю до паузы в 1с...", cur_rms, cmd_speech_threshold, cur_crest);
                                }
                            } else {
                                speech_consecutive = 0;
                            }
                        } else {
                            command_chunks.push(next_chunk);
                            if is_active {
                                post_trigger_speech_chunks += 1;
                                speech_frames_total += 1;
                                speech_rms_ema = if speech_rms_ema == 0.0 {
                                    cur_rms
                                } else {
                                    0.85 * speech_rms_ema + 0.15 * cur_rms
                                };
                                active_burst_chunks += 1;
                                if active_burst_chunks >= 3 {
                                    silence_chunks = 0;
                                } else if active_burst_chunks >= 2 {
                                    silence_chunks = silence_chunks.saturating_sub(15);
                                }
                            } else {
                                active_burst_chunks = 0;
                                // Понижаем порог тишины для шёпота, чтобы паузы внутри шёпота не резались,
                                // но уверенная тишина в 1.2с всегда завершала фразу (и не резала концы слов).
                                let voice_floor = if media_active {
                                    340.0
                                } else if speech_frames_total >= 5 {
                                    (speech_rms_ema * 0.16).clamp(200.0, 360.0)
                                } else {
                                    240.0
                                };
                                let adaptive_silence_th = base_silence_threshold.min((speech_rms_ema * 0.72).max(240.0)).max(voice_floor);
                                if cur_rms <= adaptive_silence_th || cur_crest >= 4.2 || is_impulsive_click(&cur_samples, cur_crest) {
                                    silence_chunks += 1;
                                } else {
                                    silence_chunks = silence_chunks.saturating_sub(1);
                                }
                                let tail_chunks = 60; // 1.2 с паузы (не режет короткие слова в конце)
                                if silence_chunks >= tail_chunks {
                                    // Если после wake word не было реальной речи (только хвост «Алиса»),
                                    // не отправляем пустоту в ASR, а даём договорить остаток окна 5с!
                                    if post_trigger_speech_chunks < 5 && Instant::now() < wait_window_deadline {
                                        println!("[*] Хвост wake-word без команды ({} пост-чанков) — продолжаю ожидание команды...", post_trigger_speech_chunks);
                                        user_started_speaking = false;
                                        command_chunks.clear();
                                        post_trigger_start_idx = 0;
                                        silence_chunks = 0;
                                        speech_consecutive = 0;
                                        listen_deadline = wait_window_deadline;
                                    } else if command_chunks.len() >= 25 && post_trigger_speech_chunks >= 5 {
                                        println!("[*] VAD: Конец фразы зафиксирован по паузе в 1.0 с ({} чанков, ~{:.1}с, floor={:.0}).", command_chunks.len(), (command_chunks.len() as f32) * 0.02, adaptive_silence_th);
                                        println!("[Latency] VAD: {} ms после активации", t_record_start.elapsed().as_millis());
                                        heard_speech = true;
                                        break;
                                    }
                                }
                            }
                        }
                        if command_chunks.len() >= 750 {
                            println!("[*] Достигнут максимум длины команды (15 с).");
                            heard_speech = true;
                            break;
                        }
                    }
                    _ => { /* нет чанка — продолжаем ждать до дедлайна */ }
                }
            }

            if !heard_speech {
                println!("[*] Окно ожидания команды истекло (тишина 5 с) — возврат в режим ожидания.");
                reset_to_waiting(&mut state);
                is_followup_turn = false;
                while pcm_rx.try_recv().is_ok() {}
                audio_pre_buffer.clear();
                continue;
            }

            set_ring("think");
            println!("[*] Распознавание команды через Yandex Cloud ASR (с предварительно прогретым каналом)...");

            let pre_ws = match warm_ws_task.await {
                Ok(Ok(w)) => Some(w),
                _ => None,
            };
            // Второй канал греется параллельно с ASR, чтобы Vins не делал
            // холодный TLS-handshake после распознавания.
            let vins_ws = match warm_vins_ws_task.await {
                Ok(Ok(w)) => Some(w),
                _ => None,
            };

            let analysis_slice = if post_trigger_start_idx < command_chunks.len()
                && command_chunks.len() - post_trigger_start_idx >= 12
            {
                &command_chunks[post_trigger_start_idx..]
            } else {
                &command_chunks[..]
            };
            let whisper_verdict = classify_utterance_whisper(analysis_slice, noise_floor);
            let turn_whisper = AUTO_WHISPER.load(Ordering::SeqCst) && whisper_verdict.is_whisper;
            if whisper_verdict.active_frames >= 5 {
                println!(
                    "[WhisperDetect] frames={} rms_p75={:.0} floor={:.0} zcr={:.3} diff={:.3} voice={:.3} -> {}",
                    whisper_verdict.active_frames,
                    whisper_verdict.rms_p75,
                    noise_floor,
                    whisper_verdict.med_zcr,
                    whisper_verdict.med_diff,
                    whisper_verdict.med_voicing,
                    if turn_whisper { "WHISPER" } else { "NORMAL" }
                );
            }

            let t_asr = Instant::now();
            match uniproxy.recognize_pcm_stream(&command_chunks, pre_ws).await {
                Ok(raw_text) => {
                    println!("[Latency] ASR: {} ms", t_asr.elapsed().as_millis());
                    println!("[ASR Raw]: «{}»", raw_text);
                    let cmd = clean_alice_prompt(&raw_text.to_lowercase());
                    let is_noise_word = cmd == "а" || cmd == "э" || cmd == "мм" || cmd == "угу" 
                        || cmd == "ну" || cmd == "а д" || cmd == "да" || cmd == "д" || cmd == "хм";

                    // В режиме продолжения диалога короткие подтверждения («да», «нет», «давай», «хорошо») — это нормальные ответы
                    let is_followup_answer = is_followup_turn && (cmd == "да" || cmd == "нет" || cmd == "давай" || cmd == "хорошо");

                    // Проверка на ложные обращения к Борису / Ларисе
                    if is_boris_or_false_wake(&raw_text) && !is_alice_wake(&raw_text) {
                        println!("[Alice] Отфильтровано обращение «{}» (Борис / Лариса) — возврат в режим ожидания.", raw_text);
                        reset_to_waiting(&mut state);
                        is_followup_turn = false;
                        continue;
                    }

                    if cmd.is_empty() || (is_noise_word && !is_followup_answer && !is_alice_wake(&raw_text)) {
                        if !is_noise_word && is_alice_wake(&raw_text) {
                            println!("[Alice] Обращение «Алиса» без команды. Отвечаем через Vins и ждём продолжения...");
                            TASK_WHISPER
                                .scope(std::cell::Cell::new(turn_whisper), async {
                                    speak_dynamic_reply(
                                        "Привет",
                                        "Слушаю вас",
                                        &uniproxy,
                                        vins_ws,
                                        &mut speech_end_time,
                                        &mut state,
                                    )
                                    .await;
                                })
                                .await;
                            is_followup_turn = false;
                            // v24: не открываем follow-up во время TTS. Специфический
                            // finished-блок сделает это после реального конца речи.
                            continue;
                        }
                        println!("[*] Отфильтрован шум / фоновый бубнёж: «{}» — возврат в ожидание.", raw_text);
                        reset_to_waiting(&mut state);
                        is_followup_turn = false;
                        continue;
                    }
                    println!("[ASR Команда]: «{}»", cmd);
                    let was_followup = is_followup_turn;
                    is_followup_turn = false;
                    set_allow_followup(false);
                    TASK_WHISPER
                        .scope(std::cell::Cell::new(turn_whisper), async {
                            execute_command(&cmd, &uniproxy, vins_ws, was_followup, &mut speech_end_time, &mut state).await;
                        })
                        .await;
                }
                Err(e) => {
                    eprintln!("[ASR Error]: {e}");
                    reset_to_waiting(&mut state);
                    is_followup_turn = false;
                }
            }
            while let Ok(chunk) = pcm_rx.try_recv() {
                if audio_pre_buffer.len() >= 60 {
                    audio_pre_buffer.pop_front();
                }
                audio_pre_buffer.push_back(chunk);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// 10. Command Classifier & Execution
// ---------------------------------------------------------------------------
/// Расстояние Левенштейна (для коротких слов, DP посимвольно).
fn levenshtein(a: &str, b: &str) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    let mut cur = vec![0usize; b.len() + 1];
    for i in 1..=a.len() {
        cur[0] = i;
        for j in 1..=b.len() {
            let cost = if a[i - 1] == b[j - 1] { 0 } else { 1 };
            cur[j] = (prev[j] + 1).min(cur[j - 1] + 1).min(prev[j - 1] + cost);
        }
        std::mem::swap(&mut prev, &mut cur);
    }
    prev[b.len()]
}

/// Похоже ли слово на «алиса» с учётом ошибок распознавания.
fn is_wake_like(word: &str) -> bool {
    if matches!(
        word,
        "алиса" | "алису" | "алисе" | "алисой" | "алисочка" | "алисон" | "алис" | "алиска"
    ) {
        return true;
    }
    // Опечатки ASR: «алисса», «алисаа», «аллиса», «алиса́» и т.п.
    let len = word.chars().count();
    if (5..=8).contains(&len) {
        return levenshtein(word, "алиса") <= 1;
    }
    false
}

/// Проверка обращения к Алисе ПО СЛОВАМ (не подстрокой) и только в начале фразы.
/// Раньше `contains("алис")` ловило любое слово с этими буквами — колонка
/// просыпалась на всё подряд.
fn is_alice_wake(text: &str) -> bool {
    let lower = text.to_lowercase().replace('ё', "е");
    lower
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .take(3)
        .any(is_wake_like)
}

/// Распознавание ложных вызовов на «Борис / Бориса / Лариса»
fn is_boris_or_false_wake(text: &str) -> bool {
    let lower = text.to_lowercase().replace('ё', "е");
    let words: Vec<&str> = lower
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .collect();

    if words.is_empty() {
        return false;
    }

    let boris_patterns = [
        "борис", "бориса", "борису", "борисом", "борисе",
        "боря", "боре", "борю", "борей", "борька", "борьки", "борьке", "борьку",
        "боречка", "боренька",
        "барис", "бариса", "барису", "барисом",
        "борисыч", "барисыч", "борисов", "борисова",
        "лариса", "ларису", "ларисе", "ларисой", "лариска", "ларисочка",
        "ириса", "ириска", "барбарис", "барбариса"
    ];

    if words.len() <= 2 {
        for w in &words {
            if boris_patterns.contains(w) {
                return true;
            }
            let len = w.chars().count();
            if (4..=7).contains(&len) {
                if levenshtein(w, "борис") <= 1 || levenshtein(w, "бориса") <= 1 || levenshtein(w, "лариса") <= 1 {
                    return true;
                }
            }
        }
    }

    let first = words[0];
    if boris_patterns.contains(&first) {
        return true;
    }
    let first_len = first.chars().count();
    if (4..=7).contains(&first_len) {
        if levenshtein(first, "борис") <= 1 || levenshtein(first, "бориса") <= 1 || levenshtein(first, "лариса") <= 1 {
            return true;
        }
    }

    false
}

/// Надёжное распознавание команд остановки. ASR часто выдаёт «стоп.»,
/// «стоп!», «алиса стоп», «хватит уже» — старое точное сравнение это
/// пропускало, и фраза уходила в облачный Vins вместо локального stop.
fn is_stop_command(text: &str) -> bool {
    let lower = text.trim().to_lowercase().replace('ё', "е");
    let words: Vec<String> = lower
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(|w| w.to_string())
        .collect();
    if words.is_empty() || words.len() > 4 {
        return false;
    }
    let stop_words = ["стоп", "молчи", "замолчи", "тихо", "отмена", "хватит", "стопить"];
    words.iter().any(|w| {
        if stop_words.contains(&w.as_str()) {
            return true;
        }
        // Опечатки ASR: «стопп», «стоооп», «хва тит» не должны ломать stop.
        let len = w.chars().count();
        (4..=8).contains(&len)
            && stop_words
                .iter()
                .any(|s| levenshtein(w, s) <= 1)
    })
}

fn clean_alice_prompt(raw: &str) -> String {
    let lower = raw.trim().to_lowercase().replace('ё', "е");
    // Отбрасываем ведущее wake-слово (и 1-2 случайных фоновых предслова из pre-buffer до «Алисы»).
    let words: Vec<&str> = lower.split_whitespace().collect();
    let wake_pos = words
        .iter()
        .take(3)
        .rposition(|w| {
            let clean: String = w.chars().filter(|c| c.is_alphanumeric()).collect();
            is_wake_like(&clean)
        });
    let start = match wake_pos {
        Some(idx) => {
            let mut next = idx + 1;
            while next < words.len() {
                let clean: String = words[next].chars().filter(|c| c.is_alphanumeric()).collect();
                if is_wake_like(&clean) {
                    next += 1;
                } else {
                    break;
                }
            }
            next
        }
        None => 0,
    };
    words[start..]
        .join(" ")
        .trim_matches(|c: char| c == ',' || c == '.' || c == '?' || c == '!' || c == ' ')
        .to_string()
}

/// Живой ответ через Yandex Vins. Локальная фраза используется только если
/// интернет недоступен — обычные реплики больше не берутся из захардкоженного списка.
async fn speak_dynamic_reply(
    prompt: &str,
    fallback: &str,
    uniproxy: &UniproxySession,
    vins_ws: Option<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>>,
    speech_end_time: &mut Instant,
    state: &mut &'static str,
) {
    set_alice_busy(true);
    set_ring("think");
    let reply_tx = spawn_speech_stream(SAMPLE_RATE_PLAY);
    match uniproxy.ask_vins_and_stream(prompt, reply_tx, vins_ws, false).await {
        Ok(res) => {
            println!("[Dynamic] Vins: «{}» (запрос: «{prompt}», PCM {:.2} с, отыграно {:.2} с)",
                     res.reply, res.duration.as_secs_f32(), res.played_so_far.as_secs_f32());
            if res.has_pause {
                stop_radio();
                pause_music();
            }
            if res.has_music {
                if let Some(tid) = res.track_id {
                    start_yandex_music(&format!("play:{tid}"));
                } else {
                    start_yandex_music("wave");
                }
            }
            set_allow_followup(res.allow_followup);
            let remaining = res.duration.saturating_sub(res.played_so_far);
            *speech_end_time = Instant::now() + remaining + Duration::from_millis(200);
            *state = "SPEAKING";
        }
        Err(e) => {
            eprintln!("[Dynamic] Vins недоступен ({e}); локальный ответ «{fallback}».");
            set_allow_followup(fallback == "Слушаю вас");
            speak_text(fallback, uniproxy, speech_end_time, state).await;
        }
    }
}

async fn execute_command(
    cmd: &str,
    uniproxy: &UniproxySession,
    mut warm_ws: Option<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>>,
    is_followup: bool,
    speech_end_time: &mut Instant,
    state: &mut &'static str,
) {
    // 0. Stop ringing alarm or timer
    if ALARM_RINGING.load(Ordering::SeqCst) {
        println!("[Timer/Alarm] Остановка по голосовой команде: «{cmd}».");
        ALARM_RINGING.store(false, Ordering::SeqCst);
        let _ = Command::new("killall").args(["-9", "paplay"]).status();
        set_ring("night_off");
        set_ring("off");
        set_alice_busy(false);
        let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
        *state = "WAITING_WAKEWORD";
        return;
    }

    // 0.05 Feature 5: reminders («напомни мне через N минут …»)
    if let Some((secs, what)) = parse_reminder_command(cmd) {
        let deadline = Instant::now() + Duration::from_secs(secs);
        *LOCAL_TIMER.lock().unwrap() = Some(ActiveTimer {
            label: format!("напомнить:{what}"),
            total_secs: secs,
            deadline,
            announce: Some(what.clone()),
        });
        persist_timer_state();
        println!("[Reminder] Напоминание через {secs} сек: «{what}»");
        speak_text(&format!("Напомню через {secs} секунд: {what}."), uniproxy, speech_end_time, state).await;
        return;
    }

    // 0.1 Local Timers
    if let Some(action) = parse_timer_command(cmd) {
        match action {
            TimerAction::Set(secs, label) => {
                let deadline = Instant::now() + Duration::from_secs(secs);
                *LOCAL_TIMER.lock().unwrap() = Some(ActiveTimer {
                    label: label.clone(),
                    total_secs: secs,
                    deadline,
                    announce: if label.starts_with("напомнить:") {
                        Some(label.trim_start_matches("напомнить:").to_string())
                    } else {
                        None
                    },
                });
                persist_timer_state();
                println!("[Timer] Установлен таймер на {label} ({secs} сек)");
                speak_text(&format!("Установила таймер на {label}."), uniproxy, speech_end_time, state).await;
                return;
            }
            TimerAction::Status => {
                let rem_opt = LOCAL_TIMER.lock().unwrap().as_ref().map(|t| {
                    let now = Instant::now();
                    if t.deadline > now {
                        t.deadline.duration_since(now).as_secs()
                    } else {
                        0
                    }
                });
                if let Some(rem) = rem_opt {
                    let m = (rem / 60) as u32;
                    let s = (rem % 60) as u32;
                    let m_str = plural_russian(m, "минута", "минуты", "минут");
                    let s_str = plural_russian(s, "секунда", "секунды", "секунд");
                    let text = if m > 0 && s > 0 {
                        format!("Осталось {m_str} и {s_str}.")
                    } else if m > 0 {
                        format!("Осталось {m_str}.")
                    } else {
                        format!("Осталось {s_str}.")
                    };
                    speak_text(&text, uniproxy, speech_end_time, state).await;
                } else {
                    speak_text("Активных таймеров нет.", uniproxy, speech_end_time, state).await;
                }
                return;
            }
            TimerAction::Cancel => {
                *LOCAL_TIMER.lock().unwrap() = None;
                persist_timer_state();
                println!("[Timer] Таймер отменён.");
                speak_text("Таймер отменён.", uniproxy, speech_end_time, state).await;
                return;
            }
        }
    }

    // 0.2 Local Alarms
    if let Some(action) = parse_alarm_command(cmd) {
        match action {
            AlarmAction::Set(h, m, time_str) => {
                let diff = calculate_alarm_diff_secs(h, m);
                let deadline = Instant::now() + Duration::from_secs(diff);
                *LOCAL_ALARM.lock().unwrap() = Some(ActiveAlarm {
                    time_str: time_str.clone(),
                    target_hour: h,
                    target_minute: m,
                    deadline,
                });
                persist_timer_state();
                println!("[Alarm] Установлен будильник на {time_str} (через {diff} сек)");
                speak_text(&format!("Будильник установлен на {time_str}."), uniproxy, speech_end_time, state).await;
                return;
            }
            AlarmAction::Status => {
                let rem_opt = LOCAL_ALARM.lock().unwrap().as_ref().map(|a| {
                    let now = Instant::now();
                    let diff = if a.deadline > now {
                        a.deadline.duration_since(now).as_secs()
                    } else {
                        0
                    };
                    (a.time_str.clone(), diff)
                });
                if let Some((t_str, diff)) = rem_opt {
                    let h = (diff / 3600) as u32;
                    let m = ((diff % 3600) / 60) as u32;
                    let h_str = plural_russian(h, "час", "часа", "часов");
                    let m_str = plural_russian(m, "минута", "минуты", "минут");
                    let text = if h > 0 {
                        format!("Будильник на {t_str} сработает через {h_str} и {m_str}.")
                    } else {
                        format!("Будильник на {t_str} сработает через {m_str}.")
                    };
                    speak_text(&text, uniproxy, speech_end_time, state).await;
                } else {
                    speak_text("Активных будильников нет.", uniproxy, speech_end_time, state).await;
                }
                return;
            }
            AlarmAction::Cancel => {
                *LOCAL_ALARM.lock().unwrap() = None;
                persist_timer_state();
                println!("[Alarm] Будильник отменён.");
                speak_text("Будильник отменён.", uniproxy, speech_end_time, state).await;
                return;
            }
        }
    }

    // 0.3 Bluetooth Speaker Controls
    if cmd.contains("блютуз") || cmd.contains("bluetooth") {
        if cmd.contains("выключи") || cmd.contains("отключи") || cmd.contains("выруби") {
            disable_bluetooth();
            println!("[BT] Блютуз выключен.");
            speak_text("Блютуз выключен.", uniproxy, speech_end_time, state).await;
            return;
        } else if cmd.contains("статус") || cmd.contains("состояние") {
            let st = get_bluetooth_status();
            speak_text(&st, uniproxy, speech_end_time, state).await;
            return;
        } else if cmd.contains("включи") || cmd.contains("подключи") || cmd.contains("режим") || cmd == "блютуз" || cmd == "bluetooth" {
            let reply = enable_bluetooth();
            println!("[BT] {reply}");
            speak_text(&reply, uniproxy, speech_end_time, state).await;
            return;
        }
    }

    // 0.4 Whisper Mode & Auto-Whisper Controls
    if cmd.contains("автошёпот") || cmd.contains("автошепот")
        || ((cmd.contains("автомат") || cmd.contains("сам")) && (cmd.contains("шёпот") || cmd.contains("шепот")))
    {
        let off = cmd.contains("выключи") || cmd.contains("отключи") || cmd.contains("убери") || cmd.contains("не надо");
        persist_auto_whisper(!off);
        if off {
            set_task_whisper(false);
            println!("[Whisper] Авто-шёпот выключен.");
            speak_text("Автоматический шёпот выключен.", uniproxy, speech_end_time, state).await;
        } else {
            println!("[Whisper] Авто-шёпот включён.");
            speak_text("Включила автошёпот. Буду отвечать шёпотом, если вы заговорите шёпотом.", uniproxy, speech_end_time, state).await;
        }
        return;
    }
    if cmd.contains("шёпот") || cmd.contains("шепот") || cmd.contains("шепчи") {
        if cmd.contains("выключи") || cmd.contains("хватит") || cmd.contains("обычн") || cmd.contains("нормальн") || cmd.contains("отключи") {
            WHISPER_MODE.store(false, Ordering::SeqCst);
            set_task_whisper(false);
            println!("[Whisper] Режим шёпота выключен.");
            speak_text("Договорились, говорю обычным голосом.", uniproxy, speech_end_time, state).await;
            return;
        } else {
            WHISPER_MODE.store(true, Ordering::SeqCst);
            println!("[Whisper] Режим шёпота включен.");
            speak_text("Хорошо, теперь я буду шептать.", uniproxy, speech_end_time, state).await;
            return;
        }
    }
    if cmd.contains("обычный голос") || cmd.contains("говори нормально") {
        WHISPER_MODE.store(false, Ordering::SeqCst);
        set_task_whisper(false);
        println!("[Whisper] Режим шёпота выключен.");
        speak_text("Договорились, говорю обычным голосом.", uniproxy, speech_end_time, state).await;
        return;
    }

    // 0.4.1 Приветствия и small talk идут через Vins: ответ Live/интернет,
    // локальная фраза остаётся только как fallback без сети.
    let is_greeting = matches!(
        cmd,
        "привет" | "приветик" | "здравствуй" | "здравствуйте" | "хай"
            | "добрый день" | "добрый вечер" | "доброе утро"
            | "как дела" | "как ты" | "спасибо" | "благодарю"
    );
    if is_greeting {
        // Vins ждёт естественную реплику пользователя. Инструкции в text
        // («Ответь коротко…») он не понимает и возвращает служебный отказ.
        speak_dynamic_reply(cmd, "Привет!", uniproxy, warm_ws.take(), speech_end_time, state).await;
        return;
    }

    // 0.5 Voice Microphone Controls ("выключи микрофон", "отключи микрофон", "выруби микрофон")
    if cmd.contains("выключи микрофон") || cmd.contains("отключи микрофон")
        || cmd.contains("заглуши микрофон") || cmd.contains("выруби микрофон")
        || cmd.contains("выключить микрофон") || cmd.contains("отключить микрофон")
        || cmd.contains("поставь микрофон на паузу") || cmd.contains("не слушай")
        || cmd.contains("выключи свой микрофон")
    {
        println!("[Voice Command] Выключение микрофона по голосовой команде.");
        speak_text("Выключаю микрофон. Чтобы включить его снова, нажмите кнопку микрофона на колонке.", uniproxy, speech_end_time, state).await;
        apply_mic_mute(true, false);
        return;
    }

    if cmd.contains("статус микрофона") || cmd.contains("микрофон включен") || cmd.contains("микрофон работает") {
        speak_text("Микрофон включен и работает в штатном режиме.", uniproxy, speech_end_time, state).await;
        return;
    }

    // 0. Radio / Music Stop & Pause
    let media_active = MUSIC_PLAYING.load(Ordering::SeqCst) || RADIO_ACTIVE.load(Ordering::SeqCst);
    if cmd.contains("радио")
        && (cmd.contains("выключ") || cmd.contains("останов") || cmd.contains("заглуш")
            || cmd.contains("прекрат") || cmd.contains("стоп") || cmd.contains("хватит") || cmd.contains("выруб"))
    {
        println!("[Radio] Выключение радио по голосовой команде.");
        stop_speech();
        stop_radio();
        send_music_cmd("stop");
        reset_to_waiting(state);
        return;
    }

    // 1. Voice Mute ("молчи", "замолчи", "тихо", "стоп", "хватит", "отмена")
    if is_stop_command(&cmd)
        || (media_active && matches!(cmd, "выключи" | "отключи" | "останови" | "выруби"))
    {
        println!("[Audio] Команда остановки речи и звука.");
        stop_speech();
        stop_radio();
        pause_music();
        reset_to_waiting(state);
        return;
    }

    // 2. Music / Radio Stop & Pause
    if cmd.contains("останови") || cmd.contains("пауз") || cmd.contains("выключи музык")
        || cmd.contains("выключи трек") || cmd.contains("выключи песн") || cmd.contains("выключи звук")
        || cmd.contains("стоп музык") || cmd.contains("останови трек")
        || cmd.contains("останови песн") || cmd.contains("хватит музык")
        || cmd.contains("заглуши") || cmd.contains("выруби")
    {
        println!("[Music] Остановка воспроизведения.");
        stop_speech();
        stop_radio();
        pause_music();
        reset_to_waiting(state);
        return;
    }

    // 3. Fast Local Time (0 latency)
    if cmd.contains("сколько времени") || cmd.contains("который час") || cmd.contains("скажи время") {
        let (hours, mins, _) = get_local_h_m_s();
        let h_str = plural_russian(hours, "час", "часа", "часов");
        let m_str = plural_russian(mins, "минута", "минуты", "минут");
        let text = if mins > 0 {
            format!("Сейчас {h_str} {m_str}.")
        } else {
            format!("Сейчас ровно {h_str}.")
        };
        speak_text_with_ws(&text, uniproxy, warm_ws.take(), speech_end_time, state).await;
        return;
    }

    // 4. Volume Voice Controls
    if cmd.contains("громче") || cmd.contains("прибавь") {
        let new_vol = (CURRENT_VOLUME.load(Ordering::SeqCst) + 10).min(100);
        set_volume_level(new_vol);
        speak_text_with_ws(&format!("Громкость {new_vol} процентов."), uniproxy, warm_ws.take(), speech_end_time, state).await;
        return;
    }

    if cmd.contains("тише") || cmd.contains("убавь") {
        let new_vol = CURRENT_VOLUME.load(Ordering::SeqCst).saturating_sub(10);
        set_volume_level(new_vol);
        speak_text_with_ws(&format!("Громкость {new_vol} процентов."), uniproxy, warm_ws.take(), speech_end_time, state).await;
        return;
    }

    if cmd.contains("громкость") {
        let mut target = None;
        for token in cmd.split_whitespace() {
            if let Ok(v) = token.parse::<u32>() {
                target = Some(v.min(100));
                break;
            }
            match token {
                "ноль" => { target = Some(0); break; }
                "десять" => { target = Some(10); break; }
                "двадцать" => { target = Some(20); break; }
                "тридцать" => { target = Some(30); break; }
                "сорок" => { target = Some(40); break; }
                "пятьдесят" => { target = Some(50); break; }
                "шестьдесят" => { target = Some(60); break; }
                "семьдесят" => { target = Some(70); break; }
                "восемьдесят" => { target = Some(80); break; }
                "девяносто" => { target = Some(90); break; }
                "сто" | "максимум" => { target = Some(100); break; }
                _ => {}
            }
        }
        if let Some(v) = target {
            set_volume_level(v);
            speak_text_with_ws(&format!("Установила громкость на {v} процентов."), uniproxy, warm_ws.take(), speech_end_time, state).await;
            return;
        }
    }

    // 4.5 Feature 5: «не беспокоить» — глушим напоминания и будильники
    if cmd.contains("не беспокоить") || cmd.contains("днд") {
        let turn_off = cmd.contains("выключ") || cmd.contains("отключ") || cmd.contains("сними") || cmd.contains("отмени");
        DND_MODE.store(!turn_off, Ordering::SeqCst);
        let reply = if turn_off { "Режим «не беспокоить» выключен." } else { "Включаю режим «не беспокоить»." };
        speak_text(reply, uniproxy, speech_end_time, state).await;
        return;
    }

    // 4.6 Feature 6: адаптивная громкость
    if cmd.contains("адаптивн") || cmd.contains("автогромкост") || cmd.contains("громкость по шуму") {
        let turn_off = cmd.contains("выключ") || cmd.contains("отключ") || cmd.contains("перестань");
        ADAPTIVE_VOLUME.store(!turn_off, Ordering::SeqCst);
        if !turn_off {
            ADAPTIVE_BASE_VOLUME.store(CURRENT_VOLUME.load(Ordering::SeqCst), Ordering::SeqCst);
        }
        let reply = if turn_off { "Адаптивная громкость выключена." } else { "Адаптивная громкость включена." };
        speak_text(reply, uniproxy, speech_end_time, state).await;
        return;
    }

    // 4.7 Радио: «Моя волна», Яндекс Радио (311 FM + 700 Rotor) и поиск станции через Алису
    let radio_question = cmd.starts_with("какое ")
        || cmd.starts_with("какая ")
        || cmd.starts_with("что за ")
        || cmd.contains("сейчас играет");
    let has_fm_word = cmd.contains(" фм")
        || cmd.ends_with("фм")
        || cmd.contains(" fm")
        || cmd.ends_with("fm")
        || cmd.contains(" ф м")
        || cmd.ends_with("ф м")
        || cmd.contains(" эф эм")
        || cmd.contains(" эфэм")
        || cmd.contains("хитфм");
    if !radio_question && (cmd.contains("радио") || has_fm_word || cmd.contains("мою волну") || cmd.contains("моя волна") || cmd.contains("волну")) {
        let stop = cmd.contains("выключ") || cmd.contains("останов") || cmd.contains("хватит") || cmd.contains("отключ");
        if stop {
            stop_radio();
            send_music_cmd("stop");
            speak_text_with_ws("Радио выключено.", uniproxy, warm_ws.take(), speech_end_time, state).await;
        } else if (cmd.contains("предыдущ") || cmd.contains("прошл")) && !cmd.contains(" на ") {
            switch_fm_station_and_speak(-1, uniproxy, &mut warm_ws, speech_end_time, state).await;
        } else if (cmd.contains("следующ") || cmd.contains("другое") || cmd.contains("другую")) && !cmd.contains(" на ") {
            switch_fm_station_and_speak(1, uniproxy, &mut warm_ws, speech_end_time, state).await;
        } else if cmd.contains("мою волну") || cmd.contains("моя волна") || cmd == "волну" || cmd == "включи волну" || cmd == "поставь волну" {
            start_yandex_music("wave");
            speak_text_with_ws("Включаю мою волну.", uniproxy, warm_ws.take(), speech_end_time, state).await;
        } else {
            let mut q = cmd.trim();
            for prefix in [
                "алиса ", "пожалуйста ",
                "переключи радио на ", "переключи на ", "переключи ",
                "поставь радио ", "поставь на ", "поставь ",
                "запусти радио ", "запусти ",
                "включи радио ", "включи ",
                "вруби радио ", "вруби ",
                "найди радио ", "сыграй ", "слушать ", "хочу ",
            ] {
                if let Some(rest) = q.strip_prefix(prefix) {
                    q = rest.trim();
                }
            }
            let query = q.trim();
            if query.is_empty() && cmd.trim() == "переключи радио" {
                switch_fm_station_and_speak(1, uniproxy, &mut warm_ws, speech_end_time, state).await;
            } else {
                let outcome = if query.is_empty() || matches!(query, "радио" | "радиостанцию" | "волну" | "какое-нибудь" | "любое") {
                    play_default_yandex_radio(uniproxy).await
                } else {
                    play_named_radio_yandex(query, uniproxy).await
                };
                if !announce_radio_outcome(outcome, uniproxy, &mut warm_ws, speech_end_time, state).await {
                    speak_text_with_ws(&format!("Не нашла радиостанцию «{query}»."), uniproxy, warm_ws.take(), speech_end_time, state).await;
                }
            }
        }
        return;
    }

    // 5. LED Ring Nightlight Controls
    if cmd.contains("ночник") || cmd.contains("подсветк") || cmd.contains("светильник") {
        if cmd.contains("яркость") {
            let mut pct = None;
            for tok in cmd.split_whitespace() {
                let clean = tok.trim_matches(|c: char| !c.is_alphanumeric());
                if let Some(n) = parse_russian_num(clean) {
                    pct = Some(n.clamp(5, 100));
                    break;
                }
            }
            if let Some(p) = pct {
                let f = (p as f32) / 100.0;
                NIGHT_LIGHT_ACTIVE.store(true, Ordering::SeqCst);
                set_ring("night_on");
                set_ring(&format!("night_brightness {f:.2}"));
                speak_text_with_ws(&format!("Установила яркость ночника {p} процентов."), uniproxy, warm_ws.take(), speech_end_time, state).await;
                return;
            }
        }
        let night_opts: [(&[&str], &str, &str); 15] = [
            (&["выключи", "выруби", "погаси", "отключи"], "night_off", "Выключила ночник."),
            (&["камин", "костёр", "костер", "свеч", "огон"], "night_mode fireplace", "Включила уютный ночник с огнём камина."),
            (&["сияни", "северн"], "night_mode aurora", "Включила северное сияние."),
            (&["океан", "морск", "море"], "night_mode ocean", "Включила ночник океанской волны."),
            (&["комет"], "night_mode comet", "Включила эффект кометы."),
            (&["звёзд", "звезд", "искр"], "night_mode sparkle", "Включила звёздное мерцание."),
            (&["рассвет", "закат"], "night_mode sunrise", "Включила мягкий рассвет."),
            (&["градиент", "радуг", "перелив"], "night_mode gradient", "Включила переливающийся радужный ночник."),
            (&["дыхан", "пульс"], "night_mode breathing", "Включила режим мягкого дыхания."),
            (&["красн"], "night_color 255 15 15", "Включила красный ночник."),
            (&["зелен", "изумруд"], "night_color 15 240 60", "Включила зелёный ночник."),
            (&["син", "голуб", "бирюз"], "night_color 0 110 255", "Включила синий ночник."),
            (&["желт", "тепл", "янтар", "оранж"], "night_color 255 150 25", "Включила тёплый янтарный свет."),
            (&["фиолетов", "сирен", "лаван"], "night_color 165 30 255", "Включила фиолетовый ночник."),
            (&["бел"], "night_color 255 245 230", "Включила мягкий белый свет."),
        ];
        let (ring_cmd, reply) = night_opts
            .iter()
            .find(|(keys, _, _)| keys.iter().any(|k| cmd.contains(k)))
            .map(|(_, rc, rep)| (*rc, *rep))
            .unwrap_or(("night_on", "Включила ночник."));
        NIGHT_LIGHT_ACTIVE.store(ring_cmd != "night_off", Ordering::SeqCst);
        set_ring(ring_cmd);
        show_night_screen_badge(ring_cmd);
        speak_text_with_ws(reply, uniproxy, warm_ws.take(), speech_end_time, state).await;
        return;
    }

    // 5.5 Front LED Display Weather Controls ("покажи температуру на экране", "покажи погоду на экране")
    if (cmd.contains("погод") || cmd.contains("температур"))
        && (cmd.contains("экран") || cmd.contains("диспле") || cmd.contains("час"))
    {
        let off = cmd.contains("выключи") || cmd.contains("отключи") || cmd.contains("убери") || cmd.contains("только час");
        CLOCK_WEATHER_CYCLE.store(!off, Ordering::SeqCst);
        if off {
            speak_text_with_ws("Хорошо, оставляю на дисплее только часы.", uniproxy, warm_ws.take(), speech_end_time, state).await;
        } else {
            let temp_opt = match current_cached_outdoor_temp() {
                Some(t) => Some(t),
                None => uniproxy.fetch_weather_silent().await,
            };
            if let Some(t) = temp_opt {
                display_weather_temp(t, 14);
                let where_shown = if cfg!(feature = "base") { "на кольце подсветки" } else { "на дисплей" };
                speak_text_with_ws(&format!("Сейчас на улице {t} градусов, вывела {where_shown}."), uniproxy, warm_ws.take(), speech_end_time, state).await;
            } else {
                speak_text_with_ws("Пока не удалось получить температуру, попробую позже.", uniproxy, warm_ws.take(), speech_end_time, state).await;
            }
        }
        return;
    }

    // 6. Next Track (или следующая радиостанция, если активно FM-радио)
    let music_now = MUSIC_PLAYING.load(Ordering::SeqCst);
    let radio_now = RADIO_ACTIVE.load(Ordering::SeqCst);
    if cmd.contains("следующ") || cmd.contains("переключ")
        || cmd.contains("перелист") || cmd.contains("листай")
        || cmd.contains("пропусти") || cmd.contains("другой трек") || cmd.contains("другую песн")
        || (music_now && (cmd == "дальше" || cmd == "вперед" || cmd.contains("следующую") || cmd.contains("дальше песн")))
    {
        if radio_now {
            println!("[Radio] Следующая радиостанция");
            switch_fm_station_and_speak(1, uniproxy, &mut warm_ws, speech_end_time, state).await;
            return;
        }
        println!("[Music] Следующий трек");
        start_yandex_music("next");
        unduck_music();
        set_ring("music");
        set_alice_busy(false);
        let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
        *state = "WAITING_WAKEWORD";
        return;
    }

    // 7. Previous Track (или предыдущая радиостанция, если активно FM-радио)
    if cmd.contains("предыдущ") || cmd.contains("прошлый трек") || cmd.contains("прошлую песн")
        || (music_now && (cmd == "назад" || cmd == "верни" || cmd.contains("верни трек") || cmd.contains("верни песн")))
    {
        if radio_now {
            println!("[Radio] Предыдущая радиостанция");
            switch_fm_station_and_speak(-1, uniproxy, &mut warm_ws, speech_end_time, state).await;
            return;
        }
        println!("[Music] Предыдущий трек");
        start_yandex_music("prev");
        unduck_music();
        set_ring("music");
        set_alice_busy(false);
        let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
        *state = "WAITING_WAKEWORD";
        return;
    }

    // 8. Resume / Continue Music («поиграй со мной» не должно перехватываться как музыка)
    if cmd.contains("возобнови") || cmd.contains("сними с пауз")
        || cmd.contains("продолжи музык") || cmd.contains("играй музык")
        || (music_now && matches!(cmd, "продолжи" | "продолжай" | "играй" | "включи обратно"))
    {
        println!("[Music] Возобновление музыки");
        start_yandex_music("resume");
        unduck_music();
        set_ring("music");
        set_alice_busy(false);
        let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
        *state = "WAITING_WAKEWORD";
        return;
    }

    // 9. What is playing (отвечает сама Алиса через Uniproxy Vins + live device_state)
    let is_what_playing = !cmd.starts_with("включи")
        && !cmd.starts_with("поставь")
        && !cmd.starts_with("переключи")
        && !cmd.starts_with("выключи")
        && (cmd.contains("что играет")
            || cmd.contains("что сейчас играет")
            || (cmd.contains("какая") && cmd.contains("песн"))
            || (cmd.contains("какой") && cmd.contains("трек"))
            || cmd.contains("кто поет")
            || cmd.contains("кто поёт")
            || cmd.contains("что за песня")
            || cmd.contains("что за трек")
            || cmd.contains("название трека")
            || cmd.contains("название песни")
            || cmd.contains("какой альбом")
            || cmd.contains("кто исполнитель")
            || (radio_question && (cmd.contains("радио") || has_fm_word)));
    if is_what_playing {
        match read_current_media() {
            None => {
                speak_text_with_ws("Сейчас ничего не играет.", uniproxy, warm_ws.take(), speech_end_time, state).await;
            }
            Some(media) => {
                let fallback_phrase = match &media {
                    CurrentMediaInfo::Radio { title, .. } => format!("Сейчас играет радио «{title}»."),
                    CurrentMediaInfo::Track { title, artist, .. } => {
                        if artist.is_empty() {
                            format!("Сейчас играет «{title}».")
                        } else {
                            format!("Сейчас играет {artist}, «{title}».")
                        }
                    }
                };
                println!("[Alice Track Info] Вопрос «{cmd}» -> передаю live device_state в Vins");
                let reply_tx = spawn_speech_stream(SAMPLE_RATE_PLAY);
                set_ring("think");
                match uniproxy.ask_vins_and_stream(cmd, reply_tx, warm_ws.take(), is_followup).await {
                    Ok(res) => {
                        let lower_r = res.reply.to_lowercase();
                        if res.duration.is_zero() || res.reply.is_empty() || res.reply == "Я вас слушаю!" || lower_r.contains("сейчас узна") {
                            speak_text(&fallback_phrase, uniproxy, speech_end_time, state).await;
                        } else {
                            let remaining = res.duration.saturating_sub(res.played_so_far);
                            *speech_end_time = Instant::now() + remaining + Duration::from_millis(200);
                            *state = "SPEAKING";
                        }
                    }
                    Err(e) => {
                        eprintln!("[Alice Track Info] Vins error: {e}");
                        speak_text(&fallback_phrase, uniproxy, speech_end_time, state).await;
                    }
                }
            }
        }
        return;
    }

    // 10. Like & Dislike
    if cmd.contains("лайк") || cmd.contains("мне нравится") || cmd.contains("классный трек")
        || cmd.contains("добавь в любим") || cmd.contains("добавь в избран")
        || cmd.contains("сохрани песн") || cmd.contains("сохрани трек") {
        println!("[Music] Лайк");
        send_music_cmd("like");
        speak_text_with_ws("Добавила в любимые!", uniproxy, warm_ws.take(), speech_end_time, state).await;
        return;
    }

    if cmd.contains("дизлайк") || cmd.contains("не нравится") || cmd.contains("больше не ставь")
        || cmd.contains("удали из любим") {
        println!("[Music] Дизлайк");
        send_music_cmd("dislike");
        speak_text_with_ws("Поняла, больше не буду это ставить.", uniproxy, warm_ws.take(), speech_end_time, state).await;
        return;
    }

    // 11. My Wave & Liked Playlist
    if cmd.contains("волн") || cmd == "включи музыку" || cmd == "поставь музыку"
        || cmd == "сыграй музыку" || cmd == "музыка" || cmd == "включи мою"
        || cmd == "включи мое" || cmd == "включи что-нибудь" || cmd == "поставь что-нибудь"
        || cmd == "мою" || cmd == "мое" {
        println!("[Music] Включение «Моей Волны»");
        start_yandex_music("wave");
        speak_text_with_ws("Включаю мою волну!", uniproxy, warm_ws.take(), speech_end_time, state).await;
        return;
    }

    if (cmd.contains("любим") && (cmd.contains("песн") || cmd.contains("трек") || cmd.contains("музык")))
        || cmd.contains("мои треки") || cmd.contains("моя музыка") || cmd.contains("избранное") {
        println!("[Music] Включение любимых треков");
        start_yandex_music("liked");
        speak_text_with_ws("Включаю ваши любимые треки!", uniproxy, warm_ws.take(), speech_end_time, state).await;
        return;
    }

    // 12. Sleep Timer
    if cmd.contains("таймер сна") || cmd.contains("выключи через") || cmd.contains("засни через")
        || cmd.contains("выключи музыку через")
    {
        if cmd.contains("отмен") || cmd.contains("выключи таймер") || cmd.contains("сброс") {
            set_player_sleep_timer(None);
            send_music_cmd("sleep_timer:cancel");
            show_screen_overlay(ScreenOverlay::Text(['S', 'L', ' ', '0'], false), Duration::from_millis(1800));
            speak_text_with_ws("Таймер сна отменён.", uniproxy, warm_ws.take(), speech_end_time, state).await;
            return;
        }
        let mut mins = 30u64;
        if cmd.contains("полчас") {
            mins = 30;
        } else if cmd.contains("полтора час") {
            mins = 90;
        } else if cmd.contains("через час") {
            mins = 60;
        } else {
            for token in cmd.split_whitespace() {
                if let Some(m) = parse_russian_num(token) {
                    mins = m.clamp(1, 240);
                    break;
                }
            }
        }
        let secs = mins * 60;
        set_player_sleep_timer(Some(secs));
        if MUSIC_PLAYING.load(Ordering::SeqCst) && !RADIO_ACTIVE.load(Ordering::SeqCst) {
            send_music_cmd(&format!("sleep_timer:{secs}"));
        }
        let d = |n: u64| -> char { (b'0' + ((n % 10) as u8)) as char };
        let badge = if mins >= 100 { ['S', 'L', '9', '9'] } else { ['S', 'L', if mins >= 10 { d(mins / 10) } else { ' ' }, d(mins)] };
        show_screen_overlay(ScreenOverlay::Text(badge, false), Duration::from_millis(2000));
        speak_text_with_ws(&format!("Установила таймер сна на {mins} минут."), uniproxy, warm_ws.take(), speech_end_time, state).await;
        return;
    }

    // 13. Direct Music Track / Artist / Album / Playlist Search
    let search_prefixes = [
        "включи песню ", "поставь песню ", "включи трек ", "поставь трек ",
        "найди песню ", "найди трек ", "найди ",
        "включи исполнителя ", "поставь исполнителя ", "включи группу ", "поставь группу ",
        "включи альбом ", "поставь альбом ", "включи плейлист ", "поставь плейлист ",
        "послушаем ", "запусти ", "сыграй ", "включи ", "поставь "
    ];
    for pfx in search_prefixes {
        if let Some(query) = cmd.strip_prefix(pfx) {
            let clean_query = query.trim();
            let is_system = clean_query.starts_with("ночник")
                || clean_query.starts_with("свет")
                || clean_query.starts_with("подсветк")
                || clean_query.starts_with("громкост")
                || clean_query.starts_with("звук")
                || clean_query.starts_with("таймер")
                || clean_query.starts_with("будильник")
                || clean_query.starts_with("час")
                || clean_query.starts_with("время");
            if clean_query == "мою" || clean_query == "мое" || clean_query == "музыку" || clean_query == "что-нибудь" || clean_query == "песню" || clean_query == "трек" {
                println!("[Music] Включение «Моей Волны» по короткой команде: «{clean_query}»");
                start_yandex_music("wave");
                speak_text_with_ws("Включаю мою волну!", uniproxy, warm_ws.take(), speech_end_time, state).await;
                return;
            }
            if !clean_query.is_empty() && !is_system {
                let catalog = ensure_yandex_radio_catalog(&uniproxy.token).await;
                if is_strong_fm_candidate(&catalog, clean_query) {
                    println!("[Radio] Распознана FM-станция без слова «радио»: «{clean_query}»");
                    let outcome = play_named_radio_yandex(clean_query, uniproxy).await;
                    if announce_radio_outcome(outcome, uniproxy, &mut warm_ws, speech_end_time, state).await {
                        return;
                    }
                }
                println!("[Music] Прямой поиск трека/исполнителя: «{clean_query}»");
                start_yandex_music(&format!("track:{clean_query}"));
                speak_text_with_ws(&format!("Включаю {clean_query}."), uniproxy, warm_ws.take(), speech_end_time, state).await;
                return;
            }
        }
    }

    // 7. General Conversational Query via Uniproxy Vins
    println!("[Vins] Отправка запроса в Yandex Vins: «{}»...", cmd);
    let reply_tx = spawn_speech_stream(SAMPLE_RATE_PLAY);

    set_ring("think");
    match uniproxy.ask_vins_and_stream(cmd, reply_tx, warm_ws, is_followup).await {
        Ok(res) => {
            println!("[Vins Ответ]: «{}» (PCM {:.2} с, уже проиграно {:.2} с)",
                     res.reply, res.duration.as_secs_f32(), res.played_so_far.as_secs_f32());
            if res.has_pause {
                stop_radio();
                pause_music();
            }
            if res.has_music {
                if let Some(tid) = res.track_id {
                    start_yandex_music(&format!("play:{tid}"));
                } else {
                    start_yandex_music("wave");
                }
            }
            set_allow_followup(res.allow_followup);
            let remaining = res.duration.saturating_sub(res.played_so_far);
            *speech_end_time = Instant::now() + remaining + Duration::from_millis(200);
            *state = "SPEAKING";
        }
        Err(e) => {
            eprintln!("[Vins Error]: {e}");
            set_allow_followup(false);
            speak_text("Извините, не удалось связаться с сервером.", uniproxy, speech_end_time, state).await;
        }
    }
}

async fn announce_radio_outcome(
    outcome: RadioStartOutcome,
    uniproxy: &UniproxySession,
    warm_ws: &mut Option<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>>,
    speech_end_time: &mut Instant,
    state: &mut &'static str,
) -> bool {
    match outcome {
        RadioStartOutcome::Fm { title, reply } => {
            mark_music_started();
            let spoken = reply
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("Хорошо! Включаю «{title}»."));
            speak_text_with_ws(&spoken, uniproxy, warm_ws.take(), speech_end_time, state).await;
            true
        }
        RadioStartOutcome::Rotor { title } => {
            mark_music_started();
            speak_text_with_ws(&format!("Включаю волну «{title}»."), uniproxy, warm_ws.take(), speech_end_time, state).await;
            true
        }
        RadioStartOutcome::External { title } => {
            mark_music_started();
            speak_text_with_ws(&format!("Включаю радио «{title}»."), uniproxy, warm_ws.take(), speech_end_time, state).await;
            true
        }
        RadioStartOutcome::NotFound => false,
    }
}

async fn switch_fm_station_and_speak(
    delta: isize,
    uniproxy: &UniproxySession,
    warm_ws: &mut Option<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>>,
    speech_end_time: &mut Instant,
    state: &mut &'static str,
) {
    if let Some(title) = step_radio_station(delta, uniproxy).await {
        mark_music_started();
        speak_text_with_ws(&format!("Переключаю на «{title}»."), uniproxy, warm_ws.take(), speech_end_time, state).await;
    } else {
        speak_text_with_ws("Не удалось переключить радиостанцию.", uniproxy, warm_ws.take(), speech_end_time, state).await;
    }
}

async fn speak_text(
    text: &str,
    uniproxy: &UniproxySession,
    speech_end_time: &mut Instant,
    state: &mut &'static str,
) {
    speak_text_with_ws(text, uniproxy, None, speech_end_time, state).await;
}

/// Как speak_text, но с уже прогретым WebSocket и мгновенным стримингом в pacat:
/// первый чанк TTS начинает играть сразу после ответа сервера (~150 мс).
async fn speak_text_with_ws(
    text: &str,
    uniproxy: &UniproxySession,
    tts_ws: Option<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>>,
    speech_end_time: &mut Instant,
    state: &mut &'static str,
) {
    set_alice_busy(true);
    // Пока TTS синтезируется — кольцо думает. «speak» включит первый чанк PCM.
    set_ring("think");
    let tts_tx = spawn_speech_stream(SAMPLE_RATE_PLAY);
    match uniproxy.stream_tts_pcm(text, tts_ws, tts_tx).await {
        Ok((total_pcm, played_so_far)) => {
            let dur = pcm_duration(total_pcm, SAMPLE_RATE_PLAY);
            let remaining = dur.saturating_sub(played_so_far);
            set_ring("speak");
            *speech_end_time = Instant::now() + remaining + Duration::from_millis(160);
            *state = "SPEAKING";
        }
        Err(e) => {
            eprintln!("[TTS Error]: {e}");
            stop_speech();
            set_ring_idle();
            set_alice_busy(false);
            let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
            *state = "WAITING_WAKEWORD";
        }
    }
}

fn decode_b64_utf8(s: &str) -> Option<String> {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    let bytes = STANDARD.decode(s.trim().as_bytes()).ok()?;
    String::from_utf8(bytes).ok()
}

fn spawn_alice_control_server(uniproxy: UniproxySession) {
    tokio::spawn(async move {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader as TokioBufReader};
        let sock_path = std::path::Path::new("/run/capsula-alice/control.sock");
        if let Some(p) = sock_path.parent() {
            let _ = std::fs::create_dir_all(p);
        }
        let _ = std::fs::remove_file(sock_path);
        let Ok(listener) = tokio::net::UnixListener::bind(sock_path) else {
            eprintln!("[Alice-IPC] Не удалось открыть /run/capsula-alice/control.sock");
            return;
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(sock_path, std::fs::Permissions::from_mode(0o666));
        }

        loop {
            let Ok((stream, _)) = listener.accept().await else {
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            };
            let up = uniproxy.clone();
            tokio::spawn(async move {
                let (r, mut w) = stream.into_split();
                let mut reader = TokioBufReader::new(r);
                let mut line = String::new();
                if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                    return;
                }
                let cmd = line.trim();
                let response = handle_alice_ipc_command(cmd, &up).await;
                let _ = w.write_all(format!("{response}\n").as_bytes()).await;
            });
        }
    });
}

fn read_night_state_json() -> Value {
    fs::read_to_string(RING_NIGHT_STATE_FILE)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .unwrap_or(Value::Null)
}

fn parse_rgb_triplet(spec: &str) -> Option<(u8, u8, u8)> {
    let parts: Vec<u8> = spec
        .split(',')
        .filter_map(|p| p.trim().parse::<u8>().ok())
        .collect();
    (parts.len() == 3).then_some((parts[0], parts[1], parts[2]))
}

/// Converts Android/IPC nightlight subcommand (`off`, `color:r,g,b`, `tint:r,g,b`,
/// `brightness:80`, `speed:120`, `timer:30`, `aurora`, ...) into a ring_daemon FIFO command
/// plus an optional desired NIGHT_LIGHT_ACTIVE state override.
fn night_ipc_to_ring_cmd(sub: &str) -> (String, Option<bool>) {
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

async fn handle_alice_ipc_command(cmd: &str, uniproxy: &UniproxySession) -> String {
    if cmd == "STATUS" {
        let radio_active = RADIO_ACTIVE.load(Ordering::SeqCst);
        let (radio_id, radio_title) = if radio_active {
            RADIO_INFO
                .lock()
                .ok()
                .and_then(|g| g.as_ref().map(|r| (r.radio_id.clone(), r.title.clone())))
                .unwrap_or_default()
        } else {
            (String::new(), String::new())
        };
        let (fm_count, rotor_count) = if let Some(cache) = YANDEX_RADIO_CACHE.get() {
            let g = cache.lock().await;
            (g.fm.len(), g.rotor.len())
        } else {
            (0, 0)
        };
        let nstate = read_night_state_json();
        let night_active = nstate
            .get("active")
            .and_then(Value::as_bool)
            .unwrap_or_else(|| NIGHT_LIGHT_ACTIVE.load(Ordering::SeqCst));
        NIGHT_LIGHT_ACTIVE.store(night_active, Ordering::SeqCst);
        let night_mode = nstate.get("mode").and_then(Value::as_str).unwrap_or("static");
        let nr = nstate.get("r").and_then(Value::as_u64).unwrap_or(255);
        let ng = nstate.get("g").and_then(Value::as_u64).unwrap_or(150);
        let nb = nstate.get("b").and_then(Value::as_u64).unwrap_or(30);
        let night_br = nstate.get("brightness").and_then(Value::as_u64).unwrap_or(70);
        let night_sp = nstate.get("speed").and_then(Value::as_u64).unwrap_or(100);
        let night_timer_rem = nstate.get("timer_rem").and_then(Value::as_u64).unwrap_or(0);
        return json!({
            "model": MODEL_ID,
            "radio_active": radio_active,
            "radio_id": radio_id,
            "radio_title": radio_title,
            "music_playing": MUSIC_PLAYING.load(Ordering::SeqCst),
            "volume": CURRENT_VOLUME.load(Ordering::Relaxed),
            "night_light": night_active,
            "night_mode": night_mode,
            "night_color": [nr, ng, nb],
            "night_brightness": night_br,
            "night_speed": night_sp,
            "night_timer_rem": night_timer_rem,
            "whisper": WHISPER_MODE.load(Ordering::SeqCst),
            "auto_whisper": AUTO_WHISPER.load(Ordering::SeqCst),
            "dnd": DND_MODE.load(Ordering::SeqCst),
            "sleep_timer_rem": sleep_timer_remaining_secs(),
            "outdoor_temp": current_cached_outdoor_temp(),
            "screen_weather": CLOCK_WEATHER_CYCLE.load(Ordering::Relaxed),
            "fm_count": fm_count,
            "rotor_count": rotor_count,
        })
        .to_string();
    }

    if let Some(b64_filter) = cmd.strip_prefix("RADIO_LIST|") {
        let filter = decode_b64_utf8(b64_filter).unwrap_or_default();
        let filter = filter.trim();
        let catalog = ensure_yandex_radio_catalog(&uniproxy.token).await;
        let mut items: Vec<Value> = Vec::new();
        if filter.is_empty() {
            let priority = [
                "europa_plus", "veseloeradio", "rusradio", "energy", "like_fm", "love_radio",
                "radiovanya", "radio_dacha", "dorognoe_radio", "record", "nashe", "detskoe",
                "chanson", "retro_fm", "hit_fm", "maximum", "mayak", "jazz", "business_fm",
                "silver_rain", "avtoradio", "new_radio", "monte_carlo", "komsomolskaya_pravda",
                "vesti_fm", "chocolate", "orpheus", "kultura",
            ];
            let mut added_ids: Vec<&str> = Vec::new();
            for pid in priority {
                if let Some(st) = catalog.fm.iter().find(|s| s.radio_id == pid) {
                    added_ids.push(st.radio_id.as_str());
                    items.push(json!({
                        "kind": "fm",
                        "id": st.radio_id,
                        "title": st.title,
                        "freq": st.frequency
                    }));
                }
            }
            for st in catalog.fm.iter().filter(|s| !s.radio_id.starts_with("gta-") && !added_ids.contains(&s.radio_id.as_str())).take(52) {
                items.push(json!({
                    "kind": "fm",
                    "id": st.radio_id,
                    "title": st.title,
                    "freq": st.frequency
                }));
            }
            for rt in catalog.rotor.iter().take(20) {
                items.push(json!({
                    "kind": "rotor",
                    "id": rt.seed,
                    "title": rt.title,
                    "freq": Value::Null
                }));
            }
        } else {
            let mut scored_fm: Vec<(i32, &YandexFmStation)> = catalog
                .fm
                .iter()
                .filter_map(|s| {
                    let sc = score_fm_station(filter, s);
                    (sc > 15).then_some((sc, s))
                })
                .collect();
            scored_fm.sort_by(|a, b| b.0.cmp(&a.0));
            for (_, st) in scored_fm.into_iter().take(40) {
                items.push(json!({
                    "kind": "fm",
                    "id": st.radio_id,
                    "title": st.title,
                    "freq": st.frequency
                }));
            }
            let mut scored_rt: Vec<(i32, &YandexRotorStation)> = catalog
                .rotor
                .iter()
                .filter_map(|s| {
                    let sc = radio_name_score(filter, &s.title);
                    (sc > 15).then_some((sc, s))
                })
                .collect();
            scored_rt.sort_by(|a, b| b.0.cmp(&a.0));
            for (_, rt) in scored_rt.into_iter().take(20) {
                items.push(json!({
                    "kind": "rotor",
                    "id": rt.seed,
                    "title": rt.title,
                    "freq": Value::Null
                }));
            }
        }
        return Value::Array(items).to_string();
    }

    if let Some(action) = cmd.strip_prefix("MEDIA|") {
        if let Some(b64_q) = action.strip_prefix("track:") {
            let q = decode_b64_utf8(b64_q).unwrap_or_default();
            if !q.trim().is_empty() {
                start_yandex_music(&format!("track:{}", q.trim()));
                set_ring("music");
                return "ok".into();
            }
        } else if let Some(b64_s) = action.strip_prefix("wave:") {
            let seed = decode_b64_utf8(b64_s).unwrap_or_default();
            if !seed.trim().is_empty() {
                start_yandex_music(&format!("wave:{}", seed.trim()));
                set_ring("music");
                return "ok".into();
            }
        } else if let Some(b64_r) = action.strip_prefix("radio:") {
            let q = decode_b64_utf8(b64_r).unwrap_or_default();
            let q = q.trim();
            if !q.is_empty() {
                if let Some(seed) = q.strip_prefix("rotor:") {
                    start_yandex_music(&format!("wave:{seed}"));
                    set_ring("music");
                    return seed.to_string();
                }
                let catalog = ensure_yandex_radio_catalog(&uniproxy.token).await;
                let res = if catalog.fm.iter().any(|s| s.radio_id == q) {
                    start_yandex_fm_by_id(&uniproxy.token, &catalog, q, None).await
                } else {
                    play_named_radio_yandex(q, uniproxy).await
                };
                match res {
                    RadioStartOutcome::Fm { title, .. } | RadioStartOutcome::External { title } => {
                        mark_music_started();
                        set_ring("music");
                        return title;
                    }
                    RadioStartOutcome::Rotor { title } => {
                        set_ring("music");
                        return title;
                    }
                    RadioStartOutcome::NotFound => return "not_found".into(),
                }
            }
        } else if let Some(st_arg) = action.strip_prefix("sleep_timer:") {
            if st_arg == "cancel" || st_arg == "0" {
                set_player_sleep_timer(None);
                send_music_cmd("sleep_timer:cancel");
                show_screen_overlay(ScreenOverlay::Text(['S', 'L', ' ', '0'], false), Duration::from_millis(1800));
            } else if let Ok(secs) = st_arg.trim().parse::<u64>() {
                set_player_sleep_timer(Some(secs));
                if MUSIC_PLAYING.load(Ordering::SeqCst) && !RADIO_ACTIVE.load(Ordering::SeqCst) {
                    send_music_cmd(&format!("sleep_timer:{secs}"));
                }
                let mins = (secs / 60).clamp(1, 99);
                let d = |n: u64| -> char { (b'0' + ((n % 10) as u8)) as char };
                show_screen_overlay(
                    ScreenOverlay::Text(['S', 'L', if mins >= 10 { d(mins / 10) } else { ' ' }, d(mins)], false),
                    Duration::from_millis(1800),
                );
            }
            return "ok".into();
        } else {
            match action {
                "wave" | "liked" | "resume" => {
                    start_yandex_music(action);
                    set_ring("music");
                }
                "radio_default" => {
                    if !matches!(play_default_yandex_radio(uniproxy).await, RadioStartOutcome::NotFound) {
                        mark_music_started();
                        set_ring("music");
                    }
                }
                "radio_next" => {
                    if let Some(t) = step_radio_station(1, uniproxy).await {
                        mark_music_started();
                        set_ring("music");
                        return t;
                    }
                }
                "radio_prev" => {
                    if let Some(t) = step_radio_station(-1, uniproxy).await {
                        mark_music_started();
                        set_ring("music");
                        return t;
                    }
                }
                "next" => {
                    if RADIO_ACTIVE.load(Ordering::SeqCst) {
                        if let Some(t) = step_radio_station(1, uniproxy).await {
                            mark_music_started();
                            return t;
                        }
                    } else {
                        start_yandex_music("next");
                    }
                }
                "prev" => {
                    if RADIO_ACTIVE.load(Ordering::SeqCst) {
                        if let Some(t) = step_radio_station(-1, uniproxy).await {
                            mark_music_started();
                            return t;
                        }
                    } else {
                        start_yandex_music("prev");
                    }
                }
                "pause" => {
                    if RADIO_ACTIVE.load(Ordering::SeqCst) {
                        stop_radio();
                    } else {
                        send_music_cmd("pause");
                    }
                }
                "stop" => {
                    stop_radio();
                    send_music_cmd("stop");
                    set_ring_idle();
                }
                "like" | "dislike" => {
                    send_music_cmd(action);
                }
                _ => {}
            }
            return "ok".into();
        }
    }

    if let Some(vol_s) = cmd.strip_prefix("VOL|") {
        if let Ok(v) = vol_s.trim().parse::<u32>() {
            set_volume_level(v);
            return "ok".into();
        }
    }

    if let Some(sub) = cmd.strip_prefix("ALICE|") {
        if let Some(b64_txt) = sub.strip_prefix("say:") {
            let phrase = decode_b64_utf8(b64_txt).unwrap_or_default();
            if !phrase.trim().is_empty() {
                let tx = spawn_speech_stream(SAMPLE_RATE_PLAY);
                let _ = uniproxy.stream_tts_pcm(phrase.trim(), None, tx).await;
                return phrase;
            }
        } else if let Some(b64_q) = sub.strip_prefix("ask:") {
            let query = decode_b64_utf8(b64_q).unwrap_or_default();
            if !query.trim().is_empty() {
                let tx = spawn_speech_stream(SAMPLE_RATE_PLAY);
                set_ring("think");
                match uniproxy.ask_vins_and_stream(query.trim(), tx, None, false).await {
                    Ok(res) => {
                        if res.has_pause {
                            stop_radio();
                            pause_music();
                        }
                        if res.has_music {
                            if let Some(tid) = res.track_id {
                                start_yandex_music(&format!("play:{tid}"));
                            } else {
                                start_yandex_music("wave");
                            }
                        }
                        tokio::spawn(async move {
                            tokio::time::sleep(res.duration + Duration::from_millis(200)).await;
                            set_ring_idle();
                        });
                        return res.reply;
                    }
                    Err(e) => {
                        set_ring_idle();
                        return format!("Ошибка Алисы: {e}");
                    }
                }
            }
        } else if let Some(n) = sub.strip_prefix("night:") {
            let (ring_cmd, active_opt) = night_ipc_to_ring_cmd(n);
            if let Some(a) = active_opt {
                NIGHT_LIGHT_ACTIVE.store(a, Ordering::SeqCst);
            }
            set_ring(&ring_cmd);
            if ring_cmd == "night_off" || ring_cmd.starts_with("night_mode ") || ring_cmd == "night_on" {
                show_night_screen_badge(&ring_cmd);
            }
            tokio::time::sleep(Duration::from_millis(12)).await;
            return "ok".into();
        } else if let Some(w) = sub.strip_prefix("whisper:") {
            let on = w == "1";
            WHISPER_MODE.store(on, Ordering::SeqCst);
            return "ok".into();
        } else if let Some(aw) = sub.strip_prefix("auto_whisper:") {
            let on = aw == "1";
            persist_auto_whisper(on);
            return "ok".into();
        } else if let Some(sw) = sub.strip_prefix("screen_weather:") {
            let on = sw == "1";
            CLOCK_WEATHER_CYCLE.store(on, Ordering::SeqCst);
            if on {
                if let Some(t) = current_cached_outdoor_temp() {
                    display_weather_temp(t, 6);
                }
            }
            return "ok".into();
        } else if let Some(d) = sub.strip_prefix("dnd:") {
            let on = d == "1";
            DND_MODE.store(on, Ordering::SeqCst);
            return "ok".into();
        }
    }

    "ERR".into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_catalog() -> YandexRadioCatalog {
        YandexRadioCatalog {
            fm: vec![
                YandexFmStation {
                    radio_id: "veseloeradio".into(),
                    title: "Юмор FM".into(),
                    frequency: None,
                    stream_url: None,
                },
                YandexFmStation {
                    radio_id: "rusradio".into(),
                    title: "Русское радио".into(),
                    frequency: Some("100.0".into()),
                    stream_url: None,
                },
                YandexFmStation {
                    radio_id: "energy".into(),
                    title: "Радио Энерджи".into(),
                    frequency: Some("101.4".into()),
                    stream_url: None,
                },
                YandexFmStation {
                    radio_id: "like_fm".into(),
                    title: "Like fm".into(),
                    frequency: Some("106.8".into()),
                    stream_url: None,
                },
                YandexFmStation {
                    radio_id: "europa_plus".into(),
                    title: "Европа плюс".into(),
                    frequency: Some("100.9".into()),
                    stream_url: None,
                },
                YandexFmStation {
                    radio_id: "hit_fm".into(),
                    title: "Хит FM".into(),
                    frequency: Some("107.4".into()),
                    stream_url: None,
                },
            ],
            rotor: vec![
                YandexRotorStation {
                    seed: "epoch:nineties".into(),
                    title: "1990-е".into(),
                },
                YandexRotorStation {
                    seed: "genre:rock".into(),
                    title: "Рок".into(),
                },
            ],
            fetched_at_ms: 1,
        }
    }

    #[test]
    fn yandex_fm_aliases_and_phonetic_match_work() {
        let cat = sample_catalog();
        assert_eq!(find_best_fm_match(&cat.fm, "юмор фм").map(|(_, s)| s.radio_id.as_str()), Some("veseloeradio"));
        assert_eq!(find_best_fm_match(&cat.fm, "русское радио").map(|(_, s)| s.radio_id.as_str()), Some("rusradio"));
        assert_eq!(find_best_fm_match(&cat.fm, "лайк фм").map(|(_, s)| s.radio_id.as_str()), Some("like_fm"));
        assert_eq!(find_best_fm_match(&cat.fm, "106.8").map(|(_, s)| s.radio_id.as_str()), Some("like_fm"));
        assert_eq!(find_best_fm_match(&cat.fm, "энерджи").map(|(_, s)| s.radio_id.as_str()), Some("energy"));
        assert_eq!(find_best_fm_match(&cat.fm, "хит фм").map(|(_, s)| s.radio_id.as_str()), Some("hit_fm"));
        assert_eq!(find_best_fm_match(&cat.fm, "хит ф м").map(|(_, s)| s.radio_id.as_str()), Some("hit_fm"));
        assert_eq!(find_best_fm_match(&cat.fm, "хит эф эм").map(|(_, s)| s.radio_id.as_str()), Some("hit_fm"));
        assert_eq!(find_best_fm_match(&cat.fm, "хитфм").map(|(_, s)| s.radio_id.as_str()), Some("hit_fm"));
        assert_eq!(find_best_fm_match(&cat.fm, "хит").map(|(_, s)| s.radio_id.as_str()), Some("hit_fm"));
        assert!(is_strong_fm_candidate(&cat, "европа плюс"));
        assert!(is_strong_fm_candidate(&cat, "хит эф эм"));
        assert!(!is_strong_fm_candidate(&cat, "группа крови"));
        assert_eq!(clean_alice_prompt("Алиса включи хит фм"), "включи хит фм");
        assert_eq!(clean_alice_prompt("ой Алиса включи хит ф м"), "включи хит ф м");
        assert_eq!(clean_alice_prompt("включи хит фм"), "включи хит фм");
    }

    #[test]
    fn rotor_matches_epochs_and_genres() {
        let cat = sample_catalog();
        assert_eq!(match_rotor_station(&cat.rotor, "радио 90-е").map(|(_, s)| s.seed.as_str()), Some("epoch:nineties"));
        assert_eq!(match_rotor_station(&cat.rotor, "рок").map(|(_, s)| s.seed.as_str()), Some("genre:rock"));
    }

    fn make_pcm_chunks(samples: &[i16]) -> Vec<Vec<u8>> {
        samples
            .chunks(320)
            .filter(|c| c.len() == 320)
            .map(|c| {
                let mut buf = Vec::with_capacity(640);
                for &s in c {
                    buf.extend_from_slice(&s.to_le_bytes());
                }
                buf
            })
            .collect()
    }

    #[test]
    fn whisper_detector_separates_whisper_from_modal_voice_and_idle() {
        let sr = 16000.0f32;
        let total = 16000; // 1.0 s

        // 1. Modal voice (150 Hz fundamental + harmonics, moderate quiet RMS ~420 -> distant normal voice)
        let distant_modal: Vec<i16> = (0..total)
            .map(|i| {
                let t = i as f32 / sr;
                let sig = 450.0 * (2.0 * std::f32::consts::PI * 150.0 * t).sin()
                    + 220.0 * (2.0 * std::f32::consts::PI * 300.0 * t).sin()
                    + 90.0 * (2.0 * std::f32::consts::PI * 450.0 * t).sin();
                sig.clamp(-30000.0, 30000.0) as i16
            })
            .collect();
        let modal_dec = classify_utterance_whisper(&make_pcm_chunks(&distant_modal), 300.0);
        assert!(!modal_dec.is_whisper, "distant modal voice must NOT trigger whisper: {modal_dec:?}");

        // 2. Breathy whisper (turbulent unvoiced high-frequency excitation ~450 RMS, no glottal pitch)
        let mut lcg = 0x12345678u32;
        let mut prev = 0.0f32;
        let whisper_pcm: Vec<i16> = (0..total)
            .map(|_| {
                lcg = lcg.wrapping_mul(1664525).wrapping_add(1013904223);
                let white = ((lcg >> 16) as i32 - 32768) as f32 / 32768.0;
                // High-pass emphasis around 1.5-4 kHz (typical whisper formant air rush)
                let hp = white - 0.85 * prev;
                prev = white;
                (hp * 580.0).clamp(-30000.0, 30000.0) as i16
            })
            .collect();
        let whisper_chunks = make_pcm_chunks(&whisper_pcm);
        let first_frame = decode_chunk_samples(&whisper_chunks[0]);
        let feat = frame_spectral_features(&first_frame);
        assert!(feat.0 < 525.0, "test signal must stay below normal VAD threshold: {feat:?}");
        assert!(
            is_vad_active_frame(&first_frame, 300.0, 525.0).0,
            "whisper frame below normal RMS threshold should open VAD: {feat:?}"
        );
        let whisper_dec = classify_utterance_whisper(&whisper_chunks, 300.0);
        assert!(whisper_dec.is_whisper, "breathy whisper must trigger whisper detection: {whisper_dec:?}");

        // 2b. Close-mic AGC-amplified whisper (~4000 RMS, high-frequency tilt, low voicing -> matches real hardware log!)
        let agc_whisper_pcm: Vec<i16> = (0..total)
            .map(|_| {
                lcg = lcg.wrapping_mul(1664525).wrapping_add(1013904223);
                let white = ((lcg >> 16) as i32 - 32768) as f32 / 32768.0;
                let hp = white - 0.65 * prev;
                prev = white;
                (hp * 5600.0).clamp(-30000.0, 30000.0) as i16
            })
            .collect();
        let agc_dec = classify_utterance_whisper(&make_pcm_chunks(&agc_whisper_pcm), 293.0);
        assert!(agc_dec.is_whisper, "close-mic AGC whisper (~4000 RMS) must still detect whisper: {agc_dec:?}");

        // 3. Low-frequency idle room hum (60 Hz + slow drift ~300 RMS, low ZCR) must stay inactive
        let idle_pcm: Vec<i16> = (0..total)
            .map(|i| {
                let t = i as f32 / sr;
                (400.0 * (2.0 * std::f32::consts::PI * 65.0 * t).sin()) as i16
            })
            .collect();
        let idle_chunks = make_pcm_chunks(&idle_pcm);
        let idle_frame = decode_chunk_samples(&idle_chunks[0]);
        assert!(!is_vad_active_frame(&idle_frame, 300.0, 525.0).0);

        // 4. Impulsive keyboard click (2.5 ms sharp spike inside a quiet 20 ms frame) must stay inactive
        let mut click_frame = vec![40i16; 320];
        for (k, v) in click_frame[120..150].iter_mut().enumerate() {
            *v = if k % 2 == 0 { 5200 } else { -5200 };
        }
        assert!(
            !is_vad_active_frame(&click_frame, 250.0, 480.0).0,
            "keyboard impulse click must not activate VAD"
        );
        // 5. While speaker's own music is playing (allow_whisper=false), high-ZCR hi-hats below speech thresh stay inactive
        assert!(!is_vad_active_frame_with_whisper(&first_frame, 300.0, 650.0, false).0);
    }

    #[test]
    fn parses_weather_temperature_and_formats_4char_led() {
        assert_eq!(extract_temperature_celsius("какая сейчас погода", "В Москве сейчас около -1, облачно."), Some(-1));
        assert_eq!(extract_temperature_celsius("погода", "Сейчас +14°, ветер 5 м/с, давление 752 мм."), Some(14));
        assert_eq!(extract_temperature_celsius("сколько градусов на улице", "Около нуля, пасмурно."), Some(0));
        assert_eq!(extract_temperature_celsius("какая погода", "Сегодня минус двенадцать градусов."), Some(-12));
        assert_eq!(extract_temperature_celsius("который час", "Сейчас 14 часов."), None);
        assert_eq!(extract_temperature_celsius("поставь таймер", "Таймер на 5 минут установлен."), None);

        assert_eq!(format_temp_4chars(-1), [' ', '-', '1', '°']);
        assert_eq!(format_temp_4chars(-10), ['-', '1', '0', '°']);
        assert_eq!(format_temp_4chars(-15), ['-', '1', '5', '°']);
        assert_eq!(format_temp_4chars(5), [' ', ' ', '5', '°']);
        assert_eq!(format_temp_4chars(23), [' ', '2', '3', '°']);

        assert_eq!(format_volume_4chars(5), [' ', ' ', ' ', '5']);
        assert_eq!(format_volume_4chars(20), [' ', ' ', '2', '0']);
        assert_eq!(format_volume_4chars(100), [' ', '1', '0', '0']);
    }

    #[test]
    fn suppresses_followup_for_smarthome_and_weather() {
        assert!(is_smart_home_intent("включи свет", ""));
        assert!(is_smart_home_intent("выключи розетку на кухне", ""));
        assert!(is_smart_home_intent("сделай что-нибудь", "<speaker audio=\"alice-iot-sounds-turn-on.opus\">"));
        assert!(!is_smart_home_intent("почему небо голубое", "Атмосфера рассеивает свет"));
        assert!(is_weather_query("какая сейчас погода"));
        assert!(is_weather_query("что на улице сегодня"));
        assert!(!is_weather_query("расскажи анекдот"));
    }

    #[test]
    fn maps_nightlight_ipc_subcommands() {
        assert_eq!(night_ipc_to_ring_cmd("aurora"), ("night_mode aurora".into(), Some(true)));
        assert_eq!(night_ipc_to_ring_cmd("fireplace"), ("night_mode fireplace".into(), Some(true)));
        assert_eq!(night_ipc_to_ring_cmd("brightness:45"), ("night_brightness 0.45".into(), None));
        assert_eq!(night_ipc_to_ring_cmd("speed:150"), ("night_speed 1.50".into(), None));
        assert_eq!(night_ipc_to_ring_cmd("timer:30"), ("night_timer 1800".into(), Some(true)));
        assert_eq!(night_ipc_to_ring_cmd("tint:10,20,30"), ("night_tint 10 20 30".into(), Some(true)));
    }

    #[test]
    fn matches_session_and_system_pulse_sockets() {
        assert!(is_pulse_socket_path("/tmp/pulse-PKdhtXMmr18n/native"));
        assert!(is_pulse_socket_path("/run/pulse/native"));
        assert!(is_pulse_socket_path("/var/run/pulse/native"));
        assert!(!is_pulse_socket_path("/run/dbus/system_bus_socket"));
        assert!(!is_pulse_socket_path("/tmp/pulse-foo/cli"));
    }

    #[test]
    fn resolves_alarm_sound_path_with_fallback() {
        assert!(
            ["/usr/share/sounds/alarm_ring.wav", "/usr/share/voice-agent/09_alarm.opus"]
                .contains(&resolve_alarm_sound_path("alarm"))
        );
        assert!(
            ["/usr/share/sounds/timer_ring.wav", "/usr/share/voice-agent/10_timer_1.opus"]
                .contains(&resolve_alarm_sound_path("timer"))
        );
    }

    #[test]
    fn touch_ring_tracker_handles_cw_ccw_and_tap() {
        let mut t = TouchRingTracker::default();
        // 1. Center short tap without drag -> triggers tap on release
        t.begin_touch();
        t.push_x(275);
        t.push_y(275);
        assert_eq!(t.commit_point(), 0);
        t.push_x(290);
        t.push_y(285);
        assert_eq!(t.commit_point(), 0);
        assert!(t.end_touch());

        // 2. Circular CW swipe around perimeter -> positive step, NO tap on release
        t.begin_touch();
        let mut total_steps = 0;
        for deg in (0..=90).step_by(15) {
            let rad = (deg as f32).to_radians();
            t.push_x((275.0 + 180.0 * rad.cos()) as i32);
            t.push_y((275.0 + 180.0 * rad.sin()) as i32);
            total_steps += t.commit_point();
        }
        assert!(total_steps >= 3, "expected positive CW volume notches, got {total_steps}");
        assert!(!t.end_touch(), "drag release must not trigger tap");

        // 3. Circular CCW swipe across -pi/+pi boundary -> negative step
        t.begin_touch();
        let mut ccw_steps = 0;
        for deg in [-120, -135, -150, -165, 180, 165] {
            let rad = (deg as f32).to_radians();
            t.push_x((275.0 + 180.0 * rad.cos()) as i32);
            t.push_y((275.0 + 180.0 * rad.sin()) as i32);
            ccw_steps += t.commit_point();
        }
        assert!(ccw_steps <= -2, "expected negative CCW volume notches across wrap, got {ccw_steps}");
        assert!(!t.end_touch());

        // 4. Phantom jump across circle must re-anchor without emitting spurious volume steps
        t.begin_touch();
        t.push_x(95);
        t.push_y(275);
        assert_eq!(t.commit_point(), 0);
        t.push_x(455);
        t.push_y(275);
        assert_eq!(t.commit_point(), 0);
        assert_eq!(t.drag_steps, 0);
        let _ = t.end_touch();
    }

    #[test]
    fn maps_base_volume_to_perceptual_db_and_back() {
        assert_eq!(volume_to_base_db(0), None);
        assert_eq!(volume_to_base_pa_raw(0), 0);
        assert_eq!(volume_to_base_pa_raw(100), 65536);
        let db20 = volume_to_base_db(20).unwrap();
        let db80 = volume_to_base_db(80).unwrap();
        let db90 = volume_to_base_db(90).unwrap();
        let db100 = volume_to_base_db(100).unwrap();
        assert!((db20 - (-24.0)).abs() < 0.1, "expected -24.0 dB at 20%, got {db20}");
        assert!(db100 > db90 && db90 > db80 && (db100 - db80) >= 5.9);
        assert_eq!(volume_to_base_pa_raw(20), 26090);
        for v in [0u32, 5, 10, 20, 35, 50, 70, 80, 90, 100] {
            if let Some(db) = volume_to_base_db(v) {
                assert_eq!(base_db_to_volume(db), v);
            }
        }
    }
}