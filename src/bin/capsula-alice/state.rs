use serde_json::{json, Value};
use std::{
    fs,
    path::Path,
    process::{Command, Stdio},
    sync::{
        atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering},
        Mutex,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use crate::config::*;
use crate::hardware::ring::set_ring_idle;
use crate::audio::pulse::unduck_music;
use crate::media::bluetooth::notify_bt_ipc_fire_and_forget;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum VoiceState {
    WaitingWakeword,
    RecordingCommand,
    Speaking,
    FollowupListen,
}

pub(crate) static LAST_VINS_FALLBACK_IDX: AtomicUsize = AtomicUsize::new(0);
pub(crate) static MUSIC_PLAYING: AtomicBool = AtomicBool::new(false);
pub(crate) static RADIO_ACTIVE: AtomicBool = AtomicBool::new(false);
pub(crate) static RADIO_PIDS: Mutex<Option<(u32, u32)>> = Mutex::new(None);
#[derive(Clone, Debug)]
pub(crate) struct ActiveRadioInfo {
    pub(crate) radio_id: String,
    pub(crate) title: String,
}
#[derive(Clone, Debug)]
pub(crate) struct YandexFmStation {
    pub(crate) radio_id: String,
    pub(crate) title: String,
    pub(crate) frequency: Option<String>,
    pub(crate) stream_url: Option<String>,
}
#[derive(Clone, Debug)]
pub(crate) struct YandexRotorStation {
    pub(crate) seed: String,
    pub(crate) title: String,
}
#[derive(Clone, Debug, Default)]
pub(crate) struct YandexRadioCatalog {
    pub(crate) fm: Vec<YandexFmStation>,
    pub(crate) rotor: Vec<YandexRotorStation>,
    pub(crate) fetched_at_ms: u64,
}
pub(crate) static RADIO_INFO: Mutex<Option<ActiveRadioInfo>> = Mutex::new(None);
pub(crate) static LAST_FM_ID: Mutex<Option<String>> = Mutex::new(None);
pub(crate) static YANDEX_RADIO_CACHE: std::sync::OnceLock<tokio::sync::Mutex<YandexRadioCatalog>> = std::sync::OnceLock::new();
pub(crate) static ALICE_BUSY: AtomicBool = AtomicBool::new(false);
pub(crate) static LAST_RING_IS_MUSIC: AtomicBool = AtomicBool::new(false);
pub(crate) static LAST_MUSIC_START_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub(crate) static ALLOW_FOLLOWUP: AtomicBool = AtomicBool::new(false);

pub(crate) fn set_allow_followup(allow: bool) {
    ALLOW_FOLLOWUP.store(allow, Ordering::SeqCst);
}

pub(crate) fn mark_music_started() {
    MUSIC_PLAYING.store(true, Ordering::SeqCst);
    set_allow_followup(false);
    notify_bt_ipc_fire_and_forget("AVRCP|pause");
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    LAST_MUSIC_START_MS.store(ms, Ordering::SeqCst);
}


pub(crate) fn next_vins_fallback_reply() -> &'static str {
    let prev = LAST_VINS_FALLBACK_IDX.load(Ordering::Relaxed);
    let next = (prev + 1) % VINS_FALLBACK_REPLIES.len();
    LAST_VINS_FALLBACK_IDX.store(next, Ordering::Relaxed);
    VINS_FALLBACK_REPLIES[next]
}

// --- Local Features State (Timers, Alarms, Whisper, Sleep) ---
pub(crate) static WHISPER_MODE: AtomicBool = AtomicBool::new(false);
pub(crate) static AUTO_WHISPER: AtomicBool = AtomicBool::new(true);
pub(crate) static NIGHT_LIGHT_ACTIVE: AtomicBool = AtomicBool::new(false);


tokio::task_local! {
    pub(crate) static TASK_WHISPER: std::cell::Cell<bool>;
}

pub(crate) fn is_whisper_tts() -> bool {
    WHISPER_MODE.load(Ordering::SeqCst) || TASK_WHISPER.try_with(|c| c.get()).unwrap_or(false)
}

pub(crate) fn set_task_whisper(on: bool) {
    let _ = TASK_WHISPER.try_with(|c| c.set(on));
}

pub(crate) fn load_auto_whisper() {
    if let Ok(s) = fs::read_to_string(AUTO_WHISPER_FILE) {
        let on = !matches!(s.trim().to_ascii_lowercase().as_str(), "0" | "false" | "off");
        AUTO_WHISPER.store(on, Ordering::SeqCst);
    }
}

pub(crate) fn persist_auto_whisper(on: bool) {
    AUTO_WHISPER.store(on, Ordering::SeqCst);
    if let Some(p) = Path::new(AUTO_WHISPER_FILE).parent() {
        let _ = fs::create_dir_all(p);
    }
    let _ = fs::write(AUTO_WHISPER_FILE, if on { "1\n" } else { "0\n" });
}

pub(crate) static SLEEP_TIMER_DEADLINE: Mutex<Option<Instant>> = Mutex::new(None);

pub(crate) fn set_player_sleep_timer(secs: Option<u64>) {
    if let Ok(mut g) = SLEEP_TIMER_DEADLINE.lock() {
        *g = secs.filter(|&s| s > 0).map(|s| Instant::now() + Duration::from_secs(s));
    }
}

pub(crate) fn sleep_timer_remaining_secs() -> u64 {
    SLEEP_TIMER_DEADLINE
        .lock()
        .ok()
        .and_then(|g| *g)
        .map(|dl| dl.saturating_duration_since(Instant::now()).as_secs())
        .unwrap_or(0)
}


#[derive(Clone)]
pub(crate) struct ActiveTimer {
    pub(crate) label: String,
    pub(crate) total_secs: u64,
    pub(crate) deadline: Instant,
    pub(crate) announce: Option<String>,
}

#[derive(Clone)]
pub(crate) struct ActiveAlarm {
    pub(crate) time_str: String,
    pub(crate) target_hour: u32,
    pub(crate) target_minute: u32,
    pub(crate) deadline: Instant,
}

// Feature 5: reminders are timers with a spoken label; DND suppresses them.
pub(crate) static DND_MODE: AtomicBool = AtomicBool::new(false);
// Feature 6: adaptive volume follows the measured noise floor. Disabled by default at night.
pub(crate) static ADAPTIVE_VOLUME: AtomicBool = AtomicBool::new(false);
pub(crate) static ADAPTIVE_BASE_VOLUME: AtomicU32 = AtomicU32::new(35);
pub(crate) static LAST_ADAPTIVE_TICK: Mutex<Option<Instant>> = Mutex::new(None);

pub(crate) static LOCAL_TIMER: Mutex<Option<ActiveTimer>> = Mutex::new(None);
pub(crate) static LOCAL_ALARM: Mutex<Option<ActiveAlarm>> = Mutex::new(None);
pub(crate) static ALARM_RINGING: AtomicBool = AtomicBool::new(false);
pub(crate) static ALARM_RINGING_KIND: Mutex<String> = Mutex::new(String::new());
pub(crate) static LAST_ALARM_CHIME: Mutex<Option<Instant>> = Mutex::new(None);
pub(crate) static ALARM_START_TIME: Mutex<Option<Instant>> = Mutex::new(None);

pub(crate) static MIC_MUTED: AtomicBool = AtomicBool::new(false);
#[cfg_attr(feature = "base", allow(dead_code))]
pub(crate) static LAST_MIC_MUTE_TOGGLE: Mutex<Option<Instant>> = Mutex::new(None);
pub(crate) static LAST_VOLUME_TOUCH: Mutex<Option<Instant>> = Mutex::new(None);

/// Fire-and-forget without leaking zombies: a tiny waiter owns the child.
pub(crate) fn spawn_reaped(cmd: &mut Command) {
    if let Ok(mut child) = cmd.spawn() {
        std::thread::spawn(move || {
            let _ = child.wait();
        });
    }
}


pub(crate) fn epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

pub(crate) fn write_timer_state(value: &Value) {
    let tmp = "/tmp/alice_timers.json.tmp";
    let Ok(text) = serde_json::to_string(value) else { return };
    if fs::write(tmp, text).is_ok() {
        let _ = fs::rename(tmp, TIMER_STATE_FILE);
    }
}

pub(crate) fn persist_timer_state() {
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

pub(crate) fn restore_timer_state() {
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

pub(crate) static LAST_BUSY_FILE_STATE: Mutex<Option<bool>> = Mutex::new(None);

pub(crate) fn set_alice_busy(busy: bool) {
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

pub(crate) fn reset_to_waiting(state: &mut VoiceState) {
    unduck_music();
    set_ring_idle();
    set_alice_busy(false);
    let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
    *state = VoiceState::WaitingWakeword;
}


pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
