use std::{
    path::Path,
    process::{Command, Stdio},
    sync::atomic::{AtomicU32, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use crate::config::find_pulse_socket;

static ALARM_PID: AtomicU32 = AtomicU32::new(0);

pub(crate) fn parse_russian_num(s: &str) -> Option<u64> {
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

pub(crate) enum TimerAction {
    Set(u64, String),
    Status,
    Cancel,
}

pub(crate) fn parse_timer_command(cmd: &str) -> Option<TimerAction> {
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
pub(crate) fn parse_reminder_command(cmd: &str) -> Option<(u64, String)> {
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

pub(crate) enum AlarmAction {
    Set(u32, u32, String),
    Status,
    Cancel,
}

pub(crate) fn parse_alarm_command(cmd: &str) -> Option<AlarmAction> {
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

pub(crate) fn get_local_h_m_s() -> (u32, u32, u32) {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    let total_secs = now.as_secs() + 3 * 3600; // MSK UTC+3
    let h = ((total_secs % 86400) / 3600) as u32;
    let m = ((total_secs % 3600) / 60) as u32;
    let s = (total_secs % 60) as u32;
    (h, m, s)
}

pub(crate) fn calculate_alarm_diff_secs(target_h: u32, target_m: u32) -> u64 {
    let (cur_h, cur_m, cur_s) = get_local_h_m_s();
    let cur_total_secs = (cur_h * 3600 + cur_m * 60 + cur_s) as i64;
    let target_total_secs = (target_h * 3600 + target_m * 60) as i64;
    let mut diff = target_total_secs - cur_total_secs;
    if diff <= 0 {
        diff += 86400; // tomorrow
    }
    diff as u64
}

pub(crate) fn resolve_alarm_sound_path(kind: &str) -> &'static str {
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

pub(crate) fn play_alarm_sound(kind: &str) {
    stop_alarm_sound();
    let sock = find_pulse_socket();
    let mut cmd = Command::new("paplay");
    let file = resolve_alarm_sound_path(kind);
    cmd.args(["--device=master", file]);
    if let Some(ref s) = sock {
        cmd.env("PULSE_SERVER", format!("unix:{s}"));
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if let Ok(mut child) = cmd.spawn() {
        let pid = child.id();
        ALARM_PID.store(pid, Ordering::SeqCst);
        std::thread::spawn(move || {
            let _ = child.wait();
            let _ = ALARM_PID.compare_exchange(pid, 0, Ordering::SeqCst, Ordering::SeqCst);
        });
    }
}

pub(crate) fn stop_alarm_sound() {
    let pid = ALARM_PID.swap(0, Ordering::SeqCst);
    if pid != 0 {
        unsafe {
            libc::kill(pid as libc::pid_t, libc::SIGKILL);
        }
    }
}



pub(crate) fn plural_russian(n: u32, one: &str, two_four: &str, five_many: &str) -> String {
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

