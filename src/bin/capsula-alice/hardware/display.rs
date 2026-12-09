use std::{
    fs,
    path::Path,
    sync::atomic::{AtomicBool, AtomicU32, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use crate::commands::timers::{get_local_h_m_s, parse_russian_num};
use crate::config::find_pulse_socket;
use crate::hardware::ring::set_ring;
use crate::state::{ALARM_RINGING, LAST_VOLUME_TOUCH, LOCAL_TIMER, MIC_MUTED};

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
pub(crate) struct DigitPins {
    a: usize,
    b: usize,
    c: usize,
    d: usize,
    e: usize,
    f: usize,
    g: usize,
}

#[cfg_attr(feature = "base", allow(dead_code))]
pub(crate) const D1: DigitPins = DigitPins { a: 2, b: 29, c: 22, d: 18, e: 23, f: 30, g: 25 };
#[cfg_attr(feature = "base", allow(dead_code))]
pub(crate) const D2: DigitPins = DigitPins { a: 27, b: 26, c: 20, d: 19, e: 24, f: 28, g: 21 };
#[cfg_attr(feature = "base", allow(dead_code))]
pub(crate) const D3: DigitPins = DigitPins { a: 1, b: 3, c: 8, d: 6, e: 7, f: 5, g: 4 };
#[cfg_attr(feature = "base", allow(dead_code))]
pub(crate) const D4: DigitPins = DigitPins { a: 11, b: 13, c: 12, d: 15, e: 14, f: 9, g: 10 };
#[cfg_attr(feature = "base", allow(dead_code))]
pub(crate) const COLON_TOP: usize = 17;
#[cfg_attr(feature = "base", allow(dead_code))]
pub(crate) const COLON_BOTTOM: usize = 16;

#[cfg_attr(feature = "base", allow(dead_code))]
pub(crate) fn get_char_mask(ch: char) -> u8 {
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
pub(crate) fn get_digit_mask(d: u32) -> u8 {
    match d {
        0..=9 => get_char_mask((b'0' + (d as u8)) as char),
        _ => 0,
    }
}

#[cfg_attr(feature = "base", allow(dead_code))]
pub(crate) fn apply_digit_mask(pins: &DigitPins, mask: u8, leds: &mut [bool; 31]) {
    if (mask & 0x01) != 0 { leds[pins.a] = true; }
    if (mask & 0x02) != 0 { leds[pins.b] = true; }
    if (mask & 0x04) != 0 { leds[pins.c] = true; }
    if (mask & 0x08) != 0 { leds[pins.d] = true; }
    if (mask & 0x10) != 0 { leds[pins.e] = true; }
    if (mask & 0x20) != 0 { leds[pins.f] = true; }
    if (mask & 0x40) != 0 { leds[pins.g] = true; }
}

#[cfg_attr(feature = "base", allow(dead_code))]
pub(crate) fn format_temp_4chars(temp_c: i32) -> [char; 4] {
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
pub(crate) fn format_volume_4chars(vol: u32) -> [char; 4] {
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
pub(crate) fn render_chars_4(chars: [char; 4], leds: &mut [bool; 31]) {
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
pub(crate) enum ScreenOverlay {
    Volume(u32),
    Temperature(i32),
    Text([char; 4], bool),
}

#[cfg_attr(feature = "base", allow(dead_code))]
pub(crate) static SCREEN_OVERLAY: std::sync::Mutex<Option<(ScreenOverlay, Instant)>> = std::sync::Mutex::new(None);
pub(crate) static LAST_OUTDOOR_TEMP: std::sync::Mutex<Option<(i32, Instant)>> = std::sync::Mutex::new(None);
pub(crate) static CLOCK_WEATHER_CYCLE: AtomicBool = AtomicBool::new(true);
#[cfg_attr(feature = "base", allow(dead_code))]
pub(crate) static WHISPER_DIM_UNTIL: std::sync::Mutex<Option<Instant>> = std::sync::Mutex::new(None);
pub(crate) static CURRENT_VOLUME: AtomicU32 = AtomicU32::new(20);

pub(crate) fn show_screen_overlay(kind: ScreenOverlay, dur: Duration) {
    #[cfg(not(feature = "base"))]
    if let Ok(mut g) = SCREEN_OVERLAY.lock() {
        *g = Some((kind, Instant::now() + dur));
    }
    #[cfg(feature = "base")]
    {
        let _ = (kind, dur);
    }
}

pub(crate) fn show_volume_overlay(vol: u32) {
    #[cfg(not(feature = "base"))]
    show_screen_overlay(ScreenOverlay::Volume(vol), Duration::from_millis(1800));
    #[cfg(feature = "base")]
    let _ = vol;
}

pub(crate) fn display_weather_temp(temp: i32, dur_secs: u64) {
    #[cfg(feature = "base")]
    {
        let _ = dur_secs;
        set_ring(&format!("weather {temp}"));
    }
    #[cfg(not(feature = "base"))]
    show_screen_overlay(ScreenOverlay::Temperature(temp), Duration::from_secs(dur_secs));
}

pub(crate) fn show_night_screen_badge(ring_cmd: &str) {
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

pub(crate) fn set_whisper_dim(dur: Duration) {
    if let Ok(mut g) = WHISPER_DIM_UNTIL.lock() {
        *g = Some(Instant::now() + dur);
    }
}

pub(crate) fn current_cached_outdoor_temp() -> Option<i32> {
    LAST_OUTDOOR_TEMP.lock().ok().and_then(|g| {
        g.and_then(|(t, at)| (at.elapsed() < Duration::from_secs(4 * 3600)).then_some(t))
    })
}

/// Extracts outdoor air temperature in °C from Yandex Vins weather questions/answers.
/// Avoids false positives on time, wind speed (м/с), pressure (мм), or percentage tokens.
pub(crate) fn extract_temperature_celsius(query: &str, reply: &str) -> Option<i32> {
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

pub(crate) fn record_weather_temp(query: &str, reply: &str, show_now: bool) -> Option<i32> {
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

pub(crate) fn is_weather_query(query: &str) -> bool {
    let ql = query.to_lowercase().replace('ё', "е");
    [
        "погод", "градус", "температур", "на улице", "прогноз",
        "холодно ли", "тепло ли", "мороз", "дожд", "снег",
    ]
    .iter()
    .any(|kw| ql.contains(kw))
}

pub(crate) fn is_smart_home_intent(query: &str, vr_speech: &str) -> bool {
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


#[cfg_attr(feature = "base", allow(dead_code))]
pub(crate) fn read_als_raw() -> Option<f32> {
    if let Ok(s) = fs::read_to_string("/sys/bus/iio/devices/iio:device0/in_illuminance_clear_raw") {
        s.trim().parse::<f32>().ok()
    } else {
        None
    }
}

#[cfg_attr(feature = "base", allow(dead_code))]
pub(crate) fn als_to_brightness(raw: f32) -> u8 {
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
pub(crate) fn spawn_clock_daemon() {
    println!("[Screen] Base Capsule: часы capsula-led в тишине отображает ring_daemon на LED-кольце.");
}

#[cfg(not(feature = "base"))]
pub(crate) fn spawn_clock_daemon() {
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

