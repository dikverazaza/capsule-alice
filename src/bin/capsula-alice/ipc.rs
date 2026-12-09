use serde_json::{json, Value};
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    os::unix::net::UnixListener,
    path::Path,
    sync::atomic::Ordering,
    time::{Duration, Instant},
};

use crate::audio::playback::{spawn_speech_stream, stop_speech};
use crate::audio::pulse::{apply_volume, duck_music, read_pulse_master_volume, set_volume_level, unduck_music};
use crate::commands::speak_text;
use crate::commands::timers::{parse_alarm_command, parse_timer_command, plural_russian, AlarmAction, TimerAction};
use crate::config::{find_yandex_token, MODEL_ID, SAMPLE_RATE_PLAY};
use crate::hardware::display::{
    current_cached_outdoor_temp, display_weather_temp, set_whisper_dim, show_night_screen_badge,
    show_screen_overlay, ScreenOverlay, CLOCK_WEATHER_CYCLE, CURRENT_VOLUME,
};
use crate::hardware::mic::apply_mic_mute;
use crate::hardware::ring::{night_ipc_to_ring_cmd, read_night_state_json, set_ring, set_ring_idle};
use crate::media::music::{pause_music, read_current_media, send_music_cmd, start_yandex_music, CurrentMediaInfo};
use crate::media::radio::{
    ensure_yandex_radio_catalog, play_default_yandex_radio, play_named_radio_yandex,
    radio_name_score, score_fm_station, start_yandex_fm_by_id, step_radio_station, stop_radio,
    RadioStartOutcome,
};
use crate::protocol::uniproxy_json::UniproxySession;
use crate::state::{
    mark_music_started, persist_auto_whisper, persist_timer_state, set_alice_busy,
    set_player_sleep_timer, sleep_timer_remaining_secs, ActiveAlarm, ActiveTimer, YandexFmStation,
    YandexRotorStation, ALARM_RINGING, ALICE_BUSY, AUTO_WHISPER, DND_MODE, LOCAL_ALARM, LOCAL_TIMER,
    MIC_MUTED, MUSIC_PLAYING, NIGHT_LIGHT_ACTIVE, RADIO_ACTIVE, RADIO_INFO, WHISPER_MODE,
    YANDEX_RADIO_CACHE,
};

pub(crate) fn decode_b64_utf8(s: &str) -> Option<String> {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    let bytes = STANDARD.decode(s.trim().as_bytes()).ok()?;
    String::from_utf8(bytes).ok()
}

pub(crate) fn spawn_alice_control_server(uniproxy: UniproxySession) {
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


pub(crate) async fn handle_alice_ipc_command(cmd: &str, uniproxy: &UniproxySession) -> String {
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

