pub(crate) mod pc;
pub(crate) mod timers;
pub(crate) mod wake_filter;

use serde_json::Value;
use std::{
    sync::atomic::Ordering,
    time::{Duration, Instant},
};
use tokio::{sync::mpsc, time::sleep};
use tokio_tungstenite::WebSocketStream;

use crate::audio::playback::{pcm_duration, spawn_speech_stream, speech_still_playing, stop_speech};
use crate::audio::pulse::{apply_volume, duck_music, read_pulse_master_volume, set_volume_level, unduck_music};
use crate::config::{find_yandex_token, SAMPLE_RATE_PLAY, WAKE_TRIGGER_FILE};
use crate::hardware::display::{
    current_cached_outdoor_temp, display_weather_temp, is_smart_home_intent, is_weather_query,
    record_weather_temp, set_whisper_dim, show_night_screen_badge, show_screen_overlay,
    ScreenOverlay, CLOCK_WEATHER_CYCLE, CURRENT_VOLUME,
};
use crate::hardware::mic::apply_mic_mute;
use crate::hardware::ring::{set_ring, set_ring_idle};
use crate::media::bluetooth::{disable_bluetooth, enable_bluetooth, get_bluetooth_status};
use crate::media::music::{pause_music, read_current_media, send_music_cmd, start_yandex_music, CurrentMediaInfo};
use crate::media::radio::{
    ensure_yandex_radio_catalog, is_strong_fm_candidate, play_default_yandex_radio,
    play_named_radio_yandex, start_yandex_fm_by_id, step_radio_station, stop_radio,
    RadioStartOutcome,
};
use crate::protocol::uniproxy_json::UniproxySession;
use crate::state::{
    mark_music_started, next_vins_fallback_reply, persist_auto_whisper, persist_timer_state,
    reset_to_waiting, set_alice_busy, set_allow_followup, set_player_sleep_timer, set_task_whisper,
    sleep_timer_remaining_secs, ActiveAlarm, ActiveTimer, VoiceState, ADAPTIVE_BASE_VOLUME,
    ADAPTIVE_VOLUME, ALARM_RINGING, AUTO_WHISPER, DND_MODE, LOCAL_ALARM, LOCAL_TIMER,
    MUSIC_PLAYING, NIGHT_LIGHT_ACTIVE, RADIO_ACTIVE, WHISPER_MODE,
};
use timers::{
    calculate_alarm_diff_secs, get_local_h_m_s, parse_alarm_command, parse_reminder_command,
    parse_russian_num, parse_timer_command, plural_russian, stop_alarm_sound, AlarmAction,
    TimerAction,
};
use wake_filter::is_stop_command;

pub(crate) async fn speak_dynamic_reply(
    prompt: &str,
    fallback: &str,
    uniproxy: &UniproxySession,
    vins_ws: Option<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>>,
    speech_end_time: &mut Instant,
    state: &mut VoiceState,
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
            *state = VoiceState::Speaking;
        }
        Err(e) => {
            eprintln!("[Dynamic] Vins недоступен ({e}); локальный ответ «{fallback}».");
            set_allow_followup(fallback == "Слушаю вас");
            speak_text(fallback, uniproxy, speech_end_time, state).await;
        }
    }
}

pub(crate) async fn execute_command(
    cmd: &str,
    uniproxy: &UniproxySession,
    mut warm_ws: Option<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>>,
    is_followup: bool,
    speech_end_time: &mut Instant,
    state: &mut VoiceState,
) {
    // 0. Stop ringing alarm or timer
    if ALARM_RINGING.load(Ordering::SeqCst) {
        println!("[Timer/Alarm] Остановка по голосовой команде: «{cmd}».");
        ALARM_RINGING.store(false, Ordering::SeqCst);
        let _ = stop_alarm_sound();
        set_ring("night_off");
        set_ring("off");
        set_alice_busy(false);
        let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
        *state = VoiceState::WaitingWakeword;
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

    // 0.25 PC control (Wake-on-LAN & Deskctl Bridge)
    if let Some(reply) = pc::handle_pc_command(cmd).await {
        println!("[PC] Ответ: «{reply}»");
        speak_text_with_ws(&reply, uniproxy, warm_ws.take(), speech_end_time, state).await;
        return;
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
        *state = VoiceState::WaitingWakeword;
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
        *state = VoiceState::WaitingWakeword;
        return;
    }

    // 8. Resume / Continue Music («поиграй со мной» не должно перехватываться как музыка)
    let has_paused_track = matches!(read_current_media(), Some(CurrentMediaInfo::Track { paused: true, .. }));
    if cmd.contains("возобнови") || cmd.contains("сними с пауз")
        || cmd.contains("продолжи музык") || cmd.contains("продолжай музык")
        || cmd.contains("играй музык")
        || ((music_now || has_paused_track)
            && matches!(cmd, "продолжи" | "продолжай" | "продолжай играть" | "играй" | "включи обратно"))
    {
        println!("[Music] Возобновление музыки");
        start_yandex_music("resume");
        unduck_music();
        set_ring("music");
        set_alice_busy(false);
        let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
        *state = VoiceState::WaitingWakeword;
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
                            *state = VoiceState::Speaking;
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
            *state = VoiceState::Speaking;
        }
        Err(e) => {
            eprintln!("[Vins Error]: {e}");
            set_allow_followup(false);
            speak_text("Извините, не удалось связаться с сервером.", uniproxy, speech_end_time, state).await;
        }
    }
}

pub(crate) async fn announce_radio_outcome(
    outcome: RadioStartOutcome,
    uniproxy: &UniproxySession,
    warm_ws: &mut Option<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>>,
    speech_end_time: &mut Instant,
    state: &mut VoiceState,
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

pub(crate) async fn switch_fm_station_and_speak(
    delta: isize,
    uniproxy: &UniproxySession,
    warm_ws: &mut Option<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>>,
    speech_end_time: &mut Instant,
    state: &mut VoiceState,
) {
    if let Some(title) = step_radio_station(delta, uniproxy).await {
        mark_music_started();
        speak_text_with_ws(&format!("Переключаю на «{title}»."), uniproxy, warm_ws.take(), speech_end_time, state).await;
    } else {
        speak_text_with_ws("Не удалось переключить радиостанцию.", uniproxy, warm_ws.take(), speech_end_time, state).await;
    }
}

pub(crate) async fn speak_text(
    text: &str,
    uniproxy: &UniproxySession,
    speech_end_time: &mut Instant,
    state: &mut VoiceState,
) {
    speak_text_with_ws(text, uniproxy, None, speech_end_time, state).await;
}

/// Как speak_text, но с уже прогретым WebSocket и мгновенным стримингом в pacat:
/// первый чанк TTS начинает играть сразу после ответа сервера (~150 мс).
pub(crate) async fn speak_text_with_ws(
    text: &str,
    uniproxy: &UniproxySession,
    tts_ws: Option<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>>,
    speech_end_time: &mut Instant,
    state: &mut VoiceState,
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
            *state = VoiceState::Speaking;
        }
        Err(e) => {
            eprintln!("[TTS Error]: {e}");
            stop_speech();
            set_ring_idle();
            set_alice_busy(false);
            let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
            *state = VoiceState::WaitingWakeword;
        }
    }
}

