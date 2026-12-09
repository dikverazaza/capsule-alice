//! Autonomous Standalone Alice Assistant Daemon for VK Capsule Mini
//! Written in native Rust, compiled for aarch64-unknown-linux-musl.

mod audio;
mod commands;
mod config;
mod hardware;
mod ipc;
mod media;
mod protocol;
mod state;

use anyhow::Result;
use std::{
    collections::VecDeque,
    fs::{self, File},
    io::Read,
    path::Path,
    process::{Command, Stdio},
    sync::atomic::Ordering,
    time::{Duration, Instant},
};
use tokio::{sync::mpsc, time::sleep};

use audio::playback::{speech_still_playing, stop_speech};
use audio::pulse::{
    apply_volume, duck_music, read_pulse_master_volume, spawn_music_volume_applier, unduck_music,
    MUSIC_PLAYING_FLAG,
};
use audio::vad::{
    classify_utterance_whisper, compute_rms, decode_chunk_samples, is_impulsive_click,
    is_vad_active_frame, is_vad_active_frame_with_whisper,
};
use commands::timers::{play_alarm_sound, stop_alarm_sound};
use commands::wake_filter::{clean_alice_prompt, is_alice_wake, is_boris_or_false_wake, is_explicit_voice_command};
use commands::{execute_command, speak_dynamic_reply};
use config::*;
use hardware::display::{
    record_weather_temp, spawn_clock_daemon, CLOCK_WEATHER_CYCLE, CURRENT_VOLUME,
};
use hardware::mic::{apply_mic_mute, spawn_mic_control_listener};
use hardware::ring::{set_ring, set_ring_idle};
#[cfg(feature = "base")]
use hardware::touch::read_base_mic_muted;
use hardware::touch::spawn_touch_monitor;
use ipc::spawn_alice_control_server;
use media::bluetooth::notify_bt_ipc_fire_and_forget;
use media::music::{pause_music, send_music_cmd};
use media::radio::{stop_radio, warm_yandex_radio_catalog};
use protocol::uniproxy_json::UniproxySession;
use state::*;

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
    // Stock `vqe` source already runs Speex AGC at -3 dBFS (agc_lvl 23100, as in the original voice-agent):
    // keep PulseAudio at 100% (65536 = 0 dB) because 150% (98304, +10.57 dB cubic) clipped normal speech into square waves.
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
    uniproxy.prewarm_ws();
    spawn_music_volume_applier();

    // 60 чанков = 1.2 с. Этого хватает, чтобы «Алиса, стоп», сказанная
    // одним дыханием, целиком попала в ASR даже при позднем wake-word триггере.
    let mut audio_pre_buffer: VecDeque<Vec<u8>> = VecDeque::with_capacity(60);
    // Аудио до детекции wake word: «Алиса привет» должно не терять «привет».
    let mut pending_seed: Vec<Vec<u8>> = Vec::new();
    let mut noise_floor = 300.0f32;
    let mut state = VoiceState::WaitingWakeword;
    let mut followup_deadline = Instant::now();
    // Защита от эха собственного ответа в первые мгновения окна продолжения.
    let mut followup_guard_until = Instant::now();
    let mut followup_speech_chunks: usize = 0;
    let mut is_followup_turn = false;
    let mut last_activation_was_wake = false;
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
        if state == VoiceState::WaitingWakeword {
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
            && state == VoiceState::WaitingWakeword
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
        if last_debug_log.elapsed() >= Duration::from_secs(15) && state == VoiceState::WaitingWakeword {
            println!("[Audio Monitor] Фон RMS: {:.0} (Порог речи: {:.0}, Порог тишины: {:.0})", noise_floor, speech_threshold, silence_threshold);
            last_debug_log = Instant::now();
        }

        // State-driven busy sync: inform wakewordd when Alice is active.
        let waker_should_listen = !MIC_MUTED.load(Ordering::SeqCst) && (state == VoiceState::WaitingWakeword || state == VoiceState::Speaking || state == VoiceState::FollowupListen);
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
                stop_alarm_sound();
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
            stop_alarm_sound();
            set_ring("night_off");
            set_ring("off");
            if touch_woke {
                set_alice_busy(false);
                let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
                state = VoiceState::WaitingWakeword;
                continue;
            }
        }

        // -------------------------------------------------------------------
        // State 1: SPEAKING
        // -------------------------------------------------------------------
        if state == VoiceState::Speaking {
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
                    state = VoiceState::WaitingWakeword;
                    continue;
                }
                if MUSIC_PLAYING.load(Ordering::SeqCst) || RADIO_ACTIVE.load(Ordering::SeqCst) {
                    println!("[*] Алиса закончила ответ. Играет музыка/радио — ожидание слова «Алиса».");
                    unduck_music();
                    set_ring("music");
                    set_alice_busy(false);
                    let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
                    state = VoiceState::WaitingWakeword;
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
                    state = VoiceState::WaitingWakeword;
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
                    state = VoiceState::WaitingWakeword;
                    continue;
                }
                println!("[*] Алиса закончила ответ. Слушаю продолжение (окно 5.0 с)...");
                unduck_music();
                sleep(Duration::from_millis(120)).await;
                while pcm_rx.try_recv().is_ok() {}
                audio_pre_buffer.clear();
                set_ring("listen");
                set_alice_busy(false);
                let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
                followup_deadline = Instant::now() + FOLLOWUP_WINDOW;
                followup_guard_until = Instant::now() + Duration::from_millis(100);
                followup_speech_chunks = 0;
                state = VoiceState::FollowupListen;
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
                last_activation_was_wake = local_wake && !touch_woke;
                state = VoiceState::RecordingCommand;
                continue;
            }
            continue;
        }

        // -------------------------------------------------------------------
        // State 2: FOLLOWUP_LISTEN (Слушаем продолжение диалога)
        // -------------------------------------------------------------------
        if state == VoiceState::FollowupListen {
            if Instant::now() >= followup_deadline {
                println!("[*] Диалог завершен: продолжения нет. Возврат в ожидание.");
                unduck_music();
                set_ring_idle();
                set_alice_busy(false);
                let _ = std::fs::write(WAKE_TRIGGER_FILE, "");
                state = VoiceState::WaitingWakeword;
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
                last_activation_was_wake = local_wake && !touch_woke;
                state = VoiceState::RecordingCommand;
                continue;
            }

            // Первые 100 мс после включения кольца игнорируем остаточное эхо спикера
            if Instant::now() < followup_guard_until {
                continue;
            }

            // Продолжение диалога: уверенная речь или шёпот (60 мс устойчиво — отсекает стук клавиш)
            let followup_threshold = (noise_floor * 1.55 + 100.0).max(420.0);
            let (f_active, f_rms, f_crest) = is_vad_active_frame(&samples, noise_floor, followup_threshold);
            if f_active {
                followup_speech_chunks += 1;
                if followup_speech_chunks >= 3 { // 60 мс устойчивой речи
                    println!("[!] Продолжение диалога: голос зафиксирован (RMS={:.0}, th={:.0}, crest={:.1})", f_rms, followup_threshold, f_crest);
                    duck_music();
                    set_alice_busy(true);
                    set_ring("listen");
                    // Забираем чанки из pre-buffer, чтобы не обрезать первое слово фразы
                    pending_seed = audio_pre_buffer.iter().cloned().collect();
                    audio_pre_buffer.clear();
                    is_followup_turn = true;
                    last_activation_was_wake = false;
                    followup_turns += 1;
                    followup_speech_chunks = 0;
                    state = VoiceState::RecordingCommand;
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
        if state == VoiceState::WaitingWakeword {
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
                last_activation_was_wake = local_wake && !touch_woke;
                followup_turns = 0;
                state = VoiceState::RecordingCommand;
                continue;
            }

            continue;
        }

        // -------------------------------------------------------------------
        // State 4: RECORDING_COMMAND (User is speaking their command)
        // -------------------------------------------------------------------
        if state == VoiceState::RecordingCommand {
            // Кольцо уже переведено в listen блоком активации/прерывания.
            // Повторная команда сбрасывала бы анимацию на первый кадр.
            let t_record_start = Instant::now();

            // Готовим канал ответа Vins параллельно с записью и распознаванием.
            let up_vins = uniproxy.clone();
            let warm_vins_ws_task = tokio::spawn(async move {
                up_vins.take_or_connect().await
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
            let min_trailing = if is_followup_turn { 3 } else { 4 };
            let continuous_pre_trigger_speech = trailing_speech_chunks >= min_trailing;
            let mut user_started_speaking = continuous_pre_trigger_speech;
            let mut heard_speech = false;
            let mut live_asr_tx: Option<mpsc::UnboundedSender<Vec<u8>>> = None;
            let mut live_asr_task: Option<tokio::task::JoinHandle<Result<(String, usize)>>> = None;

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
                            if let Some(ref tx) = live_asr_tx {
                                let _ = tx.send(next_chunk.clone());
                            }
                            command_chunks.push(next_chunk);
                            if is_active {
                                post_trigger_speech_chunks += 1;
                                if post_trigger_speech_chunks >= 4 && live_asr_tx.is_none() {
                                    let (tx, rx) = mpsc::unbounded_channel();
                                    for c in &command_chunks {
                                        let _ = tx.send(c.clone());
                                    }
                                    let up_asr = uniproxy.clone();
                                    live_asr_task = Some(tokio::spawn(async move {
                                        up_asr.recognize_pcm_live(rx).await
                                    }));
                                    live_asr_tx = Some(tx);
                                }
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
                                let tail_chunks = if command_chunks.len() < 150 { 35 } else { 45 }; // 0.7с для коротких фраз, 0.9с для длинных
                                if silence_chunks >= tail_chunks {
                                    // Если после wake word не было реальной речи (только хвост «Алиса»),
                                    // не отправляем пустоту в ASR, а даём договорить остаток окна 5с!
                                    if post_trigger_speech_chunks < 5 && Instant::now() < wait_window_deadline {
                                        println!("[*] Хвост wake-word без команды ({} пост-чанков) — продолжаю ожидание команды...", post_trigger_speech_chunks);
                                        live_asr_tx = None;
                                        if let Some(t) = live_asr_task.take() { t.abort(); }
                                        user_started_speaking = false;
                                        command_chunks.clear();
                                        post_trigger_start_idx = 0;
                                        silence_chunks = 0;
                                        speech_consecutive = 0;
                                        listen_deadline = wait_window_deadline;
                                    } else if command_chunks.len() >= 25 && post_trigger_speech_chunks >= 5 {
                                        println!("[*] VAD: Конец фразы зафиксирован по паузе в {:.2} с ({} чанков, ~{:.1}с, floor={:.0}).", (tail_chunks as f32) * 0.02, command_chunks.len(), (command_chunks.len() as f32) * 0.02, adaptive_silence_th);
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
                drop(live_asr_tx.take());
                if let Some(t) = live_asr_task.take() { t.abort(); }
                warm_vins_ws_task.abort();
                println!("[*] Окно ожидания команды истекло (тишина 5 с) — возврат в режим ожидания.");
                reset_to_waiting(&mut state);
                is_followup_turn = false;
                while pcm_rx.try_recv().is_ok() {}
                audio_pre_buffer.clear();
                continue;
            }

            set_ring("think");
            println!("[*] Распознавание команды через Yandex Cloud ASR...");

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
            drop(live_asr_tx.take()); // Закрываем канал и отправляем CloseStream в live ASR
            let asr_res = if let Some(task) = live_asr_task.take() {
                match task.await {
                    Ok(Ok((text, results))) if !text.is_empty() || results > 0 => Ok(text),
                    _ => {
                        let trim_end = if silence_chunks > 12 {
                            command_chunks.len().saturating_sub(silence_chunks - 12)
                        } else {
                            command_chunks.len()
                        };
                        uniproxy.recognize_pcm_stream(&command_chunks[..trim_end]).await
                    }
                }
            } else {
                let trim_end = if silence_chunks > 12 {
                    command_chunks.len().saturating_sub(silence_chunks - 12)
                } else {
                    command_chunks.len()
                };
                uniproxy.recognize_pcm_stream(&command_chunks[..trim_end]).await
            };
            match asr_res {
                Ok(raw_text) => {
                    println!("[Latency] ASR: {} ms", t_asr.elapsed().as_millis());
                    println!("[ASR Raw]: «{}»", raw_text);
                    let cmd = clean_alice_prompt(&raw_text.to_lowercase());
                    let is_noise_word = matches!(
                        cmd.as_str(),
                        "а" | "э" | "о" | "и" | "у" | "мм" | "угу" | "ага" | "ого" | "ну" | "а д" | "да" | "д" | "хм"
                    );

                    // В режиме продолжения диалога короткие подтверждения («да», «нет», «давай», «хорошо») — это нормальные ответы
                    let is_followup_answer = is_followup_turn && (cmd == "да" || cmd == "нет" || cmd == "давай" || cmd == "хорошо");

                    // Если триггер сработал на фоне непрерывной речи (в ASR попал сам пре-буфер триггера),
                    // но облачный ASR не увидел ни «Алиса», ни явной команды действия — это чужой разговор.
                    if last_activation_was_wake
                        && continuous_pre_trigger_speech
                        && !is_followup_turn
                        && !is_alice_wake(&raw_text)
                        && !is_explicit_voice_command(&cmd)
                    {
                        println!("[Alice] Фоновая речь без обращения «Алиса» («{}») — игнорирую.", raw_text);
                        reset_to_waiting(&mut state);
                        is_followup_turn = false;
                        continue;
                    }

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
                                        warm_vins_ws_task.await.ok().and_then(Result::ok),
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
                            let vins_ws = warm_vins_ws_task.await.ok().and_then(Result::ok);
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


#[cfg(test)]
mod tests {
    use super::*;
    use crate::audio::pulse::*;
    use crate::audio::vad::*;
    use crate::commands::timers::*;
    use crate::commands::wake_filter::*;
    use crate::config::*;
    use crate::hardware::display::*;
    use crate::hardware::ring::*;
    use crate::hardware::touch::*;
    use crate::media::radio::*;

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
        assert!(is_explicit_voice_command("включи хит фм"));
        assert!(is_explicit_voice_command("стоп"));
        assert!(!is_explicit_voice_command("меня вот это"));
        assert!(!is_explicit_voice_command("сколько их там 3 фильма"));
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

    #[test]
    fn knowledge_fallback_helpers_work() {
        use crate::protocol::knowledge::{
            clean_wiki_extract, is_vins_refusal_stub, is_wiki_hit_relevant,
            normalize_factoid_candidates,
        };
        assert!(is_vins_refusal_stub("Тут в двух словах не рассказать. Отправить ссылку?"));
        assert!(!is_vins_refusal_stub("Александр Сергеевич Пушкин — русский поэт."));

        let cands = normalize_factoid_candidates("расскажи про ивана золо простыми словами");
        assert_eq!(cands[0], "кто такой ивана золо");
        assert_eq!(cands[1], "что такое ивана золо");
        let cands_ob = normalize_factoid_candidates("расскажи об иван золо");
        assert_eq!(cands_ob[0], "кто такой иван золо");
        assert_eq!(
            normalize_factoid_candidates("объясни квантовую запутанность простыми словами"),
            vec!["что такое квантовую запутанность"]
        );

        let cleaned = clean_wiki_extract("Ква\u{0301}нтовая запу\u{0301}танность (англ. quantum) — явление.");
        assert_eq!(cleaned, "Квантовая запутанность, явление.");

        assert!(!is_wiki_hit_relevant(
            "как починить стиральную машину",
            "Новейший завет",
            "«Новейший завет» — комедия режиссёра.",
            Some("комедия 2015 года"),
        ));
        assert!(is_wiki_hit_relevant(
            "объясни квантовую запутанность простыми словами",
            "Квантовая запутанность",
            "Квантовая запутанность — квантовомеханическое явление.",
            Some("физическое явление"),
        ));
    }

    #[test]
    fn pc_command_parsing_and_speaker_isolation() {
        use crate::commands::pc::{extract_process_name, parse_pc_command, PcCommand, PcPowerAction};
        use capsula_lib::config::PcApp;
        let mut cfg = capsula_lib::config::AppConfig::default();
        cfg.apps.extend([
            PcApp { id: "tanks".into(), label: "Prime Tanki".into(), path: r"C:\Users\User\AppData\Local\Programs\PrimeTanki\PrimeTankiLauncher.exe".into() },
            PcApp { id: "antigravity".into(), label: "Antigravity".into(), path: r"C:\Users\User\AppData\Local\Programs\antigravity\Antigravity.exe".into() },
            PcApp { id: "codex".into(), label: "Codex".into(), path: r"shell:AppsFolder\OpenAI.Codex_2p2nqsd0c76g0!App".into() },
            PcApp { id: "fortnite".into(), label: "Fortnite".into(), path: "com.epicgames.launcher://apps/fn%3A4fe75bbc5a674f4f9b356b5c90567da5%3AFortnite?action=launch&silent=true".into() },
            PcApp { id: "epic".into(), label: "Epic Games".into(), path: r"C:\Program Files\Epic Games\Launcher\Portal\Binaries\Win64\EpicGamesLauncher.exe".into() },
        ]);
        if let Some(r) = cfg.apps.iter_mut().find(|a| a.id == "roblox") {
            r.path = r"C:\ProgramData\Microsoft\Windows\Start Menu\Programs\Roblox\Roblox Player.lnk".into();
        }

        // WOL
        assert_eq!(parse_pc_command("включи компьютер", &cfg), Some(PcCommand::Wake));
        assert_eq!(parse_pc_command("разбуди пк", &cfg), Some(PcCommand::Wake));
        assert_eq!(parse_pc_command("запусти комп", &cfg), Some(PcCommand::Wake));

        // Питание
        assert_eq!(
            parse_pc_command("выключи компьютер", &cfg),
            Some(PcCommand::Power(PcPowerAction::Shutdown))
        );
        assert_eq!(
            parse_pc_command("перезагрузи пк", &cfg),
            Some(PcCommand::Power(PcPowerAction::Restart))
        );
        assert_eq!(
            parse_pc_command("усыпи комп", &cfg),
            Some(PcCommand::Power(PcPowerAction::Sleep))
        );
        assert_eq!(
            parse_pc_command("переведи компьютер в спящий режим", &cfg),
            Some(PcCommand::Power(PcPowerAction::Sleep))
        );
        assert_eq!(
            parse_pc_command("отправь пк в гибернацию", &cfg),
            Some(PcCommand::Power(PcPowerAction::Hibernate))
        );

        // Громкость и звук на ПК
        assert_eq!(
            parse_pc_command("сделай погромче на компьютере", &cfg),
            Some(PcCommand::VolumeUp)
        );
        assert_eq!(
            parse_pc_command("сделай тише на пк", &cfg),
            Some(PcCommand::VolumeDown)
        );
        assert_eq!(
            parse_pc_command("громкость на компе 40", &cfg),
            Some(PcCommand::VolumeSet(40))
        );
        assert_eq!(
            parse_pc_command("громкость на компьютере пятьдесят", &cfg),
            Some(PcCommand::VolumeSet(50))
        );
        assert_eq!(
            parse_pc_command("выключи звук на пк", &cfg),
            Some(PcCommand::Mute)
        );
        assert_eq!(
            parse_pc_command("включи звук на компьютере", &cfg),
            Some(PcCommand::Unmute)
        );

        // Медиа и статус на ПК
        assert_eq!(
            parse_pc_command("пауза на компьютере", &cfg),
            Some(PcCommand::MediaPause)
        );
        assert_eq!(
            parse_pc_command("следующий трек на пк", &cfg),
            Some(PcCommand::MediaNext)
        );
        assert_eq!(
            parse_pc_command("предыдущий трек на компе", &cfg),
            Some(PcCommand::MediaPrev)
        );
        assert_eq!(
            parse_pc_command("что играет на пк", &cfg),
            Some(PcCommand::MediaStatus)
        );
        assert_eq!(
            parse_pc_command("статус компьютера", &cfg),
            Some(PcCommand::SystemStatus)
        );
        assert_eq!(
            parse_pc_command("загрузка пк", &cfg),
            Some(PcCommand::SystemStatus)
        );

        // Приложения
        assert!(matches!(
            parse_pc_command("запусти стим", &cfg),
            Some(PcCommand::LaunchApp { ref label, .. }) if label == "Steam"
        ));
        assert!(matches!(
            parse_pc_command("включи браузер", &cfg),
            Some(PcCommand::LaunchApp { ref label, .. }) if label == "Brave"
        ));
        assert!(matches!(
            parse_pc_command("включи стим", &cfg),
            Some(PcCommand::LaunchApp { ref label, .. }) if label == "Steam"
        ));
        assert!(matches!(
            parse_pc_command("выключи браузер", &cfg),
            Some(PcCommand::KillApp { ref label, ref process_name }) if label == "Brave" && process_name == "brave.exe"
        ));

        // Все новые приложения и extract_process_name
        for (phrase, expected_id) in [
            ("запусти танки", "Prime Tanki"),
            ("включи майнкрафт", "Minecraft Launcher"),
            ("открой роблокс", "Roblox"),
            ("запусти антигравити", "Antigravity"),
            ("открой кодекс", "Codex"),
            ("включи фортнайт", "Fortnite"),
            ("открой эпик геймс", "Epic Games"),
            ("включи телеграм", "Telegram"),
            ("открой квилл", "Telegram"),
            ("запусти воркбади", "WorkBuddy"),
            ("включи дискорд феникс", "Discord"),
            ("открой телемост", "Яндекс Телемост"),
        ] {
            assert!(
                matches!(parse_pc_command(phrase, &cfg), Some(PcCommand::LaunchApp { ref label, .. }) if label == expected_id),
                "Ожидался запуск {expected_id} для «{phrase}»"
            );
        }

        // Короткие команды после обрезки глагола
        assert!(matches!(
            parse_pc_command("танки", &cfg),
            Some(PcCommand::LaunchApp { ref label, .. }) if label == "Prime Tanki"
        ));
        assert!(matches!(
            parse_pc_command("браузер", &cfg),
            Some(PcCommand::LaunchApp { ref label, .. }) if label == "Brave"
        ));
        assert_eq!(parse_pc_command("расскажи про танки", &cfg), None);
        assert_eq!(parse_pc_command("что такое майнкрафт", &cfg), None);

        assert_eq!(
            extract_process_name(cfg.apps.iter().find(|a| a.id == "roblox").unwrap()),
            "RobloxPlayerBeta.exe"
        );
        assert_eq!(
            extract_process_name(cfg.apps.iter().find(|a| a.id == "codex").unwrap()),
            "Codex.exe"
        );
        assert_eq!(
            extract_process_name(cfg.apps.iter().find(|a| a.id == "fortnite").unwrap()),
            "FortniteClient-Win64-Shipping.exe"
        );

        let exe_req = crate::commands::pc::build_launch_request_body(
            r"C:\Users\User\AppData\Local\Programs\PrimeTanki\PrimeTankiLauncher.exe",
        );
        assert_eq!(exe_req["path"], "powershell.exe");
        let exe_cmd = exe_req["args"][4].as_str().unwrap();
        assert!(exe_cmd.contains("-WorkingDirectory 'C:\\Users\\User\\AppData\\Local\\Programs\\PrimeTanki'"));
        assert!(exe_cmd.contains("-WindowStyle Normal"));

        let shell_req = crate::commands::pc::build_launch_request_body(r"shell:AppsFolder\OpenAI.Codex_2p2nqsd0c76g0!App");
        assert!(shell_req["args"][4].as_str().unwrap().contains("-FilePath 'explorer.exe'"));

        let uri_req = crate::commands::pc::build_launch_request_body("com.epicgames.launcher://apps/fn?action=launch");
        let uri_cmd = uri_req["args"][4].as_str().unwrap();
        assert!(uri_cmd.contains("Start-Process -FilePath 'com.epicgames.launcher://apps/fn?action=launch'"));
        assert!(!uri_cmd.contains("-WindowStyle"));

        let lnk_req = crate::commands::pc::build_launch_request_body(r"C:\ProgramData\Microsoft\Windows\Start Menu\Programs\Roblox\Roblox Player.lnk");
        assert!(lnk_req["args"][4].as_str().unwrap().contains("-WindowStyle Normal"));
        assert!(matches!(
            parse_pc_command("открой блокнот", &cfg),
            Some(PcCommand::LaunchApp { ref label, .. }) if label == "Блокнот"
        ));
        assert!(matches!(
            parse_pc_command("открой брейв на компе", &cfg),
            Some(PcCommand::LaunchApp { ref label, .. }) if label == "Brave"
        ));
        assert!(matches!(
            parse_pc_command("закрой стим", &cfg),
            Some(PcCommand::KillApp { ref label, ref process_name }) if label == "Steam" && process_name == "steam.exe"
        ));

        // Изоляция команд колонки (НЕ должны перехватываться!)
        for speaker_cmd in [
            "сделай погромче",
            "громкость 50",
            "пауза",
            "дальше",
            "включи музыку",
            "включи хит фм",
            "выключи свет",
            "стоп",
        ] {
            assert_eq!(
                parse_pc_command(speaker_cmd, &cfg),
                None,
                "Команда колонки «{speaker_cmd}» не должна перехватываться как команда ПК"
            );
        }
    }
}
