use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use rand::RngCore;
use serde_json::{json, Value};
use std::{
    fs,
    path::Path,
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio::{sync::mpsc, time::sleep};
use tokio_tungstenite::{connect_async, tungstenite::Message, WebSocketStream};

use crate::audio::playback::pcm_duration;
use crate::config::{MODEL_ID, SAMPLE_RATE_PLAY, SAMPLE_RATE_REC, UNIPROXY_URL};
use crate::hardware::display::{
    is_smart_home_intent, is_weather_query, record_weather_temp, set_whisper_dim,
};
use crate::hardware::ring::set_ring;
use crate::media::music::build_device_state;
use crate::state::{epoch_secs, is_whisper_tts, next_vins_fallback_reply, now_ms};

// ---------------------------------------------------------------------------
// 6. Uniproxy Client (Independent Sessions for 100% Reliability)
// ---------------------------------------------------------------------------
#[derive(Clone)]
#[derive(Default)]
pub(crate) struct VinsDialogState {
    pub(crate) last_req_id: Option<String>,
    pub(crate) last_session_id: Option<String>,
    pub(crate) last_dialog_id: Option<String>,
    pub(crate) seq_num: u32,
}

pub(crate) type WsStream = WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

#[derive(Clone)]
pub(crate) struct UniproxySession {
    pub(crate) token: String,
    device_uuid: String,
    dialog_state: std::sync::Arc<Mutex<VinsDialogState>>,
    warm_ws: std::sync::Arc<tokio::sync::Mutex<Option<(WsStream, Instant)>>>,
}

pub(crate) struct VinsStreamResult {
    pub(crate) reply: String,
    pub(crate) duration: Duration,
    pub(crate) played_so_far: Duration,
    pub(crate) has_music: bool,
    pub(crate) has_pause: bool,
    pub(crate) track_id: Option<String>,
    pub(crate) allow_followup: bool,
}

impl UniproxySession {
    pub(crate) fn new(token: String) -> Self {
        let device_uuid = get_or_create_device_uuid();
        Self {
            token,
            device_uuid,
            dialog_state: std::sync::Arc::new(Mutex::new(VinsDialogState::default())),
            warm_ws: std::sync::Arc::new(tokio::sync::Mutex::new(None)),
        }
    }

    pub(crate) fn prewarm_ws(&self) {
        let session = self.clone();
        tokio::spawn(async move {
            {
                let slot = session.warm_ws.lock().await;
                if let Some((_, ts)) = slot.as_ref() {
                    if ts.elapsed() < Duration::from_secs(10) {
                        return;
                    }
                }
            }
            if let Ok(ws) = session.connect_and_sync().await {
                let mut slot = session.warm_ws.lock().await;
                if slot
                    .as_ref()
                    .map(|(_, t)| t.elapsed() >= Duration::from_secs(10))
                    .unwrap_or(true)
                {
                    *slot = Some((ws, Instant::now()));
                }
            }
        });
    }

    pub(crate) async fn take_or_connect(&self) -> Result<WsStream> {
        let cached = {
            let mut slot = self.warm_ws.lock().await;
            slot.take().and_then(|(ws, ts)| {
                if ts.elapsed() < Duration::from_secs(12) {
                    Some(ws)
                } else {
                    None
                }
            })
        };
        if let Some(ws) = cached {
            self.prewarm_ws();
            return Ok(ws);
        }
        let ws = self.connect_and_sync().await?;
        self.prewarm_ws();
        Ok(ws)
    }

    pub(crate) async fn connect_and_sync(&self) -> Result<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>> {
        let (mut ws, _) = tokio::time::timeout(
            Duration::from_millis(2500),
            connect_async(UNIPROXY_URL),
        )
        .await
        .map_err(|_| anyhow::anyhow!("Таймаут подключения к Uniproxy (2.5с)"))?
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
                    "auth_token": "51ae06cc-5c8f-48dc-93ae-7214517679e6",
                    "oauth_token": self.token
                }
            }
        });

        ws.send(Message::Text(sync_msg.to_string().into())).await?;
        // Ждём SynchronizeStateResponse: если начать Recognize раньше,
        // сервер отвечает пустыми Result (проверено).
        let sync_deadline = Instant::now() + Duration::from_millis(1500);
        while Instant::now() < sync_deadline {
            let rem = sync_deadline.saturating_duration_since(Instant::now());
            match tokio::time::timeout(rem, ws.next()).await {
                Ok(Some(Ok(Message::Text(_)))) => break,
                Ok(Some(Ok(Message::Ping(_)))) | Ok(Some(Ok(Message::Pong(_)))) => continue,
                Ok(Some(Ok(_))) => continue,
                _ => break,
            }
        }
        Ok(ws)
    }

    pub(crate) async fn recognize_pcm_stream(
        &self,
        audio_chunks: &[Vec<u8>],
    ) -> Result<String> {
        // Opening a socket before the speech is captured can produce empty Result
        // directives even when the same PCM is recognized on a fresh connection.
        let (text, results) = self.recognize_pcm_once(audio_chunks).await?;
        if text.is_empty() && results == 0 {
            eprintln!("[ASR] Повтор на свежем соединении (пусто, директив: {results})...");
            return self.recognize_pcm_once(audio_chunks).await.map(|(text, _)| text);
        }
        Ok(text)
    }

    pub(crate) async fn recognize_pcm_live(
        &self,
        mut audio_rx: mpsc::UnboundedReceiver<Vec<u8>>,
    ) -> Result<(String, usize)> {
        let mut ws = self.take_or_connect().await?;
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
        let (mut ws_sink, mut ws_stream) = ws.split();

        let read_task = tokio::spawn(async move {
            let mut final_text = String::new();
            let mut result_count = 0usize;
            while let Some(msg) = ws_stream.next().await {
                match msg {
                    Ok(Message::Text(txt)) => {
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
                                    break;
                                }
                            }
                            if v.pointer("/streamcontrol/action").and_then(|a| a.as_i64()) == Some(0) {
                                break;
                            }
                        }
                    }
                    Ok(Message::Close(_)) | Err(_) => break,
                    _ => {}
                }
            }
            (final_text, result_count)
        });

        let mut combined_buf = Vec::with_capacity(3200);
        while let Some(chunk) = audio_rx.recv().await {
            combined_buf.extend_from_slice(&chunk);
            if combined_buf.len() >= 3200 {
                let mut packet = Vec::with_capacity(4 + combined_buf.len());
                packet.extend_from_slice(&stream_id.to_be_bytes());
                packet.extend_from_slice(&combined_buf);
                if ws_sink.send(Message::Binary(packet.into())).await.is_err() {
                    read_task.abort();
                    return Err(anyhow::anyhow!("Ошибка отправки аудио в live ASR"));
                }
                combined_buf.clear();
            }
        }

        if !combined_buf.is_empty() {
            let mut packet = Vec::with_capacity(4 + combined_buf.len());
            packet.extend_from_slice(&stream_id.to_be_bytes());
            packet.extend_from_slice(&combined_buf);
            let _ = ws_sink.send(Message::Binary(packet.into())).await;
        }

        let silence = vec![0u8; (SAMPLE_RATE_REC as usize) * 2 * 6 / 100];
        let mut sil_pkt = Vec::with_capacity(4 + silence.len());
        sil_pkt.extend_from_slice(&stream_id.to_be_bytes());
        sil_pkt.extend_from_slice(&silence);
        let _ = ws_sink.send(Message::Binary(sil_pkt.into())).await;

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
        let _ = ws_sink.send(Message::Text(close_req.to_string().into())).await;

        match tokio::time::timeout(Duration::from_millis(2000), read_task).await {
            Ok(Ok((final_text, result_count))) => {
                if final_text.is_empty() {
                    eprintln!("[ASR Live] Пустой результат (Result-директив получено: {result_count})");
                }
                Ok((final_text, result_count))
            }
            Ok(Err(e)) => Err(anyhow::anyhow!("Live ASR read task error: {e}")),
            Err(_) => Err(anyhow::anyhow!("Таймаут ожидания ответа live ASR (2.0с)")),
        }
    }

    pub(crate) async fn recognize_pcm_once(
        &self,
        audio_chunks: &[Vec<u8>],
    ) -> Result<(String, usize)> {
        let mut ws = self.take_or_connect().await?;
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

        // Send brief 80ms trailing silence padding (buffer already ends with tail)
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
        let deadline = Instant::now() + Duration::from_millis(2200);

        while Instant::now() < deadline {
            let wait_dur = if final_text.is_empty() { Duration::from_millis(1000) } else { Duration::from_millis(180) };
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
                                break;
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

    pub(crate) fn build_tts_generate_req(&self, text: &str, msg_id: &str) -> Value {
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
    pub(crate) async fn ask_vins_and_stream(
        &self,
        text: &str,
        audio_tx: Option<std::sync::mpsc::Sender<Vec<u8>>>,
        mut pre_ws: Option<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>>,
        is_followup: bool,
    ) -> Result<VinsStreamResult> {
        let mut ws = match pre_ws.take() {
            Some(w) => w,
            None => self.take_or_connect().await?,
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
        let req_id = uuid_v4();
        let (seq_num, prev_req_id, session_id, dialog_id) = {
            let st = self.dialog_state.lock().unwrap();
            if is_followup {
                (
                    st.seq_num.saturating_add(1).max(1),
                    st.last_req_id.clone(),
                    st.last_session_id.clone(),
                    st.last_dialog_id.clone(),
                )
            } else {
                (1, None, None, None)
            }
        };
        let mut vins_header = serde_json::Map::new();
        vins_header.insert("request_id".to_string(), json!(req_id));
        vins_header.insert("sequence_number".to_string(), json!(seq_num));
        if let Some(prev) = prev_req_id {
            vins_header.insert("prev_req_id".to_string(), json!(prev));
        }
        if let Some(sess) = session_id {
            vins_header.insert("session_id".to_string(), json!(sess));
        }
        if let Some(did) = dialog_id {
            vins_header.insert("dialog_id".to_string(), json!(did));
        }

        let vins_payload = json!({
            "header": Value::Object(vins_header),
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
                Duration::from_millis(100)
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
                            {
                                let mut st = self.dialog_state.lock().unwrap();
                                st.last_req_id = Some(req_id.clone());
                                st.seq_num = seq_num;
                                st.last_session_id = pl
                                    .and_then(|p| p.pointer("/header/session_id"))
                                    .and_then(Value::as_str)
                                    .map(|s| s.to_string());
                                st.last_dialog_id = pl
                                    .and_then(|p| p.pointer("/header/dialog_id"))
                                    .and_then(Value::as_str)
                                    .filter(|s| !s.is_empty())
                                    .map(|s| s.to_string());
                            }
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
                            // Vins иногда отдаёт служебный отказ или заглушку поиска.
                            // Сначала пробуем переформулировать для Vins, затем — бесплатную русскую Википедию.
                            if reply_text.contains("Не придумала") || reply_text.contains("не придумала") {
                                println!("[Vins] Получен служебный отказ, используем запасную фразу.");
                                reply_text = next_vins_fallback_reply().to_string();
                                replaced_reply = true;
                            } else if !has_music
                                && !has_pause
                                && !has_timer_dir
                                && crate::protocol::knowledge::is_vins_refusal_stub(&reply_text)
                            {
                                let mut rescued: Option<String> = None;
                                for cand in crate::protocol::knowledge::normalize_factoid_candidates(text) {
                                    if let Some(ans) = self.ask_vins_text_only(&cand).await {
                                        println!("[Knowledge] Переформулировка Vins «{cand}» дала ответ.");
                                        rescued = Some(ans);
                                        break;
                                    }
                                }
                                if rescued.is_none() {
                                    if let Some(wiki) = crate::protocol::knowledge::query_ru_wikipedia(text).await {
                                        println!("[Knowledge] Ответ найден в ru.wikipedia.org.");
                                        rescued = Some(wiki);
                                    }
                                }
                                if let Some(ans) = rescued {
                                    reply_text = ans;
                                    replaced_reply = true;
                                }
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
                                } else if active_pcm_sid.is_none() && is_pcm_48k && !replaced_reply && !whisper {
                                    if let Some(s) = sid {
                                        auto_speak_sid = Some((s, true));
                                        active_pcm_sid = Some(s);
                                    }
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
    pub(crate) async fn fetch_weather_silent(&self) -> Option<i32> {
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
    pub(crate) async fn resolve_radio_via_alice(&self, query_phrase: &str) -> Option<(Option<String>, Option<String>)> {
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

    pub(crate) async fn ask_vins_text_only(&self, text: &str) -> Option<String> {
        let mut ws = self.take_or_connect().await.ok()?;
        let msg_id = uuid_v4();
        let req_id = uuid_v4();
        let vins_req = json!({
            "event": {
                "header": {
                    "namespace": "Vins",
                    "name": "TextInput",
                    "messageId": msg_id
                },
                "payload": {
                    "header": {
                        "request_id": req_id,
                        "sequence_number": 1
                    },
                    "request": {
                        "voice_session": true,
                        "reset_session": true,
                        "event": {
                            "type": "text_input",
                            "text": text
                        },
                        "additional_options": {
                            "oauth_token": self.token
                        },
                        "device_state": build_device_state()
                    },
                    "application": {
                        "app_id": "ru.yandex.quasar.mini2",
                        "app_version": "1.0",
                        "os_version": "6.0",
                        "platform": "android",
                        "uuid": self.device_uuid,
                        "device_id": self.device_uuid,
                        "lang": "ru-RU",
                        "client_time": iso_now(),
                        "timezone": "Europe/Moscow",
                        "timestamp": format!("{}", epoch_secs())
                    }
                }
            }
        });
        if ws.send(Message::Text(vins_req.to_string().into())).await.is_err() {
            return None;
        }
        let mut answer: Option<String> = None;
        let deadline = Instant::now() + Duration::from_millis(2500);
        while Instant::now() < deadline {
            let rem = deadline.saturating_duration_since(Instant::now());
            match tokio::time::timeout(rem, ws.next()).await {
                Ok(Some(Ok(Message::Text(txt)))) => {
                    if let Ok(v) = serde_json::from_str::<Value>(txt.as_str()) {
                        let dns = v.pointer("/directive/header/namespace").and_then(Value::as_str).unwrap_or("");
                        let dname = v.pointer("/directive/header/name").and_then(Value::as_str).unwrap_or("");
                        if dns == "Vins" && dname == "VinsResponse" {
                            let pl = v.pointer("/directive/payload");
                            let resp = pl.and_then(|p| p.get("response"));
                            let mut txt_out = resp
                                .and_then(|r| r.get("cards"))
                                .and_then(Value::as_array)
                                .and_then(|arr| arr.iter().find_map(|c| c.get("text").and_then(Value::as_str)))
                                .unwrap_or("")
                                .to_string();
                            if txt_out.is_empty() {
                                txt_out = pl
                                    .and_then(|p| p.pointer("/voice_response/output_speech/text"))
                                    .and_then(Value::as_str)
                                    .unwrap_or("")
                                    .to_string();
                            }
                            if !txt_out.is_empty()
                                && !crate::protocol::knowledge::is_vins_refusal_stub(&txt_out)
                                && !txt_out.to_lowercase().contains("не придумала")
                            {
                                answer = Some(txt_out);
                            }
                            break;
                        }
                    }
                }
                Ok(Some(Ok(_))) => continue,
                _ => break,
            }
        }
        let _ = ws.close(None).await;
        answer
    }

    pub(crate) async fn stream_tts_pcm(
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
                None => self.take_or_connect().await?,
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
pub(crate) fn uuid_v4() -> String {
    let mut b = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut b);
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]
    )
}

pub(crate) fn uuid_v4_hex() -> String {
    uuid_v4().replace('-', "")
}

pub(crate) fn get_or_create_device_uuid() -> String {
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

pub(crate) fn iso_now() -> String {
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

