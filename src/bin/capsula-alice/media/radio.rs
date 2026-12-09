use serde_json::Value;
use std::{
    process::{Command, Stdio},
    sync::atomic::Ordering,
    time::Duration,
};

use crate::config::{find_pulse_socket, find_yandex_token};
use crate::media::music::{pause_music, send_music_cmd, start_yandex_music};
use crate::protocol::uniproxy_json::UniproxySession;
use crate::state::{
    mark_music_started, now_ms, ActiveRadioInfo, YandexFmStation, YandexRadioCatalog,
    YandexRotorStation, LAST_FM_ID, MUSIC_PLAYING, RADIO_ACTIVE, RADIO_INFO, RADIO_PIDS,
    YANDEX_RADIO_CACHE,
};

pub(crate) fn stop_radio() {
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

pub(crate) fn normalize_radio_name(s: &str) -> String {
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

pub(crate) fn ru_to_latin_token(tok: &str) -> String {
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

pub(crate) fn to_phonetic_latin(s: &str) -> String {
    normalize_radio_name(s)
        .split_whitespace()
        .map(ru_to_latin_token)
        .filter(|t| !t.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

pub(crate) fn yandex_fm_alias_id(norm_query: &str) -> Option<&'static str> {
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

pub(crate) fn radio_name_score(query: &str, title: &str) -> i32 {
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

pub(crate) fn score_fm_station(query: &str, station: &YandexFmStation) -> i32 {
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

pub(crate) fn yandex_api_client() -> Option<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .user_agent("Yandex-Music-API")
        .build()
        .ok()
}

pub(crate) async fn ensure_yandex_radio_catalog(token: &str) -> YandexRadioCatalog {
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

pub(crate) async fn warm_yandex_radio_catalog(token: &str) {
    let _ = ensure_yandex_radio_catalog(token).await;
}

pub(crate) async fn fetch_yandex_fm_stream_url(token: &str, radio_id: &str, fallback: Option<&str>) -> Option<String> {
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

pub(crate) fn find_best_fm_match<'a>(fm: &'a [YandexFmStation], query: &str) -> Option<(i32, &'a YandexFmStation)> {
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

pub(crate) fn match_rotor_station<'a>(rotor: &'a [YandexRotorStation], query: &str) -> Option<(i32, &'a YandexRotorStation)> {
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

pub(crate) fn start_radio_stream(radio_id: Option<&str>, title: &str, stream: &str) -> bool {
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
pub(crate) enum RadioStartOutcome {
    Fm { title: String, reply: Option<String> },
    Rotor { title: String },
    External { title: String },
    NotFound,
}

pub(crate) async fn resolve_radio_browser_fallback(name: &str) -> Option<(String, String)> {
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

pub(crate) async fn start_yandex_fm_by_id(token: &str, catalog: &YandexRadioCatalog, radio_id: &str, reply: Option<String>) -> RadioStartOutcome {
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

pub(crate) async fn play_named_radio_yandex(query: &str, uniproxy: &UniproxySession) -> RadioStartOutcome {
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

pub(crate) async fn play_default_yandex_radio(uniproxy: &UniproxySession) -> RadioStartOutcome {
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

pub(crate) async fn step_radio_station(delta: isize, uniproxy: &UniproxySession) -> Option<String> {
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


pub(crate) fn is_strong_fm_candidate(catalog: &YandexRadioCatalog, query: &str) -> bool {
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

