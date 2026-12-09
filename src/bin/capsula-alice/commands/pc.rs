use std::{path::Path, sync::OnceLock, time::Duration};

use capsula_lib::{
    config::{AppConfig, PcApp, CONFIG_PATH},
    deskctl, wol,
};
use reqwest::Method;
use serde_json::{json, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PcPowerAction {
    Shutdown,
    Restart,
    Sleep,
    Hibernate,
}

impl PcPowerAction {
    fn endpoint_action(self) -> &'static str {
        match self {
            Self::Shutdown => "shutdown",
            Self::Restart => "restart",
            Self::Sleep => "sleep",
            Self::Hibernate => "hibernate",
        }
    }

    fn reply_text(self) -> &'static str {
        match self {
            Self::Shutdown => "Выключаю компьютер.",
            Self::Restart => "Перезагружаю компьютер.",
            Self::Sleep => "Перевожу компьютер в спящий режим.",
            Self::Hibernate => "Перевожу компьютер в режим гибернации.",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PcCommand {
    Wake,
    Power(PcPowerAction),
    LaunchApp { label: String, path: String },
    KillApp { label: String, process_name: String },
}

fn pc_http_client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(4))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new())
    })
}

pub(crate) fn load_pc_config() -> AppConfig {
    let path = Path::new(CONFIG_PATH);
    if !path.exists() {
        return AppConfig::default();
    }
    match std::fs::read(path) {
        Ok(raw) => match serde_json::from_slice::<AppConfig>(&raw) {
            Ok(mut cfg) => {
                let _ = cfg.validate();
                cfg
            }
            Err(e) => {
                eprintln!("[PC] Ошибка разбора {CONFIG_PATH}: {e}; используются значения по умолчанию.");
                AppConfig::default()
            }
        },
        Err(e) => {
            eprintln!("[PC] Не удалось прочитать {CONFIG_PATH}: {e}; используются значения по умолчанию.");
            AppConfig::default()
        }
    }
}

fn normalize_text(text: &str) -> String {
    text.trim().to_lowercase().replace('ё', "е")
}

fn tokenize(norm: &str) -> Vec<&str> {
    norm.split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .collect()
}

fn has_pc_target(words: &[&str]) -> bool {
    words.iter().any(|w| {
        matches!(
            *w,
            "компьютер"
                | "компьютера"
                | "компьютере"
                | "компьютеру"
                | "компьютером"
                | "комп"
                | "компа"
                | "компе"
                | "компу"
                | "компом"
                | "пк"
                | "ноутбук"
                | "ноутбука"
                | "ноутбуке"
                | "ноутбуку"
                | "ноут"
                | "ноута"
                | "ноуте"
        )
    })
}

fn has_any_word(words: &[&str], candidates: &[&str]) -> bool {
    words.iter().any(|w| candidates.contains(w))
}

fn has_any_prefix(words: &[&str], prefixes: &[&str]) -> bool {
    words
        .iter()
        .any(|w| prefixes.iter().any(|p| w.starts_with(p)))
}

fn has_sound_or_media_noun(words: &[&str]) -> bool {
    has_any_prefix(
        words,
        &["звук", "громк", "музык", "трек", "песн", "аудио", "видео", "ролик"],
    )
}

fn matches_voice_phrase(norm: &str, cfg: &AppConfig) -> bool {
    cfg.voice_phrases.iter().any(|phrase| {
        let p = normalize_text(phrase);
        !p.is_empty() && (norm == p || norm.contains(&p))
    })
}

fn app_aliases(app: &PcApp) -> Vec<String> {
    let mut aliases = Vec::new();
    let id_norm = normalize_text(&app.id);
    if !id_norm.is_empty() {
        aliases.push(id_norm.clone());
    }
    let label_norm = normalize_text(&app.label);
    if !label_norm.is_empty() {
        aliases.push(label_norm);
    }

    let extra: &[&str] = match id_norm.as_str() {
        "brave" => &["брейв", "брэйв", "браузер"],
        "telemost" => &["телемост", "теле мост", "яндекс телемост"],
        "discord" => &["дискорд", "дискорд феникс", "феникс", "дс"],
        "tanks" => &["танки", "танк", "танки онлайн", "танчики", "прайм танки", "prime tanki", "primetanki"],
        "minecraft" => &["майнкрафт", "майн", "майнкрафт лаунчер", "призм"],
        "roblox" => &["роблокс", "роблакс"],
        "antigravity" => &["антигравити", "анти гравити", "антигравитация"],
        "codex" => &["кодекс", "кодекса"],
        "steam" => &["стим"],
        "fortnite" => &["фортнайт", "форт", "форточку", "форточка"],
        "epic" => &["эпик геймс", "эпикгеймс", "эпик", "епик", "epic games"],
        "telegram" | "quill" => &["телеграм", "телеграмм", "телега", "телегу", "квилл", "квил", "quill"],
        "workbuddy" => &["воркбади", "ворк бади", "воркбадди", "ворк бадди"],
        "notepad" => &["блокнот"],
        _ => &[],
    };
    for a in extra {
        aliases.push((*a).to_string());
    }
    aliases
}

fn match_pc_app<'a>(words: &[&str], norm: &str, apps: &'a [PcApp]) -> Option<&'a PcApp> {
    for app in apps {
        for alias in app_aliases(app) {
            if alias.contains(' ') {
                if norm.contains(&alias) {
                    return Some(app);
                }
            } else if words.iter().any(|w| *w == alias) {
                return Some(app);
            }
        }
    }
    None
}

pub(crate) fn extract_process_name(app: &PcApp) -> String {
    let trimmed = app.path.trim();
    if trimmed.to_ascii_lowercase().ends_with(".exe") {
        if let Some(name) = trimmed.rsplit(['\\', '/']).next() {
            if !name.is_empty() {
                return name.to_string();
            }
        }
    }
    match app.id.to_ascii_lowercase().as_str() {
        "roblox" => "RobloxPlayerBeta.exe".to_string(),
        "codex" => "Codex.exe".to_string(),
        "fortnite" => "FortniteClient-Win64-Shipping.exe".to_string(),
        "minecraft" => "elyprismlauncher.exe".to_string(),
        _ => format!("{}.exe", app.id),
    }
}

pub(crate) fn parse_pc_command(cmd: &str, cfg: &AppConfig) -> Option<PcCommand> {
    let norm = normalize_text(cmd);
    if norm.is_empty() {
        return None;
    }
    let words = tokenize(&norm);
    if words.is_empty() {
        return None;
    }

    let pc_target = has_pc_target(&words);
    let sound_or_media = has_sound_or_media_noun(&words);

    // 1. Питание ПК (требует явного упоминания ПК)
    if pc_target {
        if has_any_word(&words, &["перезагрузи", "перезагрузить", "ребут", "ребутни", "перезапусти", "рестарт"]) {
            return Some(PcCommand::Power(PcPowerAction::Restart));
        }
        if has_any_prefix(&words, &["гибернац"]) {
            return Some(PcCommand::Power(PcPowerAction::Hibernate));
        }
        if has_any_word(&words, &["усыпи", "усыпить", "сон", "спящий", "спящем", "спать", "усни"]) {
            return Some(PcCommand::Power(PcPowerAction::Sleep));
        }
        if !sound_or_media
            && has_any_word(&words, &["выключи", "выключить", "отключи", "отключить", "потуши", "выруби"])
        {
            return Some(PcCommand::Power(PcPowerAction::Shutdown));
        }
    }

    // 2. Включение ПК (WOL)
    if !sound_or_media
        && (matches_voice_phrase(&norm, cfg)
            || (pc_target
                && has_any_word(
                    &words,
                    &["включи", "включить", "разбуди", "разбудить", "запусти", "запустить", "пробуди", "подними", "вруби"],
                )))
    {
        return Some(PcCommand::Wake);
    }

    // 3. Запуск / закрытие приложений на ПК
    if let Some(app) = match_pc_app(&words, &norm, &cfg.apps) {
        if has_any_word(&words, &["закрой", "закрыть", "заверши", "убей", "выключи", "отключи"]) {
            return Some(PcCommand::KillApp {
                label: app.label.clone(),
                process_name: extract_process_name(app),
            });
        }
        if !sound_or_media
            && (has_any_word(&words, &["запусти", "запустить", "открой", "открыть", "включи", "включить"])
                || (words.len() <= 2
                    && !has_any_word(
                        &words,
                        &["кто", "что", "как", "где", "почему", "зачем", "сколько", "расскажи", "объясни", "чей", "чьи"],
                    )))
        {
            return Some(PcCommand::LaunchApp {
                label: app.label.clone(),
                path: app.path.clone(),
            });
        }
    }

    None
}

async fn is_pc_online(cfg: &AppConfig) -> bool {
    if cfg.deskctl_url.trim().is_empty() {
        return false;
    }
    let url = format!("{}/api/status", cfg.deskctl_url.trim_end_matches('/'));
    let mut req = pc_http_client()
        .get(url)
        .timeout(Duration::from_millis(700));
    if !cfg.deskctl_api_key.is_empty() {
        req = req.bearer_auth(&cfg.deskctl_api_key);
    }
    match req.send().await {
        Ok(resp) => resp.status().is_success(),
        Err(_) => false,
    }
}

fn friendly_deskctl_error(err: &anyhow::Error) -> String {
    let msg = err.to_string();
    if msg.contains("HTTP 401") || msg.contains("HTTP 403") {
        "Нет доступа к Deskctl на компьютере. Проверьте ключ или список разрешённых адресов.".into()
    } else if msg.contains("Не удалось подключиться к Deskctl") {
        "Компьютер сейчас не отвечает. Возможно, он выключен или Deskctl Bridge не запущен.".into()
    } else {
        "Не удалось выполнить команду на компьютере.".into()
    }
}

pub(crate) fn build_launch_request_body(path: &str) -> Value {
    let trimmed = path.trim();
    let escaped = trimmed.replace('\'', "''");
    let lower = trimmed.to_ascii_lowercase();

    let ps_cmd = if lower.starts_with("shell:") {
        format!("Start-Process -FilePath 'explorer.exe' -ArgumentList '{escaped}'")
    } else if trimmed.contains("://") {
        format!("Start-Process -FilePath '{escaped}'")
    } else if lower.ends_with(".exe") {
        if let Some(pos) = trimmed.rfind(['\\', '/']) {
            let dir = trimmed[..pos].replace('\'', "''");
            format!("Start-Process -FilePath '{escaped}' -WorkingDirectory '{dir}' -WindowStyle Normal")
        } else {
            format!("Start-Process -FilePath '{escaped}' -WindowStyle Normal")
        }
    } else {
        format!("Start-Process -FilePath '{escaped}' -WindowStyle Normal")
    };

    json!({
        "path": "powershell.exe",
        "args": ["-NoProfile", "-WindowStyle", "Hidden", "-Command", ps_cmd]
    })
}

pub(crate) async fn handle_pc_command(cmd: &str) -> Option<String> {
    let cfg = load_pc_config();
    let action = parse_pc_command(cmd, &cfg)?;
    println!("[PC] Распознана команда ПК: {action:?}");

    let client = pc_http_client();
    let reply = match action {
        PcCommand::Wake => {
            if is_pc_online(&cfg).await {
                "Компьютер уже включён.".to_string()
            } else {
                match wol::send_wake(&cfg) {
                    Ok(()) => {
                        println!("[PC] Отправлен WOL magic packet на {} ({}:{})", cfg.mac, cfg.broadcast, cfg.port);
                        "Отправляю сигнал на включение компьютера.".to_string()
                    }
                    Err(e) => {
                        eprintln!("[PC] Ошибка WOL: {e}");
                        format!("Не удалось отправить сигнал включения: {e}")
                    }
                }
            }
        }
        PcCommand::Power(power) => {
            let path = format!("/api/pw/{}", power.endpoint_action());
            match deskctl::request(client, &cfg, Method::POST, &path, None).await {
                Ok(_) => power.reply_text().to_string(),
                Err(e) => {
                    eprintln!("[PC] Ошибка питания ({path}): {e}");
                    friendly_deskctl_error(&e)
                }
            }
        }
        PcCommand::LaunchApp { label, path } => {
            if path.trim().is_empty() {
                format!("Для приложения {label} не указан путь в настройках компьютера.")
            } else {
                let body = build_launch_request_body(&path);
                match deskctl::request(client, &cfg, Method::POST, "/api/processes/launch", Some(body)).await {
                    Ok(_) => format!("Запускаю {label} на компьютере."),
                    Err(e) => {
                        eprintln!("[PC] Ошибка запуска {label}: {e}");
                        friendly_deskctl_error(&e)
                    }
                }
            }
        }
        PcCommand::KillApp { label, process_name } => {
            kill_app_with_case_fallback(client, &cfg, &label, &process_name).await
        }
    };

    Some(reply)
}

async fn kill_app_with_case_fallback(
    client: &reqwest::Client,
    cfg: &AppConfig,
    label: &str,
    process_name: &str,
) -> String {
    let body = json!({ "name": process_name });
    match deskctl::request(client, cfg, Method::POST, "/api/processes/kill", Some(body)).await {
        Ok(_) => return format!("Закрываю {label} на компьютере."),
        Err(e) => {
            let msg = e.to_string();
            if !msg.contains("HTTP 404") {
                eprintln!("[PC] Ошибка закрытия {label}: {e}");
                return friendly_deskctl_error(&e);
            }
        }
    }

    // Deskctl Bridge compares process.name() == name case-sensitively; retry with exact name from /api/processes.
    if let Ok(Value::Array(procs)) = deskctl::request(client, cfg, Method::GET, "/api/processes", None).await {
        let exact_name = procs
            .iter()
            .filter_map(|p| p.get("name").and_then(Value::as_str))
            .find(|n| {
                n.eq_ignore_ascii_case(process_name)
                    || (process_name.eq_ignore_ascii_case("Codex.exe") && n.eq_ignore_ascii_case("ChatGPT.exe"))
            });
        if let Some(exact_name) = exact_name {
            let body = json!({ "name": exact_name });
            match deskctl::request(client, cfg, Method::POST, "/api/processes/kill", Some(body)).await {
                Ok(_) => return format!("Закрываю {label} на компьютере."),
                Err(e) => {
                    eprintln!("[PC] Ошибка закрытия {label} ({exact_name}): {e}");
                    return friendly_deskctl_error(&e);
                }
            }
        }
    }

    format!("{label} сейчас не запущен на компьютере.")
}
