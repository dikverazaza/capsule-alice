use serde_json::Value;
use std::{sync::OnceLock, time::Duration};

static WIKI_CLIENT: OnceLock<Option<reqwest::Client>> = OnceLock::new();

fn wiki_client() -> Option<&'static reqwest::Client> {
    WIKI_CLIENT
        .get_or_init(|| {
            reqwest::Client::builder()
                .user_agent("CapsulaAlice/0.2 (+https://github.com/sawapap/capsule-alice)")
                .timeout(Duration::from_millis(2500))
                .build()
                .ok()
        })
        .as_ref()
}

pub(crate) fn is_vins_refusal_stub(reply: &str) -> bool {
    let low = reply.to_lowercase();
    const PATTERNS: &[&str] = &[
        "тут в двух словах не рассказать",
        "так просто не объяснить",
        "это сложный вопрос",
        "отправить ссылку",
        "отправлю результаты поиска",
        "к сожалению, не получилось ничего найти",
        "по вашему запросу я ничего не нашла",
        "ничего не нашлось",
        "такого навыка больше нет",
        "не знаю, что на это ответить",
        "не смогла найти ответ",
        "быстро не разобраться",
    ];
    PATTERNS.iter().any(|p| low.contains(p))
}

/// Returns up to 2 short factoid candidate queries when a conversational phrasing
/// (e.g. «расскажи про ...», «объясни ... простыми словами») is likely refused by Vins.
pub(crate) fn normalize_factoid_candidates(query: &str) -> Vec<String> {
    let mut q = query.trim().to_lowercase();
    for suffix in [
        "простыми словами",
        "в двух словах",
        "подробнее",
        "пожалуйста",
        "кратко",
    ] {
        q = q.replace(suffix, " ");
    }
    let q = q.split_whitespace().collect::<Vec<_>>().join(" ");
    let q = q.trim_matches(|c: char| matches!(c, '?' | '!' | '.' | ',')).trim();

    for prefix in [
        "расскажи мне про ",
        "расскажи про ",
        "расскажи мне об ",
        "расскажи об ",
        "расскажи обо ",
        "расскажи мне о ",
        "расскажи о ",
        "что ты знаешь про ",
        "что ты знаешь об ",
        "что ты знаешь о ",
    ] {
        if let Some(rest) = q.strip_prefix(prefix) {
            let topic = rest.trim();
            if !topic.is_empty() {
                return vec![format!("кто такой {topic}"), format!("что такое {topic}")];
            }
        }
    }

    for prefix in [
        "объясни мне ",
        "объясни ",
        "как работает ",
        "как устроен ",
        "как устроена ",
        "принцип работы ",
    ] {
        if let Some(rest) = q.strip_prefix(prefix) {
            let topic = rest.trim();
            if !topic.is_empty() {
                return vec![format!("что такое {topic}")];
            }
        }
    }

    Vec::new()
}

/// Strips combining acute stress marks (`\u{0301}`), leading `(...)` parentheticals,
/// and caps length on a sentence boundary for clean Russian TTS.
pub(crate) fn clean_wiki_extract(raw: &str) -> String {
    let no_stress: String = raw.chars().filter(|&c| c != '\u{0301}').collect();
    // Remove leading parenthetical (pronunciation, dates, Latin transcription)
    let mut out = String::with_capacity(no_stress.len());
    let mut depth = 0usize;
    for ch in no_stress.chars() {
        match ch {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            _ if depth == 0 => out.push(ch),
            _ => {}
        }
    }
    let normalized = out
        .replace(" — ", ", ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .replace(" ,", ",")
        .replace(" .", ".");

    let max_chars = 360;
    if normalized.chars().count() <= max_chars {
        return normalized;
    }
    let truncated: String = normalized.chars().take(max_chars).collect();
    if let Some(pos) = truncated.rfind(". ") {
        if pos > 60 {
            return truncated[..=pos].to_string();
        }
    }
    truncated
}

pub(crate) fn is_wiki_hit_relevant(
    query: &str,
    title: &str,
    extract: &str,
    description: Option<&str>,
) -> bool {
    const STOP_WORDS: &[&str] = &[
        "что", "как", "кто", "такой", "такая", "такое", "такие", "расскажи", "объясни",
        "простыми", "словами", "работает", "устроен", "устроена", "почему", "зачем", "когда",
        "меня", "мне", "это", "починить", "сделать", "принцип", "работы", "пожалуйста",
        "кратко", "подробнее", "знаешь",
    ];
    const MEDIA_TERMS: &[&str] = &[
        "фильм", "сериал", "альбом", "песня", "роман", "комедия", "мультфильм", "видеоигра",
    ];

    let q_low = query.to_lowercase();
    if let Some(desc) = description {
        let d_low = desc.to_lowercase();
        if MEDIA_TERMS.iter().any(|m| d_low.contains(m))
            && !MEDIA_TERMS.iter().any(|m| q_low.contains(m))
        {
            return false;
        }
    }

    let content_words: Vec<String> = q_low
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| w.chars().count() >= 4 && !STOP_WORDS.contains(w))
        .map(str::to_string)
        .collect();

    if content_words.is_empty() {
        return false;
    }

    let first_sentence = extract
        .split(". ")
        .next()
        .unwrap_or(extract)
        .to_lowercase();
    let haystack = format!("{} {}", title.to_lowercase(), first_sentence);

    content_words.iter().any(|w| {
        let stem_len = if w.chars().count() >= 6 { 5 } else { 4 };
        let stem: String = w.chars().take(stem_len).collect();
        haystack.contains(&stem)
    })
}

pub(crate) async fn query_ru_wikipedia(query: &str) -> Option<String> {
    let client = wiki_client()?;
    let resp = match client
        .get("https://ru.wikipedia.org/w/api.php")
        .query(&[
            ("action", "query"),
            ("generator", "search"),
            ("gsrlimit", "1"),
            ("prop", "extracts|description"),
            ("exintro", "1"),
            ("explaintext", "1"),
            ("exsentences", "2"),
            ("format", "json"),
            ("formatversion", "2"),
            ("gsrsearch", query),
        ])
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => {
            eprintln!("[Knowledge] Wiki request failed: {e}");
            return None;
        }
    };
    if !resp.status().is_success() {
        eprintln!("[Knowledge] Wiki HTTP {}", resp.status());
        return None;
    }
    let json: Value = resp.json().await.ok()?;
    let page = json.pointer("/query/pages/0")?;
    let title = page.get("title").and_then(Value::as_str).unwrap_or("");
    let extract = page.get("extract").and_then(Value::as_str).unwrap_or("");
    let desc = page.get("description").and_then(Value::as_str);
    if extract.trim().is_empty() || !is_wiki_hit_relevant(query, title, extract, desc) {
        return None;
    }
    let cleaned = clean_wiki_extract(extract);
    if cleaned.is_empty() {
        None
    } else {
        Some(cleaned)
    }
}
