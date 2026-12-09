// ---------------------------------------------------------------------------
// 10. Command Classifier & Execution
// ---------------------------------------------------------------------------
/// Расстояние Левенштейна (для коротких слов, DP посимвольно).
pub(crate) fn levenshtein(a: &str, b: &str) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    let mut cur = vec![0usize; b.len() + 1];
    for i in 1..=a.len() {
        cur[0] = i;
        for j in 1..=b.len() {
            let cost = if a[i - 1] == b[j - 1] { 0 } else { 1 };
            cur[j] = (prev[j] + 1).min(cur[j - 1] + 1).min(prev[j - 1] + cost);
        }
        std::mem::swap(&mut prev, &mut cur);
    }
    prev[b.len()]
}

/// Похоже ли слово на «алиса» с учётом ошибок распознавания.
pub(crate) fn is_wake_like(word: &str) -> bool {
    if matches!(
        word,
        "алиса" | "алису" | "алисе" | "алисой" | "алисочка" | "алисон" | "алис" | "алиска"
    ) {
        return true;
    }
    // Опечатки ASR: «алисса», «алисаа», «аллиса», «алиса́» и т.п.
    let len = word.chars().count();
    if (5..=8).contains(&len) {
        return levenshtein(word, "алиса") <= 1;
    }
    false
}

/// Проверка обращения к Алисе ПО СЛОВАМ (не подстрокой) и только в начале фразы.
/// Раньше `contains("алис")` ловило любое слово с этими буквами — колонка
/// просыпалась на всё подряд.
pub(crate) fn is_alice_wake(text: &str) -> bool {
    let lower = text.to_lowercase().replace('ё', "е");
    lower
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .take(3)
        .any(is_wake_like)
}

/// Распознавание ложных вызовов на «Борис / Бориса / Лариса»
pub(crate) fn is_boris_or_false_wake(text: &str) -> bool {
    let lower = text.to_lowercase().replace('ё', "е");
    let words: Vec<&str> = lower
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .collect();

    if words.is_empty() {
        return false;
    }

    let boris_patterns = [
        "борис", "бориса", "борису", "борисом", "борисе",
        "боря", "боре", "борю", "борей", "борька", "борьки", "борьке", "борьку",
        "боречка", "боренька",
        "барис", "бариса", "барису", "барисом",
        "борисыч", "барисыч", "борисов", "борисова",
        "лариса", "ларису", "ларисе", "ларисой", "лариска", "ларисочка",
        "ириса", "ириска", "барбарис", "барбариса"
    ];

    if words.len() <= 2 {
        for w in &words {
            if boris_patterns.contains(w) {
                return true;
            }
            let len = w.chars().count();
            if (4..=7).contains(&len) {
                if levenshtein(w, "борис") <= 1 || levenshtein(w, "бориса") <= 1 || levenshtein(w, "лариса") <= 1 {
                    return true;
                }
            }
        }
    }

    let first = words[0];
    if boris_patterns.contains(&first) {
        return true;
    }
    let first_len = first.chars().count();
    if (4..=7).contains(&first_len) {
        if levenshtein(first, "борис") <= 1 || levenshtein(first, "бориса") <= 1 || levenshtein(first, "лариса") <= 1 {
            return true;
        }
    }

    false
}

/// Надёжное распознавание команд остановки. ASR часто выдаёт «стоп.»,
/// «стоп!», «алиса стоп», «хватит уже» — старое точное сравнение это
/// пропускало, и фраза уходила в облачный Vins вместо локального stop.
pub(crate) fn is_stop_command(text: &str) -> bool {
    let lower = text.trim().to_lowercase().replace('ё', "е");
    let words: Vec<String> = lower
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(|w| w.to_string())
        .collect();
    if words.is_empty() || words.len() > 4 {
        return false;
    }
    let stop_words = ["стоп", "молчи", "замолчи", "тихо", "отмена", "хватит", "стопить"];
    words.iter().any(|w| {
        if stop_words.contains(&w.as_str()) {
            return true;
        }
        // Опечатки ASR: «стопп», «стоооп», «хва тит» не должны ломать stop.
        let len = w.chars().count();
        (4..=8).contains(&len)
            && stop_words
                .iter()
                .any(|s| levenshtein(w, s) <= 1)
    })
}

/// True for unambiguous local/media control commands so fused "Алиса включи..."
/// still executes even if ASR trimmed the leading wake word.
pub(crate) fn is_explicit_voice_command(cmd: &str) -> bool {
    let lower = cmd.trim().to_lowercase();
    if lower.is_empty() {
        return false;
    }
    if is_stop_command(&lower) {
        return true;
    }
    [
        "включи", "выключи", "поставь", "запусти", "переключи", "останови", "пауза",
        "громче", "тише", "прибавь", "убавь", "громкость",
        "следующ", "предыдущ", "дальше", "лайк", "дизлайк",
        "таймер", "будильник", "напомни", "сколько времени", "который час",
        "погода", "ночник", "подсветк", "блютуз", "bluetooth", "шёпот", "шепот",
        "перезагрузи", "усыпи", "закрой", "компьютер", "комп", "пк",
        "браузер", "брейв", "телемост", "дискорд", "танки", "майнкрафт",
        "роблокс", "антигравити", "кодекс", "стим", "фортнайт", "эпик",
        "телеграм", "квилл", "воркбади",
    ]
    .iter()
    .any(|kw| lower.starts_with(kw) || lower.contains(kw))
}

pub(crate) fn clean_alice_prompt(raw: &str) -> String {
    let lower = raw.trim().to_lowercase().replace('ё', "е");
    // Отбрасываем ведущее wake-слово (и 1-2 случайных фоновых предслова из pre-buffer до «Алисы»).
    let words: Vec<&str> = lower.split_whitespace().collect();
    let wake_pos = words
        .iter()
        .take(3)
        .rposition(|w| {
            let clean: String = w.chars().filter(|c| c.is_alphanumeric()).collect();
            is_wake_like(&clean)
        });
    let start = match wake_pos {
        Some(idx) => {
            let mut next = idx + 1;
            while next < words.len() {
                let clean: String = words[next].chars().filter(|c| c.is_alphanumeric()).collect();
                if is_wake_like(&clean) {
                    next += 1;
                } else {
                    break;
                }
            }
            next
        }
        None => 0,
    };
    words[start..]
        .join(" ")
        .trim_matches(|c: char| c == ',' || c == '.' || c == '?' || c == '!' || c == ' ')
        .to_string()
}
