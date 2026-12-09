use std::{
    io::Write,
    process::{Command, Stdio},
    sync::atomic::{AtomicU32, Ordering},
    time::Duration,
};

use crate::config::find_pulse_socket;
use crate::state::now_ms;

// ---------------------------------------------------------------------------
// 4. Audio Output (PulseAudio master sink)
// ---------------------------------------------------------------------------
pub(crate) static PLAYBACK_PID: AtomicU32 = AtomicU32::new(0);
/// Момент, когда фоновый pacat реально закончил играть (0 = ещё играет).
pub(crate) static PLAYBACK_DONE_AT_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);


pub(crate) fn speech_still_playing() -> bool {
    PLAYBACK_PID.load(Ordering::SeqCst) > 0
}

pub(crate) fn stop_speech() {
    let pid = PLAYBACK_PID.swap(0, Ordering::SeqCst);
    if pid > 0 {
        unsafe {
            libc::kill(pid as libc::pid_t, libc::SIGKILL);
        }
    }
    PLAYBACK_DONE_AT_MS.store(now_ms(), Ordering::SeqCst);
}

/// Общий стример PCM в pacat. Возвращает Sender — пишем чанки по мере прихода.
/// pacat живёт в отдельном потоке, поэтому главный цикл НЕ блокируется:
/// пока Алиса говорит, мы продолжаем читать микрофон и можем её перебить.
pub(crate) fn spawn_speech_stream(sample_rate: u32) -> Option<std::sync::mpsc::Sender<Vec<u8>>> {
    stop_speech();
    let sock = find_pulse_socket();

    let mut cmd = Command::new("pacat");
    cmd.args([
        "--playback",
        "--device=master",
        &format!("--rate={sample_rate}"),
        "--channels=1",
        "--format=s16le",
        // Низкая задержка: 40 мс буфера вместо дефолтных ~2 с.
        "--latency-msec=40",
    ]);
    if let Some(ref s) = sock {
        cmd.env("PULSE_SERVER", format!("unix:{s}"));
    }
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    let mut child = cmd.spawn().ok()?;
    let pid = child.id();
    PLAYBACK_PID.store(pid, Ordering::SeqCst);
    PLAYBACK_DONE_AT_MS.store(0, Ordering::SeqCst);
    let mut stdin = child.stdin.take()?;

    let (tx, rx) = std::sync::mpsc::channel::<Vec<u8>>();
    std::thread::spawn(move || {
        while let Ok(chunk) = rx.recv() {
            if stdin.write_all(&chunk).is_err() {
                break;
            }
            let _ = stdin.flush();
        }
        drop(stdin);
        let _ = child.wait();
        PLAYBACK_DONE_AT_MS.store(now_ms(), Ordering::SeqCst);
        let _ = PLAYBACK_PID.compare_exchange(pid, 0, Ordering::SeqCst, Ordering::SeqCst);
    });

    println!("[TTS] Потоковое воспроизведение запущено (pacat PID={pid}, latency=40ms)");
    Some(tx)
}

pub(crate) fn pcm_duration(bytes: usize, sample_rate: u32) -> Duration {
    if sample_rate == 0 {
        return Duration::ZERO;
    }
    Duration::from_secs_f32((bytes as f32) / ((sample_rate as f32) * 2.0))
}

