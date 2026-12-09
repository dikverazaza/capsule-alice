use std::{
    fs::{self, OpenOptions},
    io::Read,
    os::unix::fs::OpenOptionsExt,
    path::Path,
    process::{Command, Stdio},
    sync::atomic::Ordering,
    time::{Duration, Instant},
};

use crate::config::{find_pulse_socket, FIFO_MIC_CONTROL, MIC_STATUS_FILE, WAKE_TRIGGER_FILE};
use crate::hardware::display::{show_screen_overlay, ScreenOverlay};
use crate::hardware::ring::set_ring;
use crate::state::{LAST_MIC_MUTE_TOGGLE, MIC_MUTED};

pub(crate) fn set_hardware_mic_mute(mute: bool) {
    if let Some(sock) = find_pulse_socket() {
        let env_s = format!("unix:{sock}");
        let arg = if mute { "1" } else { "0" };
        let _ = Command::new("pactl")
            .env("PULSE_SERVER", &env_s)
            .args(["set-source-mute", "speex", arg])
            .status();
    }
}

pub(crate) fn apply_mic_mute(mute: bool, _announce: bool) {
    let prev = MIC_MUTED.swap(mute, Ordering::SeqCst);
    let _ = std::fs::write(MIC_STATUS_FILE, if mute { "1\n" } else { "0\n" });
    set_hardware_mic_mute(mute);
    let _ = std::fs::write(WAKE_TRIGGER_FILE, "");

    if mute {
        set_ring("mute");
        if prev != mute {
            show_screen_overlay(ScreenOverlay::Text(['O', 'F', 'F', ' '], false), Duration::from_millis(1800));
        }
    } else {
        set_ring("unmute");
        if prev != mute && _announce {
            show_screen_overlay(ScreenOverlay::Text(['O', 'n', ' ', ' '], false), Duration::from_millis(1600));
        }
    }
}

pub(crate) fn spawn_mic_control_listener() {
    tokio::spawn(async move {
        let _ = std::fs::remove_file(FIFO_MIC_CONTROL);
        let _ = Command::new("mkfifo").arg(FIFO_MIC_CONTROL).status();
        let _ = Command::new("chmod").args(["666", FIFO_MIC_CONTROL]).status();

        loop {
            if let Ok(content) = tokio::fs::read_to_string(FIFO_MIC_CONTROL).await {
                let trimmed = content.trim();
                match trimmed {
                    "mute" | "off" | "1" => {
                        println!("[Mic Control] Получена команда MUTE через FIFO.");
                        apply_mic_mute(true, true);
                    }
                    "unmute" | "on" | "0" => {
                        println!("[Mic Control] Получена команда UNMUTE через FIFO.");
                        apply_mic_mute(false, true);
                    }
                    "toggle" => {
                        let cur = MIC_MUTED.load(Ordering::SeqCst);
                        println!("[Mic Control] Получена команда TOGGLE через FIFO.");
                        apply_mic_mute(!cur, true);
                    }
                    _ => {}
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
}

