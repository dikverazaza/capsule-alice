use std::{
    fs::File,
    io::Read,
    path::Path,
    sync::atomic::Ordering,
    time::{Duration, Instant},
};
use tokio::{io::AsyncReadExt, sync::mpsc};

use crate::audio::playback::stop_speech;
use crate::audio::pulse::{read_pulse_master_volume, set_volume_level};
use crate::config::INPUT_EVENT_DEV;
use crate::hardware::display::{show_volume_overlay, CURRENT_VOLUME};
use crate::hardware::mic::apply_mic_mute;
use crate::hardware::ring::set_ring;
use crate::state::{LAST_MIC_MUTE_TOGGLE, LAST_VOLUME_TOUCH, MIC_MUTED};

// ---------------------------------------------------------------------------
// 8. Touch & Hardware Button Monitor Task
// ---------------------------------------------------------------------------
// Громкость — целиком прерогатива штатного voice-agent (Маруси):
// она хранит master_volume в /data/voice-agent/device_settings.json и сама
// обрабатывает кнопки Vol+/Vol-. Алиса раньше держала свой счётчик от 50% и
// перетирала настройку Маруси абсолютным значением. Здесь НЕ трогаем громкость.

#[cfg_attr(not(feature = "base"), allow(dead_code))]
pub(crate) fn wrap_angle_delta(mut delta: f32) -> f32 {
    while delta > std::f32::consts::PI {
        delta -= 2.0 * std::f32::consts::PI;
    }
    while delta < -std::f32::consts::PI {
        delta += 2.0 * std::f32::consts::PI;
    }
    delta
}

#[cfg_attr(not(feature = "base"), allow(dead_code))]
#[derive(Default)]
pub(crate) struct TouchRingTracker {
    pressed: bool,
    cur_x: i32,
    cur_y: i32,
    has_x: bool,
    has_y: bool,
    frame_dirty: bool,
    start_xy: Option<(f32, f32)>,
    last_xy: Option<(f32, f32)>,
    max_travel: f32,
    prev_angle: Option<f32>,
    accum_rad: f32,
    pub(crate) drag_steps: u32,
}

#[cfg_attr(not(feature = "base"), allow(dead_code))]
impl TouchRingTracker {
    const CENTER: f32 = 275.0;
    const RING_MIN_RADIUS: f32 = 55.0;
    const MAX_FRAME_JUMP: f32 = 160.0;
    const STEP_RAD: f32 = 0.42;

    pub(crate) fn begin_touch(&mut self) {
        self.pressed = true;
        self.has_x = false;
        self.has_y = false;
        self.frame_dirty = false;
        self.start_xy = None;
        self.last_xy = None;
        self.max_travel = 0.0;
        self.prev_angle = None;
        self.accum_rad = 0.0;
        self.drag_steps = 0;
    }

    pub(crate) fn push_x(&mut self, x: i32) {
        self.cur_x = x;
        self.has_x = true;
        self.frame_dirty = true;
    }

    pub(crate) fn push_y(&mut self, y: i32) {
        self.cur_y = y;
        self.has_y = true;
        self.frame_dirty = true;
    }

    /// Processes a coordinate frame and returns volume step deltas (-1 or +1 per 5% notch).
    pub(crate) fn commit_point(&mut self) -> i32 {
        if !self.pressed || !self.has_x || !self.has_y || !self.frame_dirty {
            self.frame_dirty = false;
            return 0;
        }
        self.frame_dirty = false;
        let x = self.cur_x as f32;
        let y = self.cur_y as f32;
        if let Some((lx, ly)) = self.last_xy {
            let jump = ((x - lx).powi(2) + (y - ly).powi(2)).sqrt();
            if jump > Self::MAX_FRAME_JUMP {
                // Multi-finger / phantom contact teleport: re-anchor without stepping volume.
                self.last_xy = Some((x, y));
                self.prev_angle = None;
                self.accum_rad = 0.0;
                return 0;
            }
        }
        self.last_xy = Some((x, y));
        let (sx, sy) = *self.start_xy.get_or_insert((x, y));
        let travel = ((x - sx).powi(2) + (y - sy).powi(2)).sqrt();
        if travel > self.max_travel {
            self.max_travel = travel;
        }
        let dx = x - Self::CENTER;
        let dy = y - Self::CENTER;
        let radius = (dx * dx + dy * dy).sqrt();
        if radius < Self::RING_MIN_RADIUS {
            self.prev_angle = None;
            return 0;
        }
        let angle = dy.atan2(dx);
        let mut notch_delta = 0;
        if let Some(prev) = self.prev_angle {
            let d = wrap_angle_delta(angle - prev);
            if d.abs() <= 1.2 {
                self.accum_rad += d;
                while self.accum_rad >= Self::STEP_RAD {
                    self.accum_rad -= Self::STEP_RAD;
                    self.drag_steps += 1;
                    notch_delta += 1;
                }
                while self.accum_rad <= -Self::STEP_RAD {
                    self.accum_rad += Self::STEP_RAD;
                    self.drag_steps += 1;
                    notch_delta -= 1;
                }
            }
        }
        self.prev_angle = Some(angle);
        notch_delta
    }

    /// Ends touch and resets tracking state. Returns true if touch stayed inside center tap zone.
    pub(crate) fn end_touch(&mut self) -> bool {
        let was_tap = self.pressed && self.drag_steps == 0 && self.max_travel < Self::RING_MIN_RADIUS;
        self.pressed = false;
        self.frame_dirty = false;
        self.last_xy = None;
        self.prev_angle = None;
        self.accum_rad = 0.0;
        was_tap
    }
}

#[cfg(feature = "base")]
pub(crate) fn read_base_mic_muted() -> Option<bool> {
    use std::os::unix::io::AsRawFd;
    let file = File::open("/dev/input/event1").ok()?;
    let mut sw_bits = [0u8; 8];
    // EVIOCGSW(8) = _IOC(_IOC_READ=2, 'E'=0x45, 0x1b, 8) = 0x8008_451b
    const EVIOCGSW_8: libc::c_ulong = 0x8008_451b;
    let ret = unsafe { libc::ioctl(file.as_raw_fd(), EVIOCGSW_8 as _, sw_bits.as_mut_ptr()) };
    if ret >= 0 {
        // SW_MICROPHONE_INSERT (code 4): hardware reports 1=mic ON, 0=mic MUTED
        let on = (sw_bits[0] & (1 << 4)) != 0;
        Some(!on)
    } else {
        None
    }
}

#[cfg(feature = "base")]
pub(crate) async fn spawn_touch_monitor(_wake_tx: mpsc::Sender<()>) {
    tokio::spawn(async move {
        println!("[Touch] Base Capsule: сенсорная панель {} (круговой свайп=громкость, тап отключён) активна.", INPUT_EVENT_DEV);
        let mut file = match tokio::fs::File::open(INPUT_EVENT_DEV).await {
            Ok(f) => f,
            Err(e) => {
                eprintln!("[Touch] Не удалось открыть {}: {e}", INPUT_EVENT_DEV);
                return;
            }
        };

        let mut buf = [0u8; 24];
        let mut tracker = TouchRingTracker::default();
        while file.read_exact(&mut buf).await.is_ok() {
            let ev_type = u16::from_le_bytes([buf[16], buf[17]]);
            let ev_code = u16::from_le_bytes([buf[18], buf[19]]);
            let ev_val = i32::from_le_bytes([buf[20], buf[21], buf[22], buf[23]]);

            match (ev_type, ev_code) {
                (1, 330) => {
                    if ev_val == 1 {
                        tracker.begin_touch();
                    } else if ev_val == 0 {
                        let _ = tracker.end_touch();
                    }
                }
                (3, 53) => tracker.push_x(ev_val),
                (3, 54) => tracker.push_y(ev_val),
                // hy46xx_ts can emit SYN_MT_REPORT (0,2) with or without SYN_REPORT (0,0);
                // frame_dirty inside commit_point prevents double-processing the same point.
                (0, 0) | (0, 2) => {
                    let steps = tracker.commit_point();
                    if steps != 0 {
                        *LAST_VOLUME_TOUCH.lock().unwrap() = Some(Instant::now());
                        let cur = CURRENT_VOLUME.load(Ordering::SeqCst) as i32;
                        let new_vol = (cur + steps * 5).clamp(0, 100) as u32;
                        if new_vol != cur as u32 {
                            set_volume_level(new_vol);
                            println!("[Touch] Круговой жест громкости: {new_vol}%");
                        }
                    }
                }
                _ => {}
            }
        }
    });

    tokio::spawn(async move {
        println!("[Mic Switch] Base Capsule: мониторинг аппаратного переключателя /dev/input/event1 активен.");
        let mut sw_file = match tokio::fs::File::open("/dev/input/event1").await {
            Ok(f) => f,
            Err(e) => {
                eprintln!("[Mic Switch] Не удалось открыть /dev/input/event1: {e}");
                return;
            }
        };
        let mut buf = [0u8; 24];
        while sw_file.read_exact(&mut buf).await.is_ok() {
            let ev_type = u16::from_le_bytes([buf[16], buf[17]]);
            let ev_code = u16::from_le_bytes([buf[18], buf[19]]);
            let ev_val = i32::from_le_bytes([buf[20], buf[21], buf[22], buf[23]]);
            if ev_type == 5 && ev_code == 4 {
                let mute = ev_val == 0;
                println!("\n[Mic Switch] Аппаратный переключатель микрофона -> {}", if mute { "MUTE" } else { "UNMUTE" });
                apply_mic_mute(mute, true);
            }
        }
    });
}

#[cfg(not(feature = "base"))]
pub(crate) async fn spawn_touch_monitor(wake_tx: mpsc::Sender<()>) {
    tokio::spawn(async move {
        println!("[Touch] Мониторинг сенсорной панели /dev/input/event0 активен.");
        let mut file = match tokio::fs::File::open(INPUT_EVENT_DEV).await {
            Ok(f) => f,
            Err(e) => {
                eprintln!("[Touch] Не удалось открыть {}: {e}", INPUT_EVENT_DEV);
                return;
            }
        };

        let mut buf = [0u8; 24]; // sizeof(struct input_event) on 64-bit Linux
        while file.read_exact(&mut buf).await.is_ok() {
            let ev_type = u16::from_le_bytes([buf[16], buf[17]]);
            let ev_code = u16::from_le_bytes([buf[18], buf[19]]);
            let ev_val = i32::from_le_bytes([buf[20], buf[21], buf[22], buf[23]]);

            if ev_type == 1 && (ev_val == 1 || ev_val == 2) {
                match ev_code {
                    704 | 164 => {
                        if ev_val == 1 {
                            if MIC_MUTED.load(Ordering::SeqCst) {
                                println!("\n[Touch] Кнопка действие нажата при выключенном микрофоне.");
                                set_ring("mute");
                            } else {
                                println!("\n[Touch] Кнопка действие (code={}): пробуждение Алисы!", ev_code);
                                stop_speech();
                                set_ring("listen");
                                let _ = wake_tx.try_send(());
                            }
                        }
                    }
                    248 => {
                        // Кнопка включения/выключения микрофона на верхней панели
                        if ev_val == 1 {
                            let now = Instant::now();
                            // Проверяем, не было ли свайпа регулировки громкости за последние 500мс
                            let is_vol_swipe = LAST_VOLUME_TOUCH.lock().unwrap()
                                .map(|t| now.duration_since(t) < Duration::from_millis(500))
                                .unwrap_or(false);
                            if is_vol_swipe {
                                println!("[Touch] Код 248 проигнорирован (свайп регулировки громкости).");
                                continue;
                            }

                            // Дебаунс 500мс против дребезга касания
                            let mut last_toggle = LAST_MIC_MUTE_TOGGLE.lock().unwrap();
                            if let Some(prev) = *last_toggle {
                                if now.duration_since(prev) < Duration::from_millis(500) {
                                    continue;
                                }
                            }
                            *last_toggle = Some(now);
                            drop(last_toggle);

                            let current = MIC_MUTED.load(Ordering::SeqCst);
                            let new_state = !current;
                            println!("\n[Touch] Кнопка микрофона (code 248): переключение в {}!",
                                if new_state { "MUTE (выключен)" } else { "UNMUTE (включен)" }
                            );
                            apply_mic_mute(new_state, true);
                        }
                    }
                    114 => {
                        // Volume Down
                        *LAST_VOLUME_TOUCH.lock().unwrap() = Some(Instant::now());
                        let new_vol = CURRENT_VOLUME.load(Ordering::SeqCst).saturating_sub(5);
                        set_volume_level(new_vol);
                        println!("[Touch] Кнопка Vol-: {}%", new_vol);
                    }
                    115 => {
                        // Volume Up
                        *LAST_VOLUME_TOUCH.lock().unwrap() = Some(Instant::now());
                        let new_vol = (CURRENT_VOLUME.load(Ordering::SeqCst) + 5).min(100);
                        set_volume_level(new_vol);
                        println!("[Touch] Кнопка Vol+: {}%", new_vol);
                    }
                    _ => {}
                }
            }
        }
    });
}

