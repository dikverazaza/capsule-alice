use std::sync::atomic::Ordering;
use crate::state::AUTO_WHISPER;

pub(crate) fn compute_rms(samples: &[i16]) -> f32 {
    if samples.is_empty() {
        return 0.0;
    }
    let sum_sq: f64 = samples.iter().map(|&s| (s as f64) * (s as f64)).sum();
    ((sum_sq / (samples.len() as f64)).sqrt()) as f32
}

// Keyboard clicks and knocks have a much higher peak/RMS ratio than speech.
pub(crate) fn compute_peak(samples: &[i16]) -> f32 {
    samples
        .iter()
        .map(|&s| if s < 0 { -(s as f32) } else { s as f32 })
        .fold(0.0f32, f32::max)
}

pub(crate) fn decode_chunk_samples(chunk: &[u8]) -> Vec<i16> {
    let n = chunk.len() / 2;
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        out.push(i16::from_le_bytes([chunk[i * 2], chunk[i * 2 + 1]]));
    }
    out
}

/// Computes (rms, crest, zero_crossing_rate, first_diff_rms_ratio) for a 16 kHz PCM frame.
pub(crate) fn frame_spectral_features(samples: &[i16]) -> (f32, f32, f32, f32) {
    if samples.len() < 2 {
        return (0.0, 0.0, 0.0, 0.0);
    }
    let rms = compute_rms(samples);
    let crest = compute_peak(samples) / rms.max(1.0);
    let mut zc = 0usize;
    let mut diff_sq = 0.0f64;
    for w in samples.windows(2) {
        if (w[0] >= 0) != (w[1] >= 0) {
            zc += 1;
        }
        let d = (w[1] as f64) - (w[0] as f64);
        diff_sq += d * d;
    }
    let denom = (samples.len() - 1) as f32;
    let zcr = (zc as f32) / denom;
    let diff_rms = ((diff_sq / denom as f64).sqrt()) as f32;
    let diff_ratio = diff_rms / rms.max(1.0);
    (rms, crest, zcr, diff_ratio)
}

/// Estimates pitch periodicity (0.0..1.0) over 100..444 Hz lags (36..160 samples at 16 kHz).
/// Modal speech (even quiet/distant) keeps strong harmonic periodicity, whereas whispered
/// turbulent airflow lacks glottal pulse periodicity.
pub(crate) fn frame_pitch_periodicity(samples: &[i16]) -> f32 {
    let n = samples.len();
    if n < 200 {
        return 0.0;
    }
    let eval_lag = |lag: usize| -> f32 {
        let len = n - lag;
        let (mut num, mut e1, mut e2) = (0.0f64, 0.0f64, 0.0f64);
        for i in 0..len {
            let a = samples[i] as f64;
            let b = samples[i + lag] as f64;
            num += a * b;
            e1 += a * a;
            e2 += b * b;
        }
        let den = (e1 * e2).sqrt();
        if den <= 1.0 { 0.0 } else { (num / den) as f32 }
    };

    let mut best_lag = 36usize;
    let mut best_corr = 0.0f32;
    for lag in (36..=160).step_by(2) {
        let c = eval_lag(lag);
        if c > best_corr {
            best_corr = c;
            best_lag = lag;
        }
    }
    for lag in best_lag.saturating_sub(1)..=(best_lag + 1).min(160) {
        let c = eval_lag(lag);
        if c > best_corr {
            best_corr = c;
        }
    }
    best_corr.clamp(0.0, 1.0)
}

/// Detects short percussive transients (keyboard switches, desk knocks, mouse clicks)
/// whose peak energy is tightly concentrated inside a 2.5 ms subframe rather than spread
/// across speech or continuous breathy whisper.
pub(crate) fn is_impulsive_click(samples: &[i16], crest: f32) -> bool {
    if samples.len() < 160 {
        return false;
    }
    let chunk_len = samples.len() / 8;
    let mut sub_peaks = [0.0f32; 8];
    for (idx, peak_out) in sub_peaks.iter_mut().enumerate() {
        let start = idx * chunk_len;
        let end = ((idx + 1) * chunk_len).min(samples.len());
        *peak_out = compute_peak(&samples[start..end]);
    }
    sub_peaks.sort_by(f32::total_cmp);
    let median = ((sub_peaks[3] + sub_peaks[4]) * 0.5).max(1.0);
    let max_sub = sub_peaks[7];
    // Reject both high-crest clicks (crest >= 4.0, 3.4x) and intense 2-4ms keystrokes surrounded by silence (5x)
    (crest >= 4.0 && max_sub >= median * 3.4) || max_sub >= median.max(60.0) * 5.0
}

pub(crate) fn is_vad_active_frame_with_whisper(
    samples: &[i16],
    noise_floor: f32,
    rms_thresh: f32,
    allow_whisper: bool,
) -> (bool, f32, f32) {
    let (rms, crest, zcr, diff_ratio) = frame_spectral_features(samples);
    if crest >= 5.2 || is_impulsive_click(samples, crest) {
        return (false, rms, crest);
    }
    let normal_speech = rms > rms_thresh;
    let whisper_gate = allow_whisper
        && rms > (noise_floor * 1.12).max(255.0)
        && crest < 4.5
        && zcr >= 0.155
        && diff_ratio >= 0.58;
    (normal_speech || whisper_gate, rms, crest)
}

/// Evaluates a 20 ms frame during listen/followup windows. Allows soft breathy whispers
/// (elevated ZCR and high-frequency energy) even when RMS is below normal speech threshold,
/// while rejecting flat low-frequency room hum, keyboard clicks, and sharp knocks.
pub(crate) fn is_vad_active_frame(samples: &[i16], noise_floor: f32, rms_thresh: f32) -> (bool, f32, f32) {
    is_vad_active_frame_with_whisper(samples, noise_floor, rms_thresh, AUTO_WHISPER.load(Ordering::SeqCst))
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct WhisperDecision {
    pub(crate) is_whisper: bool,
    pub(crate) active_frames: usize,
    pub(crate) rms_p75: f32,
    pub(crate) med_zcr: f32,
    pub(crate) med_diff: f32,
    pub(crate) med_voicing: f32,
}

pub(crate) fn percentile_sorted(sorted: &[f32], num: usize, den: usize) -> f32 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = (sorted.len().saturating_sub(1) * num) / den.max(1);
    sorted[idx.min(sorted.len() - 1)]
}

pub(crate) fn classify_utterance_whisper(chunks: &[Vec<u8>], noise_floor: f32) -> WhisperDecision {
    let min_active_rms = (noise_floor * 1.12).max(255.0);
    let mut rms_vals = Vec::new();
    let mut zcr_vals = Vec::new();
    let mut diff_vals = Vec::new();
    let mut voice_vals = Vec::new();
    let mut breathy_frames = 0usize;

    for chunk in chunks {
        let samples = decode_chunk_samples(chunk);
        if samples.len() < 160 {
            continue;
        }
        let (rms, crest, zcr, diff_ratio) = frame_spectral_features(&samples);
        if rms <= min_active_rms || crest >= 7.5 {
            continue;
        }
        let voicing = frame_pitch_periodicity(&samples);
        rms_vals.push(rms);
        zcr_vals.push(zcr);
        diff_vals.push(diff_ratio);
        voice_vals.push(voicing);
        if zcr >= 0.155 && diff_ratio >= 0.56 && voicing < 0.44 {
            breathy_frames += 1;
        }
    }

    let active_frames = rms_vals.len();
    if active_frames < 5 {
        return WhisperDecision {
            is_whisper: false,
            active_frames,
            rms_p75: 0.0,
            med_zcr: 0.0,
            med_diff: 0.0,
            med_voicing: 0.0,
        };
    }

    rms_vals.sort_by(f32::total_cmp);
    zcr_vals.sort_by(f32::total_cmp);
    diff_vals.sort_by(f32::total_cmp);
    voice_vals.sort_by(f32::total_cmp);

    let rms_p75 = percentile_sorted(&rms_vals, 3, 4);
    let med_zcr = percentile_sorted(&zcr_vals, 1, 2);
    let med_diff = percentile_sorted(&diff_vals, 1, 2);
    let med_voicing = percentile_sorted(&voice_vals, 1, 2);
    let breathy_share = (breathy_frames as f32) / (active_frames as f32);

    // Athena DSP speex mic applies high AGC gain, so close-up whispers reach ~2500..6000 RMS;
    // rely primarily on lack of glottal voicing + high-frequency tilt rather than tight RMS caps.
    let loud_ceiling = (noise_floor * 32.0).max(9500.0);
    let is_modal_voice = med_voicing >= 0.43 && med_zcr < 0.18 && med_diff < 0.62;
    let is_whisper = rms_p75 <= loud_ceiling
        && !is_modal_voice
        && ((med_diff >= 0.54 && med_zcr >= 0.15 && med_voicing < 0.43)
            || (breathy_share >= 0.50 && med_diff >= 0.50 && med_voicing < 0.42));

    WhisperDecision {
        is_whisper,
        active_frames,
        rms_p75,
        med_zcr,
        med_diff,
        med_voicing,
    }
}

