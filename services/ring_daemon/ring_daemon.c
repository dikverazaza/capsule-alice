#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <sys/file.h>
#include <stdint.h>
#include <math.h>
#include <signal.h>
#include <time.h>
#include <errno.h>
#include <poll.h>

#define RING_WRITE 0x40107a01
#define NUM_LEDS 12
#define RING_CHANNELS (NUM_LEDS * 3)
#define FIFO_PATH "/tmp/ring.fifo"
#define NIGHT_STATE_PATH "/tmp/ring_night_state.json"

struct frame_req {
    uint32_t start;
    uint32_t count;
    uint8_t *data;
};

#ifdef BASE_CAPSULE
struct led_ctrl_data {
    uint32_t trigger;
    uint32_t delayed_trigger_ms;
    uint32_t brightness;
    uint32_t delay_on;
    uint32_t delay_off;
} __attribute__((packed));

#define LEDS_MULTI_CTRL_IOCTL_MULTI_SET \
    _IOW('z', 0x01, struct led_ctrl_data *)
#define LEDS_MULTI_CTRL_IOCTL_GET_LED_NUMBER \
    _IOR('z', 0x02, int)

static int g_base_nleds = 39;
static struct led_ctrl_data g_base_buf[256];
#endif

static int g_ring_fd = -1;
static volatile sig_atomic_t g_running = 1;

static void log_ring_to(const char *path, const char *line) {
    int fd = open(path, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (fd < 0) return;
    char buf[256];
    int n = snprintf(buf, sizeof(buf), "%ld %s\n", (long)time(NULL), line);
    if (n > 0) {
        if (n >= (int)sizeof(buf)) n = (int)sizeof(buf) - 1;
        ssize_t ignored = write(fd, buf, (size_t)n);
        (void)ignored;
    }
    close(fd);
}

static void log_ring_command(const char *line) {
    log_ring_to("/tmp/ring_commands.log", line);
}

static void log_ring_watchdog(const char *line) {
    log_ring_to("/tmp/ring_watchdog.log", line);
}

static void set_ring_frame(uint8_t *buf, uint8_t top_r, uint8_t top_g, uint8_t top_b) {
    if (g_ring_fd < 0) return;
#ifdef BASE_CAPSULE
    int n = (g_base_nleds > 0 && g_base_nleds <= 256) ? g_base_nleds : 39;
    memset(g_base_buf, 0, (size_t)n * sizeof(struct led_ctrl_data));
    for (int i = 0; i < n; i++) {
        g_base_buf[i].trigger = 1; // TRIG_DEF_ON
    }
    if (n >= 3) {
        g_base_buf[0].brightness = top_r;
        g_base_buf[1].brightness = top_g;
        g_base_buf[2].brightness = top_b;
    }
    for (int p = 0; p < NUM_LEDS; p++) {
        int base = 3 + 3 * p;
        if (base + 2 >= n) break;
        g_base_buf[base + 0].brightness = buf[p * 3 + 0]; // G
        g_base_buf[base + 1].brightness = buf[p * 3 + 1]; // R
        g_base_buf[base + 2].brightness = buf[p * 3 + 2]; // B
    }
    if (ioctl(g_ring_fd, (unsigned long)LEDS_MULTI_CTRL_IOCTL_MULTI_SET, g_base_buf) != 0) {
        ioctl(g_ring_fd, (unsigned long)_IOW('z', 0x01, struct led_ctrl_data), g_base_buf);
    }
#else
    (void)top_r; (void)top_g; (void)top_b;
    struct frame_req req = {
        .start = 0,
        .count = RING_CHANNELS,
        .data = buf
    };
    ioctl(g_ring_fd, RING_WRITE, &req);
#endif
}

void set_ring(uint8_t *buf) {
    set_ring_frame(buf, 0, 0, 0);
}

void clear_ring(void) {
    uint8_t buf[RING_CHANNELS];
    memset(buf, 0, sizeof(buf));
    set_ring_frame(buf, 0, 0, 0);
}

void sig_handler(int sig) {
    (void)sig;
    g_running = 0;
}

enum RingState {
    RING_OFF = 0,
    RING_WAKE,
    RING_LISTEN,
    RING_THINK,
    RING_SPEAK,
    RING_MUSIC,
    RING_MUTE,
    RING_NIGHT,
    RING_VOLUME,
    RING_WEATHER,
    RING_ALERT
};

static int ring_state_timeout_sec(enum RingState s) {
    switch (s) {
        case RING_WAKE:    return 3;    // мигновенный отклик на wake word
        case RING_LISTEN:  return 25;   // 5 с ожидания начала + до 15 с речи + запас
        case RING_THINK:   return 25;   // Vins до 9 с + TTS до 15 с
        case RING_SPEAK:   return 30;   // длинная реплика, но не вечно
        case RING_MUSIC:   return 120;  // музыка может играть долго, но сработает предохранитель
        case RING_ALERT:   return 70;   // будильник гасится через 60 с
        case RING_VOLUME:  return 4;    // собственный g_volume_until = 2 с
        case RING_WEATHER: return 10;   // собственный g_weather_until = 8 с
        default:           return 0;    // OFF/NIGHT/MUTE — штатные постоянные состояния
    }
}

static int g_volume_level = 35;
static time_t g_volume_until = 0;
static int g_weather_temp = 0;
static time_t g_weather_until = 0;

enum NightMode {
    NIGHT_STATIC = 0,
    NIGHT_BREATHING,
    NIGHT_GRADIENT,
    NIGHT_FIREPLACE,
    NIGHT_AURORA,
    NIGHT_OCEAN,
    NIGHT_COMET,
    NIGHT_SPARKLE,
    NIGHT_SUNRISE
};

struct NightModeAlias {
    const char *alias;
    const char *canonical;
    enum NightMode mode;
};

static const struct NightModeAlias k_night_modes[] = {
    { "static",    "static",    NIGHT_STATIC },
    { "breathing", "breathing", NIGHT_BREATHING },
    { "gradient",  "gradient",  NIGHT_GRADIENT },
    { "rainbow",   "gradient",  NIGHT_GRADIENT },
    { "fireplace", "fireplace", NIGHT_FIREPLACE },
    { "candle",    "fireplace", NIGHT_FIREPLACE },
    { "fire",      "fireplace", NIGHT_FIREPLACE },
    { "aurora",    "aurora",    NIGHT_AURORA },
    { "ocean",     "ocean",     NIGHT_OCEAN },
    { "comet",     "comet",     NIGHT_COMET },
    { "sparkle",   "sparkle",   NIGHT_SPARKLE },
    { "stars",     "sparkle",   NIGHT_SPARKLE },
    { "sunrise",   "sunrise",   NIGHT_SUNRISE },
};

// Top ring nightlight state (Driver byte order: G, R, B)
static int g_night_active = 0;
static uint8_t g_night_r = 255;
static uint8_t g_night_g = 150;
static uint8_t g_night_b = 30;
static float g_night_brightness = 0.7f;
static float g_night_speed = 1.0f;
static enum NightMode g_night_mode = NIGHT_STATIC;
static time_t g_night_timer_until = 0;
static time_t g_pause_until = 0;
static int g_mic_muted = 0;
static int g_music_active = 0;

static float clampf(float v, float lo, float hi) {
    return (v < lo) ? lo : ((v > hi) ? hi : v);
}

static int clamp_u8(int v) {
    return (v < 0) ? 0 : ((v > 255) ? 255 : v);
}

static const char *night_mode_name(enum NightMode mode) {
    size_t n = sizeof(k_night_modes) / sizeof(k_night_modes[0]);
    for (size_t i = 0; i < n; i++) {
        if (k_night_modes[i].mode == mode) {
            return k_night_modes[i].canonical;
        }
    }
    return "static";
}

static int parse_night_mode(const char *s, enum NightMode *out_mode) {
    size_t n = sizeof(k_night_modes) / sizeof(k_night_modes[0]);
    for (size_t i = 0; i < n; i++) {
        if (strcmp(s, k_night_modes[i].alias) == 0) {
            *out_mode = k_night_modes[i].mode;
            return 1;
        }
    }
    return 0;
}

static int night_mode_uses_tint(enum NightMode mode) {
    return mode == NIGHT_STATIC || mode == NIGHT_BREATHING
        || mode == NIGHT_COMET || mode == NIGHT_SPARKLE;
}

static void publish_night_state(void) {
    char tmp_path[128];
    snprintf(tmp_path, sizeof(tmp_path), "%s.tmp", NIGHT_STATE_PATH);
    int fd = open(tmp_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return;

    long rem = 0;
    if (g_night_active && g_night_timer_until > 0) {
        long diff = (long)(g_night_timer_until - time(NULL));
        rem = (diff > 0) ? diff : 0;
    }
    int br_pct = (int)(g_night_brightness * 100.0f + 0.5f);
    int sp_pct = (int)(g_night_speed * 100.0f + 0.5f);

    char json[256];
    int n = snprintf(
        json, sizeof(json),
        "{\"active\":%s,\"mode\":\"%s\",\"r\":%u,\"g\":%u,\"b\":%u,"
        "\"brightness\":%d,\"speed\":%d,\"timer_rem\":%ld}\n",
        g_night_active ? "true" : "false",
        night_mode_name(g_night_mode),
        (unsigned)g_night_r, (unsigned)g_night_g, (unsigned)g_night_b,
        br_pct, sp_pct, rem
    );
    if (n > 0) {
        if (n >= (int)sizeof(json)) n = (int)sizeof(json) - 1;
        ssize_t ignored = write(fd, json, (size_t)n);
        (void)ignored;
    }
    close(fd);
    rename(tmp_path, NIGHT_STATE_PATH);
}

static enum RingState ring_fallback_state(void) {
    if (g_mic_muted) return RING_MUTE;
    if (g_music_active) return g_night_active ? RING_NIGHT : RING_MUSIC;
    if (g_night_active) return RING_NIGHT;
    return RING_OFF;
}

static void write_rgb_led(uint8_t *ring_buf, int idx, float r, float g, float b, float scale) {
    float sr = clampf(r * scale, 0.0f, 255.0f);
    float sg = clampf(g * scale, 0.0f, 255.0f);
    float sb = clampf(b * scale, 0.0f, 255.0f);
    ring_buf[idx * 3 + 0] = (uint8_t)(sg + 0.5f); // G
    ring_buf[idx * 3 + 1] = (uint8_t)(sr + 0.5f); // R
    ring_buf[idx * 3 + 2] = (uint8_t)(sb + 0.5f); // B
}

static void hsv_to_rgb(float hue, float *out_r, float *out_g, float *out_b) {
    float h = fmodf(hue, 1.0f);
    if (h < 0.0f) h += 1.0f;
    float h6 = h * 6.0f;
    int hi = (int)h6 % 6;
    float f = h6 - (float)hi;
    float q = 1.0f - f;
    switch (hi) {
        case 0: *out_r = 1.0f; *out_g = f;    *out_b = 0.0f; break;
        case 1: *out_r = q;    *out_g = 1.0f; *out_b = 0.0f; break;
        case 2: *out_r = 0.0f; *out_g = 1.0f; *out_b = f;    break;
        case 3: *out_r = 0.0f; *out_g = q;    *out_b = 1.0f; break;
        case 4: *out_r = f;    *out_g = 0.0f; *out_b = 1.0f; break;
        default:*out_r = 1.0f; *out_g = 0.0f; *out_b = q;    break;
    }
}

static float circular_led_dist(int idx, float head_pos) {
    float d = fabsf((float)idx - head_pos);
    float wrap = (float)NUM_LEDS - d;
    return (wrap < d) ? wrap : d;
}

#ifdef BASE_CAPSULE
// Brightness schedule from ryysel/capsula-led: 100% day, 70% evening, 30% night
static int clock_schedule_pct(int hour) {
    if (hour >= 8 && hour < 20) return 100;
    if (hour >= 20 && hour < 23) return 70;
    return 30;
}

// Render capsula-led clock onto Base Capsule ring (ONLY called in silent RING_OFF state)
static void render_base_clock_frame(void) {
    time_t now = time(NULL);
    struct tm tm;
    localtime_r(&now, &tm);
    int hour = tm.tm_hour % 12;
    int minutes = tm.tm_min;
    int fill_full = minutes / 5;
    int fill_frac = minutes % 5;
    // Physical ring: pixel 0 is 9 o'clock, index grows clockwise -> 12 o'clock is pixel 3
    int hour_ring = (hour + 3) % NUM_LEDS;
    int pct = clock_schedule_pct(tm.tm_hour);

    uint8_t clock_buf[RING_CHANNELS];
    memset(clock_buf, 0, sizeof(clock_buf));
    const int max_level = 140;
    for (int pos = 0; pos < NUM_LEDS; pos++) {
        int ring = (pos + 3) % NUM_LEDS;
        int level = 0;
        if (pos < fill_full) {
            level = max_level;
        } else if (pos == fill_full) {
            level = (fill_frac * max_level) / 5;
        }
        if (level > 0) {
            double t = pos / 11.0;
            int r = 0;
            int g = (int)(200.0 - 140.0 * t);
            int b = (int)(170.0 + 50.0 * t);
            r = r * level / max_level * pct / 100;
            g = g * level / max_level * pct / 100;
            b = b * level / max_level * pct / 100;
            clock_buf[ring * 3 + 0] = (uint8_t)clamp_u8(g);
            clock_buf[ring * 3 + 1] = (uint8_t)clamp_u8(r);
            clock_buf[ring * 3 + 2] = (uint8_t)clamp_u8(b);
        }
    }
    // Hour marker: warm amber on top of minute fill
    clock_buf[hour_ring * 3 + 0] = (uint8_t)clamp_u8(110 * pct / 100);
    clock_buf[hour_ring * 3 + 1] = (uint8_t)clamp_u8(255 * pct / 100);
    clock_buf[hour_ring * 3 + 2] = 0;

    // Top LED: AM cool blue, PM warm amber
    uint8_t top_r = (tm.tm_hour < 12) ? 0 : (uint8_t)clamp_u8(90 * pct / 100);
    uint8_t top_g = (tm.tm_hour < 12) ? 0 : (uint8_t)clamp_u8(35 * pct / 100);
    uint8_t top_b = (tm.tm_hour < 12) ? (uint8_t)clamp_u8(60 * pct / 100) : 0;
    set_ring_frame(clock_buf, top_r, top_g, top_b);
}

// Render temperature gauge on Base ring (frozen left CCW in blue/cyan, warm right CW in gold/coral)
static void render_base_weather_ring(uint8_t *ring_buf, int step) {
    memset(ring_buf, 0, RING_CHANNELS);
    int temp = g_weather_temp;
    float pulse = 0.72f + 0.28f * (0.5f * (1.0f + sinf((float)step * 0.25f)));
    int abs_t = (temp < 0) ? -temp : temp;
    float exact_leds = clampf((float)abs_t / 3.0f, 1.0f, 12.0f);
    int full = (int)exact_leds;
    float frac = exact_leds - (float)full;

    float rr, rg, rb;
    if (temp <= -12) {
        rr = 20.0f; rg = 90.0f; rb = 255.0f;   // deep frost blue
    } else if (temp < 0) {
        rr = 40.0f; rg = 195.0f; rb = 255.0f;  // icy cyan
    } else if (temp <= 8) {
        rr = 120.0f; rg = 235.0f; rb = 215.0f; // cool crisp mint
    } else if (temp <= 20) {
        rr = 255.0f; rg = 195.0f; rb = 45.0f;  // mild warm gold
    } else {
        rr = 255.0f; rg = 85.0f; rb = 25.0f;   // hot coral/orange
    }

    if (temp == 0) {
        // 0°C: bright icy-white beacon at 12 o'clock + soft cyan halo
        int top_idx = 3;
        write_rgb_led(ring_buf, top_idx, 200.0f, 245.0f, 255.0f, pulse);
        write_rgb_led(ring_buf, (top_idx + 11) % NUM_LEDS, 60.0f, 180.0f, 255.0f, 0.35f * pulse);
        write_rgb_led(ring_buf, (top_idx + 1) % NUM_LEDS, 60.0f, 180.0f, 255.0f, 0.35f * pulse);
    } else if (temp < 0) {
        for (int pos = 0; pos < NUM_LEDS; pos++) {
            int ring = (3 - pos + NUM_LEDS) % NUM_LEDS; // CCW from 12 o'clock
            float level = (pos < full) ? 1.0f : (pos == full ? frac : 0.0f);
            if (level > 0.02f) {
                write_rgb_led(ring_buf, ring, rr, rg, rb, level * pulse);
            }
        }
    } else {
        for (int pos = 0; pos < NUM_LEDS; pos++) {
            int ring = (pos + 3) % NUM_LEDS; // CW from 12 o'clock
            float level = (pos < full) ? 1.0f : (pos == full ? frac : 0.0f);
            if (level > 0.02f) {
                write_rgb_led(ring_buf, ring, rr, rg, rb, level * pulse);
            }
        }
    }
    set_ring_frame(
        ring_buf,
        (uint8_t)clamp_u8((int)(rr * 0.55f * pulse)),
        (uint8_t)clamp_u8((int)(rg * 0.55f * pulse)),
        (uint8_t)clamp_u8((int)(rb * 0.55f * pulse))
    );
}
#endif

// Top ring nightlight renderer
void render_night_ring(uint8_t *ring_buf, float elapsed_sec) {
    float t = elapsed_sec * clampf(g_night_speed, 0.3f, 2.5f);
    float br = clampf(g_night_brightness, 0.05f, 1.0f);
    float base_r = (float)g_night_r;
    float base_g = (float)g_night_g;
    float base_b = (float)g_night_b;

    switch (g_night_mode) {
        case NIGHT_STATIC:
            for (int i = 0; i < NUM_LEDS; i++) {
                write_rgb_led(ring_buf, i, base_r, base_g, base_b, br);
            }
            break;

        case NIGHT_BREATHING: {
            float wave = 0.5f * (sinf(t * 1.45f) + 1.0f);
            float factor = 0.16f + 0.84f * (wave * wave * (3.0f - 2.0f * wave));
            for (int i = 0; i < NUM_LEDS; i++) {
                write_rgb_led(ring_buf, i, base_r, base_g, base_b, br * factor);
            }
            break;
        }

        case NIGHT_GRADIENT: {
            float base_hue = t * 0.22f;
            for (int i = 0; i < NUM_LEDS; i++) {
                float r_f, g_f, b_f;
                hsv_to_rgb(base_hue + (float)i / (float)NUM_LEDS, &r_f, &g_f, &b_f);
                write_rgb_led(ring_buf, i, r_f * 255.0f, g_f * 255.0f, b_f * 255.0f, br);
            }
            break;
        }

        case NIGHT_FIREPLACE: {
            for (int i = 0; i < NUM_LEDS; i++) {
                float p = (float)i * 1.37f;
                float n1 = sinf(t * 3.1f + p);
                float n2 = sinf(t * 5.7f - p * 1.7f);
                float n3 = sinf(t * 8.9f + (float)i * 2.4f);
                float heat = 0.52f + 0.24f * n1 + 0.15f * n2 + 0.09f * n3;
                heat = clampf(heat, 0.20f, 1.0f);
                float r = 255.0f * (0.72f + 0.28f * heat);
                float g = 255.0f * (0.14f + 0.40f * heat * heat);
                float b = 18.0f * (heat * heat * heat);
                write_rgb_led(ring_buf, i, r, g, b, br);
            }
            break;
        }

        case NIGHT_AURORA: {
            for (int i = 0; i < NUM_LEDS; i++) {
                float a = (float)i * (6.28318f / (float)NUM_LEDS);
                float w1 = 0.5f * (1.0f + sinf(t * 0.85f + a * 1.0f));
                float w2 = 0.5f * (1.0f + cosf(t * 0.55f - a * 2.0f));
                float r = 20.0f + 125.0f * w2 * (1.0f - w1 * 0.5f);
                float g = 110.0f + 145.0f * w1;
                float b = 140.0f + 115.0f * (0.4f * w1 + 0.6f * w2);
                float glow = 0.45f + 0.55f * (0.6f * w1 + 0.4f * w2);
                write_rgb_led(ring_buf, i, r, g, b, br * glow);
            }
            break;
        }

        case NIGHT_OCEAN: {
            for (int i = 0; i < NUM_LEDS; i++) {
                float a = (float)i * (6.28318f / (float)NUM_LEDS);
                float swell = 0.5f * (1.0f + sinf(t * 1.15f - a));
                float foam = powf(0.5f * (1.0f + sinf(t * 1.9f + a * 2.0f)), 2.0f);
                float r = 5.0f + 75.0f * foam;
                float g = 55.0f + 160.0f * (0.65f * swell + 0.35f * foam);
                float b = 165.0f + 90.0f * swell;
                float lum = 0.42f + 0.58f * swell;
                write_rgb_led(ring_buf, i, r, g, b, br * lum);
            }
            break;
        }

        case NIGHT_COMET: {
            float head = fmodf(t * 4.2f, (float)NUM_LEDS);
            if (head < 0.0f) head += (float)NUM_LEDS;
            for (int i = 0; i < NUM_LEDS; i++) {
                // Directional tail behind head
                float trail = fmodf(head - (float)i + (float)NUM_LEDS, (float)NUM_LEDS);
                float tail = 0.08f;
                if (trail < 1.0f) {
                    tail = 1.0f - 0.15f * trail;
                } else if (trail < 5.5f) {
                    float f = 1.0f - (trail - 1.0f) / 4.5f;
                    tail = 0.08f + 0.77f * (f * f);
                } else {
                    float d = circular_led_dist(i, head);
                    if (d < 1.2f) tail = fmaxf(tail, 1.0f - d * 0.5f);
                }
                write_rgb_led(ring_buf, i, base_r, base_g, base_b, br * tail);
            }
            break;
        }

        case NIGHT_SPARKLE: {
            for (int i = 0; i < NUM_LEDS; i++) {
                float s1 = 0.5f * (1.0f + sinf(t * (1.8f + 0.31f * (float)(i % 5)) + (float)i * 2.1f));
                float s2 = 0.5f * (1.0f + sinf(t * 3.4f - (float)i * 1.7f));
                float glint = powf(s1 * s2, 3.0f);
                float mix = clampf(glint, 0.0f, 1.0f);
                float r = base_r + (255.0f - base_r) * (0.55f * mix);
                float g = base_g + (255.0f - base_g) * (0.55f * mix);
                float b = base_b + (255.0f - base_b) * (0.55f * mix);
                float lum = 0.22f + 0.78f * mix;
                write_rgb_led(ring_buf, i, r, g, b, br * lum);
            }
            break;
        }

        case NIGHT_SUNRISE: {
            float cycle = 0.5f * (1.0f - cosf(t * 0.42f));
            for (int i = 0; i < NUM_LEDS; i++) {
                float a = (float)i * (6.28318f / (float)NUM_LEDS);
                float horizon = 0.5f + 0.5f * cosf(a - t * 0.25f);
                float warm = clampf(0.25f + 0.60f * cycle + 0.15f * horizon, 0.0f, 1.0f);
                float r = 255.0f;
                float g = 45.0f + 165.0f * (warm * warm);
                float b = 8.0f + 95.0f * (warm * warm * warm);
                float lum = 0.30f + 0.70f * warm;
                write_rgb_led(ring_buf, i, r, g, b, br * lum);
            }
            break;
        }
    }
}

int main(int argc, char **argv) {
    (void)argc; (void)argv;
    signal(SIGINT, sig_handler);
    signal(SIGTERM, sig_handler);
    signal(SIGPIPE, SIG_IGN);

    // Single-instance protection: ensure only ONE ring_daemon runs
    int lock_fd = open("/var/run/ring_daemon.lock", O_CREAT | O_RDWR, 0666);
    if (lock_fd >= 0) {
        if (flock(lock_fd, LOCK_EX | LOCK_NB) != 0) {
            fprintf(stderr, "[ring_daemon] Another instance already running, exiting.\n");
            return 0;
        }
    }

#ifdef BASE_CAPSULE
    g_ring_fd = open("/dev/led_multi_ctrl", O_RDWR);
    if (g_ring_fd < 0) {
        perror("open /dev/led_multi_ctrl");
    } else {
        int nleds = 0;
        if (ioctl(g_ring_fd, (unsigned long)LEDS_MULTI_CTRL_IOCTL_GET_LED_NUMBER, &nleds) == 0
            && nleds > 0 && nleds <= 256) {
            g_base_nleds = nleds;
        }
    }
#else
    g_ring_fd = open("/dev/topleds", O_RDWR);
    if (g_ring_fd < 0) {
        perror("open /dev/topleds");
    }
#endif

    unlink(FIFO_PATH);
    mkfifo(FIFO_PATH, 0666);
    int fifo_fd = open(FIFO_PATH, O_RDWR | O_NONBLOCK);
    if (fifo_fd < 0) {
        perror("open fifo");
    }

    enum RingState current_ring_state = RING_OFF;
    time_t state_since = time(NULL);
    time_t last_state_publish = 0;
#ifndef BASE_CAPSULE
    clear_ring();
#endif
    publish_night_state();

    uint8_t ring_buf[RING_CHANNELS];
    int step = 0;
    char read_buf[1024];

    struct timespec start_ts, current_ts;
    clock_gettime(CLOCK_MONOTONIC, &start_ts);

    while (g_running) {
        clock_gettime(CLOCK_MONOTONIC, &current_ts);
        float elapsed_sec = (float)(current_ts.tv_sec - start_ts.tv_sec) +
                            (float)(current_ts.tv_nsec - start_ts.tv_nsec) * 1e-9f;

        // 0. Auto-reconnect FIFO if unlinked or inode changed
        struct stat st_fd, st_path;
        if (fifo_fd < 0 || fstat(fifo_fd, &st_fd) != 0 || st_fd.st_nlink == 0 ||
            stat(FIFO_PATH, &st_path) != 0 || st_fd.st_ino != st_path.st_ino) {
            if (fifo_fd >= 0) close(fifo_fd);
            unlink(FIFO_PATH);
            mkfifo(FIFO_PATH, 0666);
            fifo_fd = open(FIFO_PATH, O_RDWR | O_NONBLOCK);
        }

        // 1. Process incoming commands from FIFO
        if (fifo_fd >= 0) {
            ssize_t n = read(fifo_fd, read_buf, sizeof(read_buf) - 1);
            if (n > 0) {
                read_buf[n] = '\0';
                char *saveptr;
                char *line = strtok_r(read_buf, "\r\n", &saveptr);
                while (line) {
                    while (*line == ' ') line++;
                    char *end = line + strlen(line) - 1;
                    while (end > line && *end == ' ') *end-- = '\0';
                    if (*line) log_ring_command(line);

                    // --- RING COMMANDS ---
                    if (strncmp(line, "off", 3) == 0 || strncmp(line, "idle", 4) == 0 || strncmp(line, "stop", 4) == 0) {
                        g_music_active = 0;
                        current_ring_state = ring_fallback_state();
                        step = 0;
#ifndef BASE_CAPSULE
                        if (current_ring_state == RING_OFF) {
                            clear_ring();
                        }
#endif
                    } else if (strncmp(line, "wake", 4) == 0) {
                        if (current_ring_state != RING_WAKE) {
                            current_ring_state = RING_WAKE;
                            step = 0;
                        }
                    } else if (strncmp(line, "listen", 6) == 0) {
                        // Повторные команды от wakewordd и Алисы не должны
                        // сбрасывать анимацию на первый кадр.
                        if (current_ring_state != RING_LISTEN) {
                            current_ring_state = RING_LISTEN;
                            step = 0;
                        }
                    } else if (strncmp(line, "think", 5) == 0) {
                        if (current_ring_state != RING_THINK) {
                            current_ring_state = RING_THINK;
                            step = 0;
                        }
                    } else if (strncmp(line, "speak", 5) == 0) {
                        if (current_ring_state != RING_SPEAK) {
                            current_ring_state = RING_SPEAK;
                            step = 0;
                        }
                    } else if (strncmp(line, "music", 5) == 0) {
                        g_music_active = 1;
                        enum RingState music_state = (g_night_active) ? RING_NIGHT : RING_MUSIC;
                        if (current_ring_state != music_state) {
                            current_ring_state = music_state;
                            step = 0;
                        }
                    } else if (strncmp(line, "mute", 4) == 0) {
                        g_mic_muted = 1;
                        current_ring_state = RING_MUTE;
                        step = 0;
                    } else if (strncmp(line, "unmute", 6) == 0) {
                        g_mic_muted = 0;
                        current_ring_state = ring_fallback_state();
                        step = 0;
#ifndef BASE_CAPSULE
                        if (current_ring_state == RING_OFF) clear_ring();
#endif
                    } else if (strncmp(line, "alert", 5) == 0) {
                        if (current_ring_state != RING_ALERT) {
                            current_ring_state = RING_ALERT;
                            step = 0;
                        }
                    }
                    // --- NIGHTLIGHT COMMANDS ---
                    else if (strncmp(line, "night_on", 8) == 0) {
                        g_night_active = 1;
                        if (!g_mic_muted) {
                            current_ring_state = RING_NIGHT;
                        }
                        publish_night_state();
                    } else if (strncmp(line, "night_off", 9) == 0) {
                        g_night_active = 0;
                        g_night_timer_until = 0;
                        current_ring_state = ring_fallback_state();
                        step = 0;
#ifndef BASE_CAPSULE
                        if (current_ring_state == RING_OFF) {
                            clear_ring();
                        }
#endif
                        publish_night_state();
                    } else if (strncmp(line, "night_tint", 10) == 0) {
                        int r, g, b;
                        if (sscanf(line + 10, "%d %d %d", &r, &g, &b) == 3) {
                            g_night_r = (uint8_t)clamp_u8(r);
                            g_night_g = (uint8_t)clamp_u8(g);
                            g_night_b = (uint8_t)clamp_u8(b);
                            g_night_active = 1;
                            if (!night_mode_uses_tint(g_night_mode)) {
                                g_night_mode = NIGHT_STATIC;
                            }
                            if (!g_mic_muted) current_ring_state = RING_NIGHT;
                            publish_night_state();
                        }
                    } else if (strncmp(line, "night_color", 11) == 0) {
                        int r, g, b;
                        float br = g_night_brightness;
                        int parsed = sscanf(line + 11, "%d %d %d %f", &r, &g, &b, &br);
                        if (parsed >= 3) {
                            g_night_r = (uint8_t)clamp_u8(r);
                            g_night_g = (uint8_t)clamp_u8(g);
                            g_night_b = (uint8_t)clamp_u8(b);
                            if (parsed == 4) {
                                g_night_brightness = clampf(br, 0.05f, 1.0f);
                            }
                            if (!night_mode_uses_tint(g_night_mode)) {
                                g_night_mode = NIGHT_STATIC;
                            }
                            g_night_active = 1;
                            if (!g_mic_muted) current_ring_state = RING_NIGHT;
                            publish_night_state();
                        }
                    } else if (strncmp(line, "night_mode", 10) == 0) {
                        char mode_str[32] = {0};
                        enum NightMode next_mode;
                        if (sscanf(line + 10, "%31s", mode_str) == 1 && parse_night_mode(mode_str, &next_mode)) {
                            g_night_mode = next_mode;
                            g_night_active = 1;
                            if (!g_mic_muted) current_ring_state = RING_NIGHT;
                            publish_night_state();
                        }
                    } else if (strncmp(line, "night_brightness", 16) == 0) {
                        float br = g_night_brightness;
                        if (sscanf(line + 16, "%f", &br) == 1) {
                            g_night_brightness = clampf(br, 0.05f, 1.0f);
                            publish_night_state();
                        }
                    } else if (strncmp(line, "night_speed", 11) == 0) {
                        float sp = g_night_speed;
                        if (sscanf(line + 11, "%f", &sp) == 1) {
                            g_night_speed = clampf(sp, 0.3f, 2.5f);
                            publish_night_state();
                        }
                    } else if (strncmp(line, "night_timer", 11) == 0) {
                        long secs = 0;
                        if (sscanf(line + 11, "%ld", &secs) == 1) {
                            if (secs > 0) {
                                g_night_timer_until = time(NULL) + secs;
                                g_night_active = 1;
                                if (!g_mic_muted) current_ring_state = RING_NIGHT;
                            } else {
                                g_night_timer_until = 0;
                            }
                            publish_night_state();
                        }
                    }
                    // --- VOLUME / WEATHER / PAUSE COMMANDS ---
                    else if (strncmp(line, "volume", 6) == 0) {
                        int v = 35;
                        if (sscanf(line + 6, "%d", &v) == 1) {
                            g_volume_level = (v < 0) ? 0 : ((v > 100) ? 100 : v);
                        }
                        current_ring_state = RING_VOLUME;
                        g_volume_until = time(NULL) + 2;
                        step = 0;
                    } else if (strncmp(line, "weather", 7) == 0) {
                        int temp = 0;
                        if (sscanf(line + 7, "%d", &temp) == 1) {
                            if (temp < -50) temp = -50;
                            if (temp > 50) temp = 50;
                            g_weather_temp = temp;
                            current_ring_state = RING_WEATHER;
                            g_weather_until = time(NULL) + 8;
                            step = 0;
                        }
                    } else if (strncmp(line, "pause", 5) == 0) {
                        g_pause_until = time(NULL) + 2;
                    }
                    // Any screen_* commands are safely ignored (no screen control)

                    state_since = time(NULL);
                    line = strtok_r(NULL, "\r\n", &saveptr);
                }
            }
        }

        if (time(NULL) < g_pause_until) {
            usleep(40000);
            continue;
        }

        // 1.5 Nightlight sleep timer & periodic timer status refresh
        {
            time_t now = time(NULL);
            if (g_night_active && g_night_timer_until > 0) {
                if (now >= g_night_timer_until) {
                    g_night_active = 0;
                    g_night_timer_until = 0;
                    if (current_ring_state == RING_NIGHT) {
                        current_ring_state = ring_fallback_state();
                        step = 0;
                        state_since = now;
#ifndef BASE_CAPSULE
                        if (current_ring_state == RING_OFF) {
                            clear_ring();
                        }
#endif
                    }
                    publish_night_state();
                    last_state_publish = now;
                } else if (now - last_state_publish >= 5) {
                    publish_night_state();
                    last_state_publish = now;
                }
            }
        }

        // 1.6 Hard watchdog: no animation may stay lit forever.
        // Alice may crash, hang in Vins/TTS, or simply forget to send "off".
        {
            time_t now = time(NULL);
            int limit = ring_state_timeout_sec(current_ring_state);
            if (limit > 0 && now - state_since >= limit) {
                char msg[128];
                snprintf(msg, sizeof(msg), "watchdog: state=%d stuck %ld s -> off",
                         (int)current_ring_state, (long)(now - state_since));
                log_ring_watchdog(msg);
                if (current_ring_state == RING_MUSIC) {
                    g_music_active = 0;
                }
                current_ring_state = ring_fallback_state();
                step = 0;
                state_since = now;
#ifndef BASE_CAPSULE
                if (current_ring_state == RING_OFF) {
                    clear_ring();
                }
#endif
            }
        }

        // 2. Render top LED ring
        switch (current_ring_state) {
            case RING_OFF:
#ifdef BASE_CAPSULE
                {
                    static time_t last_clock_render = 0;
                    time_t now = time(NULL);
                    if (step == 0 || (now - last_clock_render >= 5)) {
                        render_base_clock_frame();
                        last_clock_render = now;
                        step = 1;
                    }
                }
#else
                if (step == 0) {
                    clear_ring();
                    step = 1;
                }
#endif
                break;

            case RING_ALERT: {
                // Яркая плавная янтарная пульсация таймера / будильника (R=255, G=90, B=0)
                float phase = (float)step * 0.22f;
                float b = 0.15f + 0.85f * (0.5f * (1.0f + sinf(phase)));
                for (int i = 0; i < NUM_LEDS; i++) {
                    ring_buf[i * 3 + 0] = (uint8_t)(90.0f * b);  // G
                    ring_buf[i * 3 + 1] = (uint8_t)(255.0f * b); // R
                    ring_buf[i * 3 + 2] = 0;                     // B
                }
                set_ring_frame(ring_buf, (uint8_t)(255.0f * b), (uint8_t)(90.0f * b), 0);
                step++;
                break;
            }

            case RING_VOLUME: {
                if (time(NULL) >= g_volume_until) {
                    current_ring_state = ring_fallback_state();
                    step = 0;
                    state_since = time(NULL);
#ifndef BASE_CAPSULE
                    if (current_ring_state == RING_OFF) {
                        clear_ring();
                    }
#endif
                    break;
                }
#ifdef BASE_CAPSULE
                memset(ring_buf, 0, RING_CHANNELS);
                float exact = ((float)g_volume_level * (float)NUM_LEDS) / 100.0f;
                int full = (int)exact;
                float frac = exact - (float)full;
                for (int pos = 0; pos < NUM_LEDS; pos++) {
                    int ring = (pos + 3) % NUM_LEDS; // clockwise from 12 o'clock
                    float lvl = (pos < full) ? 1.0f : (pos == full ? frac : 0.0f);
                    if (lvl > 0.02f) {
                        write_rgb_led(ring_buf, ring, 60.0f, 120.0f, 255.0f, lvl);
                    }
                }
                set_ring_frame(ring_buf, 0, 150, 255);
#else
                int count = (NUM_LEDS * g_volume_level + 50) / 100;
                if (count > NUM_LEDS) count = NUM_LEDS;
                for (int i = 0; i < NUM_LEDS; i++) {
                    if (i < count) {
                        ring_buf[i * 3 + 0] = 120; // G
                        ring_buf[i * 3 + 1] = 60;  // R
                        ring_buf[i * 3 + 2] = 255; // B (cyan/purple Alice glow)
                    } else {
                        ring_buf[i * 3 + 0] = 0;
                        ring_buf[i * 3 + 1] = 0;
                        ring_buf[i * 3 + 2] = 0;
                    }
                }
                set_ring(ring_buf);
#endif
                break;
            }

            case RING_WEATHER: {
                if (time(NULL) >= g_weather_until) {
                    current_ring_state = ring_fallback_state();
                    step = 0;
                    state_since = time(NULL);
#ifndef BASE_CAPSULE
                    if (current_ring_state == RING_OFF) {
                        clear_ring();
                    }
#endif
                    break;
                }
#ifdef BASE_CAPSULE
                render_base_weather_ring(ring_buf, step);
#else
                current_ring_state = ring_fallback_state();
                step = 0;
                if (current_ring_state == RING_OFF) {
                    clear_ring();
                }
#endif
                step++;
                break;
            }

            case RING_NIGHT:
                render_night_ring(ring_buf, elapsed_sec);
                set_ring_frame(ring_buf, 0, 0, 0);
                break;

            case RING_MUTE:
                for (int i = 0; i < NUM_LEDS; i++) {
                    ring_buf[i * 3 + 0] = 0;   // G
                    ring_buf[i * 3 + 1] = 255; // R
                    ring_buf[i * 3 + 2] = 0;   // B
                }
                set_ring_frame(ring_buf, 220, 0, 0);
                break;

            case RING_WAKE:
                // Мгновенная вспышка при «Алиса»: яркий бирюзово-голубой (R=0, G=225, B=255)
                for (int i = 0; i < NUM_LEDS; i++) {
                    ring_buf[i * 3 + 0] = 225;
                    ring_buf[i * 3 + 1] = 0;
                    ring_buf[i * 3 + 2] = 255;
                }
                set_ring_frame(ring_buf, 0, 225, 255);
                step++;
                break;

            case RING_LISTEN: {
                // Алиса слушает: ровный, хорошо заметный бирюзовый свет (#0AD2FF)
                // с лёгким дыханием (яркость 0.78..1.0), чтобы не путать с речью и паузой.
                float phase = (float)step * 0.085f;
                float breath = 0.78f + 0.22f * (0.5f * (1.0f + sinf(phase)));
                uint8_t g_val = (uint8_t)(210.0f * breath);
                uint8_t r_val = (uint8_t)(10.0f * breath);
                uint8_t b_val = (uint8_t)(255.0f * breath);

                for (int i = 0; i < NUM_LEDS; i++) {
                    ring_buf[i * 3 + 0] = g_val; // G
                    ring_buf[i * 3 + 1] = r_val; // R
                    ring_buf[i * 3 + 2] = b_val; // B
                }
                set_ring_frame(ring_buf, r_val, g_val, b_val);
                step++;
                break;
            }

            case RING_THINK: {
                // Алиса думает: быстрая вращающаяся фиолетовая комета (чётко отличается от «слушает» и «говорит»)
                int head = (step * 2) % NUM_LEDS;
                for (int i = 0; i < NUM_LEDS; i++) {
                    int dist = (head - i + NUM_LEDS) % NUM_LEDS;
                    float b = 0.0f;
                    if (dist == 0) b = 1.0f;
                    else if (dist == 1) b = 0.65f;
                    else if (dist == 2) b = 0.35f;
                    else if (dist == 3) b = 0.15f;
                    else if (dist == 4) b = 0.05f;
                    else b = 0.0f;

                    ring_buf[i * 3 + 0] = (uint8_t)(25 * b);  // G
                    ring_buf[i * 3 + 1] = (uint8_t)(155 * b); // R
                    ring_buf[i * 3 + 2] = (uint8_t)(255 * b); // B
                }
                set_ring_frame(ring_buf, 140, 20, 240);
                step++;
                break;
            }

            case RING_SPEAK: {
                // Алиса говорит RIGHT NOW: яркий бело-малиновый голосовой эквалайзер!
                // Резкий контраст с бирюзовым «слушает» и приглушённой «музыкой»:
                // гребни сияют тёплым белым (255,245,255), провалы — маджентой (255,40,210).
                float t = (float)step * 0.22f;
                for (int i = 0; i < NUM_LEDS; i++) {
                    float angle = (float)i * (2.0f * 3.14159f / (float)NUM_LEDS);
                    float wave1 = sinf(t * 1.9f + angle * 3.0f);
                    float wave2 = sinf(t * 2.8f - angle * 2.0f);
                    float amp = 0.35f + 0.65f * fabsf(0.6f * wave1 + 0.4f * wave2);
                    if (amp > 1.0f) amp = 1.0f;

                    float white_mix = (amp - 0.35f) / 0.65f;
                    uint8_t g_val = (uint8_t)((40.0f + 205.0f * white_mix) * amp);
                    uint8_t r_val = (uint8_t)(255.0f * amp);
                    uint8_t b_val = (uint8_t)((210.0f + 45.0f * white_mix) * amp);

                    ring_buf[i * 3 + 0] = g_val; // G
                    ring_buf[i * 3 + 1] = r_val; // R
                    ring_buf[i * 3 + 2] = b_val; // B
                }
                set_ring_frame(ring_buf, 220, 140, 240);
                step++;
                break;
            }

            case RING_MUSIC: {
                // Играет музыка: мягкий приглушённый фоновый индиго-отсвет (20..45%),
                // чтобы никогда не путать музыку с активной речью или ожиданием команды.
                float phase = (float)step * 0.045f;
                for (int i = 0; i < NUM_LEDS; i++) {
                    float offset = (float)i * (2.0f * 3.14159f / (float)NUM_LEDS);
                    float b = 0.20f + 0.28f * (0.5f * (1.0f + sinf(phase + offset)));
                    ring_buf[i * 3 + 0] = (uint8_t)(12 * b);
                    ring_buf[i * 3 + 1] = (uint8_t)(65 * b);
                    ring_buf[i * 3 + 2] = (uint8_t)(160 * b);
                }
                set_ring_frame(ring_buf, 30, 10, 95);
                step++;
                break;
            }
        }

        if (fifo_fd >= 0) {
            struct pollfd pfd;
            pfd.fd = fifo_fd;
            pfd.events = POLLIN;
            pfd.revents = 0;
            poll(&pfd, 1, 40);
        } else {
            usleep(40000);
        }
    }

    clear_ring();
    if (g_ring_fd >= 0) close(g_ring_fd);
    if (fifo_fd >= 0) close(fifo_fd);
    unlink(FIFO_PATH);
    return 0;
}
