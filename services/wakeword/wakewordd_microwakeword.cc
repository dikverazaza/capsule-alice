// Wake-word daemon based on the microWakeWord "алиса" model.
// The previous custom TFLM spotter produced high posteriors (0.48-0.72)
// on ordinary speech, so scalar threshold tuning could not separate it.
// This daemon uses libc_ww.so with the dedicated "алиса" model and a
// strict sliding-window average. No ASR gating, no energy barge-in.

#include <dlfcn.h>
#include <fcntl.h>
#include <glob.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <time.h>
#include <unistd.h>

#include <deque>
#include <string>

#define SAMPLE_RATE 16000
#define FRAME_SHIFT 160  // 10 ms at 16 kHz
#define PROB_WINDOW 5    // 50 ms standard microWakeWord window
#define PROB_THRESHOLD 0.58f
#define STRONG_PROB 0.55f
#define MIN_STRONG_FRAMES 3
#define MUSIC_PROB_THRESHOLD 0.42f
#define MUSIC_STRONG_PROB 0.40f
#define MUSIC_MIN_STRONG_FRAMES 2
#define TRIGGER_COOLDOWN_SEC 3
#define RING_FIFO "/tmp/ring.fifo"
#define TRIGGER_FILE "/tmp/wakeword.trigger"
#define ALICE_BUSY_FILE "/tmp/alice_busy"
#define MUSIC_PLAYING_FILE "/tmp/alice_music_playing"
#define WW_LIB "/usr/lib/libc_ww.so"
#define WW_MODEL "/usr/lib/alisa.tflite"
#define WW_ARENA 32000
#define WW_STEP_MS 10

typedef int (*ww_open_t)(const char *, int, int);
typedef int (*ww_push_t)(const unsigned char *, int);
typedef int (*ww_read_probs_t)(unsigned char *, int);
typedef int (*ww_reset_t)(void);
typedef int (*ww_close_t)(void);
typedef const char *(*ww_error_t)(void);

static volatile sig_atomic_t g_running = 1;

static void sig_handler(int sig) {
    (void)sig;
    g_running = 0;
}

static std::string get_parec_cmd() {
    glob_t glob_res;
    if (glob("/tmp/pulse-*/native", 0, NULL, &glob_res) == 0 && glob_res.gl_pathc > 0) {
        std::string sock = glob_res.gl_pathv[0];
        globfree(&glob_res);
        return "PULSE_SERVER=unix:" + sock +
               " parec --device=speex --rate=16000 --channels=1 --format=s16le --latency-msec=20";
    }
    if (access("/run/pulse/native", F_OK) == 0) {
        return "PULSE_SERVER=unix:/run/pulse/native parec --device=speex --rate=16000 --channels=1 --format=s16le --latency-msec=20";
    }
    if (access("/var/run/pulse/native", F_OK) == 0) {
        return "PULSE_SERVER=unix:/var/run/pulse/native parec --device=speex --rate=16000 --channels=1 --format=s16le --latency-msec=20";
    }
    return "parec --device=speex --rate=16000 --channels=1 --format=s16le --latency-msec=20";
}

static void trigger_wake() {
    int ring_fd = open(RING_FIFO, O_WRONLY | O_NONBLOCK);
    if (ring_fd >= 0) {
        write(ring_fd, "listen\n", 7);
        close(ring_fd);
    }
    FILE *f = fopen(TRIGGER_FILE, "a");
    if (f) {
        fprintf(f, "%ld\n", (long)time(NULL));
        fclose(f);
    }
}

int main(int argc, char **argv) {
    (void)argc;
    (void)argv;

    signal(SIGINT, sig_handler);
    signal(SIGTERM, sig_handler);
    signal(SIGPIPE, SIG_IGN);

    int lock_fd = open("/var/run/wakewordd.lock", O_CREAT | O_RDWR, 0666);
    if (lock_fd >= 0 && flock(lock_fd, LOCK_EX | LOCK_NB) != 0) {
        fprintf(stderr, "[wakewordd] Another instance is already running.\n");
        return 0;
    }

    void *lib = dlopen(WW_LIB, RTLD_NOW);
    if (!lib) {
        fprintf(stderr, "[wakewordd] dlopen %s failed: %s\n", WW_LIB, dlerror());
        return 1;
    }
    ww_open_t ww_open = (ww_open_t)dlsym(lib, "ww_open");
    ww_push_t ww_push = (ww_push_t)dlsym(lib, "ww_push");
    ww_read_probs_t ww_read_probs = (ww_read_probs_t)dlsym(lib, "ww_read_probs");
    ww_reset_t ww_reset = (ww_reset_t)dlsym(lib, "ww_reset");
    ww_close_t ww_close = (ww_close_t)dlsym(lib, "ww_close");
    ww_error_t ww_error = (ww_error_t)dlsym(lib, "ww_error");
    if (!ww_open || !ww_push || !ww_read_probs || !ww_reset || !ww_close) {
        fprintf(stderr, "[wakewordd] libc_ww.so symbols missing.\n");
        return 1;
    }

    if (access(WW_MODEL, R_OK) != 0) {
        fprintf(stderr, "[wakewordd] model %s missing.\n", WW_MODEL);
        return 1;
    }
    int rc = ww_open(WW_MODEL, WW_ARENA, WW_STEP_MS);
    if (rc != 0) {
        fprintf(stderr, "[wakewordd] ww_open failed: %d %s\n", rc,
                ww_error ? ww_error() : "");
        return 1;
    }
    printf("[wakewordd] microWakeWord алиса: window=%d threshold=%.2f cooldown=%ds\n",
           PROB_WINDOW, PROB_THRESHOLD, TRIGGER_COOLDOWN_SEC);
    fflush(stdout);

    std::string cmd = get_parec_cmd();
    printf("[wakewordd] Capture: %s\n", cmd.c_str());
    fflush(stdout);

    while (g_running) {
        FILE *pipe = popen(cmd.c_str(), "r");
        if (!pipe) {
            perror("[wakewordd] popen parec failed");
            sleep(2);
            continue;
        }
        setvbuf(pipe, NULL, _IONBF, 0);

        int16_t hop_buffer[FRAME_SHIFT];
        std::deque<float> probs;
        time_t last_trigger = 0;
        time_t last_log = 0;
        float max_prob = 0.0f;

        while (g_running) {
            size_t n = fread(hop_buffer, sizeof(int16_t), FRAME_SHIFT, pipe);
            if (n < FRAME_SHIFT) {
                fprintf(stderr, "[wakewordd] microphone stream interrupted.\n");
                break;
            }

            if (access(ALICE_BUSY_FILE, F_OK) == 0) {
                ww_reset();
                probs.clear();
                last_trigger = time(NULL);
                continue;
            }

            rc = ww_push((const unsigned char *)hop_buffer, FRAME_SHIFT);
            if (rc < 0) {
                fprintf(stderr, "[wakewordd] ww_push failed: %s\n",
                        ww_error ? ww_error() : "");
                break;
            }
            unsigned char out[16];
            int count = ww_read_probs(out, (int)sizeof(out));
            if (count < 0) {
                fprintf(stderr, "[wakewordd] ww_read_probs failed: %s\n",
                        ww_error ? ww_error() : "");
                break;
            }

            for (int i = 0; i < count; i++) {
                float p = (float)out[i] / 255.0f;
                probs.push_back(p);
                if (probs.size() > PROB_WINDOW) probs.pop_front();
                if (p > max_prob) max_prob = p;

                time_t now = time(NULL);
                if (now - last_log >= 5) {
                    last_log = now;
                    printf("[wakewordd] max probability over 5s: %.3f\n", max_prob);
                    fflush(stdout);
                    max_prob = 0.0f;
                }

                if (probs.size() == PROB_WINDOW) {
                    bool music_playing = (access(MUSIC_PLAYING_FILE, F_OK) == 0);
                    float thr = music_playing ? MUSIC_PROB_THRESHOLD : PROB_THRESHOLD;
                    float strong_thr = music_playing ? MUSIC_STRONG_PROB : STRONG_PROB;
                    int min_strong = music_playing ? MUSIC_MIN_STRONG_FRAMES : MIN_STRONG_FRAMES;
                    float sum = 0.0f;
                    int strong = 0;
                    for (float x : probs) {
                        sum += x;
                        if (x >= strong_thr) strong++;
                    }
                    float avg = sum / (float)PROB_WINDOW;
                    if (avg >= thr && strong >= min_strong &&
                        now - last_trigger >= TRIGGER_COOLDOWN_SEC) {
                        last_trigger = now;
                        printf("\n[wakewordd] >>> АЛИСА ОБНАРУЖЕНА! avg=%.3f strong=%d/%d music=%d <<<\n",
                               avg, strong, PROB_WINDOW, music_playing ? 1 : 0);
                        fflush(stdout);
                        trigger_wake();
                        ww_reset();
                        probs.clear();
                    }
                }
            }
        }
        pclose(pipe);
        if (g_running) sleep(1);
    }

    ww_close();
    dlclose(lib);
    return 0;
}
