#!/bin/sh
# /usr/bin/capsula-alice-launcher.sh
# Master supervisor for Alice on VK Capsule Mini.
# Services are started with nohup so they survive ADB shell/session exit.

mkdir -p /run/capsula-yandex /data/capsula-yandex /var/run /tmp
chmod 777 /run/capsula-yandex /data/capsula-yandex /tmp

# Both S50avahi and S97voice-agent may call this launcher at boot.
# Only one supervisor may own the FIFO and the capture processes.
LAUNCH_LOCK=/var/run/capsula-alice-launcher.lock
if [ -d "$LAUNCH_LOCK" ]; then
    old_pid=$(cat "$LAUNCH_LOCK/pid" 2>/dev/null || printf '')
    if [ -n "$old_pid" ] && kill -0 "$old_pid" 2>/dev/null; then
        exit 0
    fi
    rm -rf "$LAUNCH_LOCK" 2>/dev/null
fi
mkdir -p "$LAUNCH_LOCK" || exit 0
printf '%s\n' "$$" > "$LAUNCH_LOCK/pid" 2>/dev/null
trap 'rm -rf "$LAUNCH_LOCK" 2>/dev/null' EXIT HUP INT TERM

# Only the primary capsule carries the Alice identity flag. The second
# capsule keeps its factory hostname for separate mDNS/Bluetooth identity.
if [ -f /etc/alice-identity ]; then
    hostname alice 2>/dev/null
    echo alice > /etc/hostname 2>/dev/null
fi

# Stop legacy Python Yandex player if present on Base Capsule
if [ -x /data/capsula-yandex/service.sh ]; then
    touch /data/capsula-yandex/STOP 2>/dev/null
    /data/capsula-yandex/service.sh stop >/dev/null 2>&1 || true
fi
killall -9 capsula_yandex_player.py 2>/dev/null

# Stop previous daemons cleanly first so capsula-yandex drops child pactl subscribe, then -9
# (Notice: keep capsula-bt alive if already running so active Bluetooth onboarding stays connected.)
killall -TERM capsula-yandex capsula-alice wakewordd ring_daemon 2>/dev/null
sleep 1
killall -9 voice-agent voice-agent.sh btctl capsula-alice wakewordd parec capsula-audio paplay ring_daemon capsula-yandex 2>/dev/null
sleep 1

# Clean old triggers and FIFOs
rm -f /tmp/ring.fifo /tmp/wakeword.trigger /tmp/alice_busy /run/capsula-yandex/control
mkfifo /tmp/ring.fifo 2>/dev/null
mkfifo /run/capsula-yandex/control 2>/dev/null
chmod 666 /tmp/ring.fifo /run/capsula-yandex/control 2>/dev/null

# Wait up to 30 seconds for PulseAudio (session /tmp/pulse-* on Mini, system /run/pulse/native on Base)
PULSE_SOCK=""
for i in $(seq 1 30); do
    PULSE_SOCK=$(find /tmp -name "native" -path "*/pulse-*/*" 2>/dev/null | head -n 1)
    if [ -z "$PULSE_SOCK" ] && [ -S /run/pulse/native ]; then
        PULSE_SOCK=/run/pulse/native
    elif [ -z "$PULSE_SOCK" ] && [ -S /var/run/pulse/native ]; then
        PULSE_SOCK=/var/run/pulse/native
    fi
    if [ -n "$PULSE_SOCK" ]; then
        break
    fi
    sleep 1
done

if [ -n "$PULSE_SOCK" ]; then
    export PULSE_SERVER="unix:$PULSE_SOCK"
fi

# Never raise the speaker volume. Only cap it when above safe restart threshold.
# Base routes master -> awsm_ladspa -> alsa_playback, so keep master=100% and cap alsa_playback at 26092 (20% = -24 dB).
if [ -e /dev/led_multi_ctrl ] || [ "$(cat /etc/capsula-model 2>/dev/null)" = "base" ]; then
    pactl set-sink-volume master 65536 2>/dev/null
    _vol=$(pactl get-sink-volume alsa_playback 2>/dev/null | grep -o '[0-9]*%' | head -n 1 | tr -d '%')
    case "$_vol" in
        ''|*[!0-9]*) ;;
        *) [ "$_vol" -gt 45 ] && pactl set-sink-volume alsa_playback 26092 2>/dev/null ;;
    esac
    _speex_vol="100%"
else
    _vol=$(pactl get-sink-volume master 2>/dev/null | grep -o '[0-9]*%' | head -n 1 | tr -d '%')
    case "$_vol" in
        ''|*[!0-9]*) ;;
        *) [ "$_vol" -gt 20 ] && pactl set-sink-volume master 20% 2>/dev/null ;;
    esac
    _speex_vol="100%"
fi
pactl set-source-mute speex 0 2>/dev/null
pactl set-source-volume speex "$_speex_vol" 2>/dev/null

# Ensure credentials exist in /data/capsula-yandex/credentials.json
if [ ! -f /data/capsula-yandex/credentials.json ] && [ -f /etc/alice/yandex_credentials.json ]; then
    cp /etc/alice/yandex_credentials.json /data/capsula-yandex/credentials.json
    chmod 600 /data/capsula-yandex/credentials.json
fi

# Start LED ring daemon & Avahi mDNS
killall -9 ring_daemon 2>/dev/null
/etc/init.d/S50avahi-daemon start 2>/dev/null
nohup /usr/bin/ring_daemon >/tmp/ring_daemon.log 2>&1 </dev/null &
sleep 1

# Start Onboarding Web Portal on ports 80 & 8080 (when present)
if [ -x /usr/bin/capsule_onboarding ]; then
    killall -9 capsule_onboarding 2>/dev/null
    nohup /usr/bin/capsule_onboarding >/tmp/capsule_onboarding.log 2>&1 </dev/null &
    sleep 1
fi

# Start Wi-Fi Setup Helper (watchdog and hotspot roaming, when present)
if [ -x /usr/bin/wifi_setup_helper.sh ]; then
    killall -9 wifi_setup_helper.sh 2>/dev/null
    nohup /usr/bin/wifi_setup_helper.sh >/tmp/wifi_setup.log 2>&1 </dev/null &
    sleep 1
fi

# Start Yandex Music player daemon
killall -TERM capsula-yandex 2>/dev/null
sleep 1
killall -9 capsula-yandex 2>/dev/null
nohup /usr/bin/capsula-yandex >/tmp/capsula-yandex.log 2>&1 </dev/null &
sleep 1

# Start Wakeword spotter daemon (neural model)
killall -9 wakewordd parec 2>/dev/null
if [ -s /usr/lib/alisa.tflite ] || [ -s /data/model.tflite ]; then
    nohup /usr/bin/wakewordd >/tmp/wakewordd.log 2>&1 </dev/null &
    sleep 1
else
    echo "ERROR: wakeword model missing or empty! Wakeword daemon not started." >> /tmp/wakewordd.log
fi

# Start Capsula Alice assistant (Uniproxy + Clock + Auto-brightness)
killall -9 capsula-alice 2>/dev/null
nohup /usr/bin/capsula-alice >/tmp/capsula-alice.log 2>&1 </dev/null &

# Ensure BlueZ A2DP + JustWorks Pairing + App SPP daemon is active
if [ -x /usr/bin/capsula-bt ] && ! pidof capsula-bt >/dev/null 2>&1; then
    nohup /usr/bin/capsula-bt >/tmp/capsula-bt.log 2>&1 </dev/null &
fi

echo "Alice supervisor successfully launched all modules."
