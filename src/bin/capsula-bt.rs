use anyhow::{Context, Result};
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    fs::{self, OpenOptions},
    io::{BufRead, BufReader},
    os::fd::{AsRawFd, RawFd},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Command,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader as TokioBufReader},
    net::{UnixListener, UnixStream},
    sync::{mpsc, Mutex, Semaphore},
    time::{sleep, timeout},
};
use zbus::{
    interface,
    zvariant::{ObjectPath, OwnedFd, OwnedObjectPath, OwnedValue, Value as ZValue},
    Connection, Proxy,
};

const BT_DATA_DIR: &str = "/data/capsula-bt";
const BT_ENABLED_FILE: &str = "/data/capsula-bt/enabled";
const BT_DISC_FILE: &str = "/data/capsula-bt/discoverable";
const BT_NAME_FILE: &str = "/etc/bluetooth/bt_name";
const BT_CONTROL_SOCK: &str = "/run/capsula-bt/control.sock";
const ALICE_CONTROL_SOCK: &str = "/run/capsula-alice/control.sock";
const YANDEX_FIFO: &str = "/run/capsula-yandex/control";
const PLAYER_STATE_PATH: &str = "/tmp/capsula-yandex-player-state.json";
const SPP_UUID: &str = "00001101-0000-1000-8000-00805f9b34fb";
const CLIENT_ID: &str = "23cabbbdc6cd418abb4b39c32c41195d";
const CLIENT_SECRET: &str = "53bc75238f0c4d08a118e51fe9203300";

const CREDENTIAL_PATHS: [&str; 3] = [
    "/etc/alice/yandex_credentials.json",
    "/data/capsula-yandex/credentials.json",
    "/root/.capsula-mini/yandex_credentials.json",
];

fn is_base_capsule() -> bool {
    if let Ok(model) = fs::read_to_string("/etc/capsula-model") {
        let m = model.trim().to_ascii_lowercase();
        if m == "base" {
            return true;
        }
        if m == "mini" {
            return false;
        }
    }
    Path::new("/dev/led_multi_ctrl").exists()
}

fn default_bt_name() -> &'static str {
    if is_base_capsule() {
        "Alice Capsule"
    } else {
        "Alice Capsule Mini"
    }
}

#[derive(Clone, Debug)]
struct BtConfig {
    enabled: bool,
    discoverable: bool,
    alias: String,
}

impl Default for BtConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            discoverable: true,
            alias: default_bt_name().to_string(),
        }
    }
}

#[derive(Clone)]
struct SharedState {
    conn: Connection,
    config: Arc<Mutex<BtConfig>>,
    yandex_poll: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
    client_seq: Arc<AtomicU64>,
    http: reqwest::Client,
}

fn read_flag_bool(path: &str, default: bool) -> bool {
    match fs::read_to_string(path) {
        Ok(s) => match s.trim() {
            "0" | "false" | "no" | "off" => false,
            "1" | "true" | "yes" | "on" => true,
            _ => default,
        },
        Err(_) => default,
    }
}

fn write_flag_bool(path: &str, val: bool) {
    if let Some(p) = Path::new(path).parent() {
        let _ = fs::create_dir_all(p);
    }
    let _ = fs::write(path, if val { "1\n" } else { "0\n" });
}

fn load_bt_config() -> BtConfig {
    let enabled = read_flag_bool(BT_ENABLED_FILE, true);
    let discoverable = read_flag_bool(BT_DISC_FILE, true);
    let alias = fs::read_to_string(BT_NAME_FILE)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| default_bt_name().to_string());
    BtConfig {
        enabled,
        discoverable,
        alias,
    }
}

fn b64_enc(s: &str) -> String {
    B64.encode(s.as_bytes())
}

fn b64_dec(s: &str) -> Option<String> {
    let raw = B64.decode(s.trim().as_bytes()).ok()?;
    String::from_utf8(raw).ok()
}

fn sanitize_wpa_value(s: &str) -> String {
    s.chars()
        .filter(|&c| !c.is_control() && c != '"' && c != '\\')
        .take(128)
        .collect()
}

fn build_wpa_supplicant_conf(ssid: &str, pass: &str) -> String {
    let clean_ssid = sanitize_wpa_value(ssid);
    let clean_pass = sanitize_wpa_value(pass);
    if clean_pass.is_empty() {
        format!(
            "ctrl_interface=/var/run/wpa_supplicant\n\
             update_config=1\n\n\
             network={{\n\tssid=\"Setup\"\n\tscan_ssid=1\n\tkey_mgmt=NONE\n\tpriority=100\n}}\n\n\
             network={{\n\tssid=\"{clean_ssid}\"\n\tscan_ssid=1\n\tkey_mgmt=NONE\n\tpriority=10\n}}\n"
        )
    } else {
        format!(
            "ctrl_interface=/var/run/wpa_supplicant\n\
             update_config=1\n\n\
             network={{\n\tssid=\"Setup\"\n\tscan_ssid=1\n\tkey_mgmt=NONE\n\tpriority=100\n}}\n\n\
             network={{\n\tssid=\"{clean_ssid}\"\n\tscan_ssid=1\n\tpsk=\"{clean_pass}\"\n\tkey_mgmt=WPA-PSK\n\tpriority=10\n}}\n"
        )
    }
}

fn mac_from_device_path(path: &str) -> String {
    path.rsplit('/')
        .next()
        .and_then(|s| s.strip_prefix("dev_"))
        .map(|s| s.replace('_', ":"))
        .unwrap_or_default()
}

fn find_pulse_socket() -> Option<String> {
    if let Ok(entries) = fs::read_dir("/tmp") {
        for entry in entries.flatten() {
            let name = entry.file_name();
            if name.to_string_lossy().starts_with("pulse-") {
                let candidate = entry.path().join("native");
                if candidate.exists() {
                    return Some(candidate.to_string_lossy().to_string());
                }
            }
        }
    }
    for sys_sock in ["/run/pulse/native", "/var/run/pulse/native"] {
        if Path::new(sys_sock).exists() {
            return Some(sys_sock.to_string());
        }
    }
    None
}

fn run_pactl(sock: &str, args: &[&str]) -> Option<String> {
    let out = Command::new("pactl")
        .env("PULSE_SERVER", format!("unix:{sock}"))
        .args(args)
        .output()
        .ok()?;
    Some(String::from_utf8_lossy(&out.stdout).to_string())
}

fn ensure_pulse_bluetooth() {
    let Some(sock) = find_pulse_socket() else {
        return;
    };
    let Some(modules_out) = run_pactl(&sock, &["list", "modules", "short"]) else {
        return;
    };

    if !modules_out.contains("module-bluetooth-discover") {
        let _ = run_pactl(&sock, &["load-module", "module-bluetooth-discover", "headset=native"]);
    }
    if !modules_out.contains("module-bluetooth-policy") {
        let _ = run_pactl(&sock, &["load-module", "module-bluetooth-policy"]);
    }

    // Ensure any connected bluez_card is on a2dp_source rather than off.
    if let Some(cards_out) = run_pactl(&sock, &["list", "cards"]) {
        let mut cur_name: Option<String> = None;
        let mut has_a2dp_source = false;
        let mut active_is_off = false;
        for line in cards_out.lines().chain(std::iter::once("Card #")) {
            let trimmed = line.trim();
            if line.starts_with("Card #") {
                if let Some(ref cname) = cur_name {
                    if cname.starts_with("bluez_card.") && has_a2dp_source && active_is_off {
                        println!("[BT-Audio] Переключаю {cname} в профиль a2dp_source");
                        let _ = run_pactl(&sock, &["set-card-profile", cname, "a2dp_source"]);
                    }
                }
                cur_name = None;
                has_a2dp_source = false;
                active_is_off = false;
            } else if let Some(n) = trimmed.strip_prefix("Name:") {
                cur_name = Some(n.trim().to_string());
            } else if trimmed.starts_with("a2dp_source:") {
                has_a2dp_source = true;
            } else if let Some(prof) = trimmed.strip_prefix("Active Profile:") {
                active_is_off = prof.trim() == "off";
            }
        }
    }

    // Ensure every live bluez_source has a loopback into master sink.
    let mut active_bt_sources: Vec<String> = Vec::new();
    if let Some(sources_out) = run_pactl(&sock, &["list", "sources", "short"]) {
        for line in sources_out.lines() {
            let cols: Vec<&str> = line.split_whitespace().collect();
            if let Some(&src_name) = cols.get(1) {
                if src_name.starts_with("bluez_source.") {
                    active_bt_sources.push(src_name.to_string());
                }
            }
        }
    }

    if let Some(mods_refreshed) = run_pactl(&sock, &["list", "modules", "short"]) {
        for src in &active_bt_sources {
            let already = mods_refreshed
                .lines()
                .any(|l| l.contains("module-loopback") && l.contains(src));
            if !already {
                println!("[BT-Audio] Подключаю loopback {src} -> master");
                let src_arg = format!("source={src}");
                let _ = run_pactl(
                    &sock,
                    &[
                        "load-module",
                        "module-loopback",
                        &src_arg,
                        "sink=master",
                        "latency_msec=60",
                    ],
                );
            }
        }
        // Clean up stale bluez loopback modules after phone disconnect.
        for line in mods_refreshed.lines() {
            if line.contains("module-loopback") && line.contains("bluez_source.") {
                let still_active = active_bt_sources.iter().any(|s| line.contains(s));
                if !still_active {
                    if let Some(id_str) = line.split_whitespace().next() {
                        let _ = run_pactl(&sock, &["unload-module", id_str]);
                    }
                }
            }
        }
    }
}

async fn set_bluez_prop(conn: &Connection, path: &str, iface: &str, prop: &str, val: ZValue<'_>) {
    let _ = conn
        .call_method(
            Some("org.bluez"),
            path,
            Some("org.freedesktop.DBus.Properties"),
            "Set",
            &(iface, prop, val),
        )
        .await;
}

async fn trust_bluez_device(conn: &Connection, device_path: &str) {
    set_bluez_prop(conn, device_path, "org.bluez.Device1", "Trusted", ZValue::Bool(true)).await;
}

#[derive(Clone, Debug, serde::Serialize)]
struct BtDeviceEntry {
    path: String,
    mac: String,
    name: String,
    paired: bool,
    trusted: bool,
    connected: bool,
    a2dp: bool,
}

async fn list_bluez_devices(conn: &Connection) -> (bool, bool, bool, String, String, Vec<BtDeviceEntry>) {
    let mut powered = false;
    let mut discoverable = false;
    let mut pairable = false;
    let mut alias = default_bt_name().to_string();
    let mut mac = String::new();
    let mut devs = Vec::new();

    let proxy = match Proxy::new(conn, "org.bluez", "/", "org.freedesktop.DBus.ObjectManager").await {
        Ok(p) => p,
        Err(_) => return (powered, discoverable, pairable, alias, mac, devs),
    };
    type ManagedObjects = HashMap<OwnedObjectPath, HashMap<String, HashMap<String, OwnedValue>>>;
    let objs: ManagedObjects = match proxy.call("GetManagedObjects", &()).await {
        Ok(o) => o,
        Err(_) => return (powered, discoverable, pairable, alias, mac, devs),
    };

    for (path, ifaces) in objs {
        let p_str = path.as_str();
        if let Some(ad) = ifaces.get("org.bluez.Adapter1") {
            if let Some(v) = ad.get("Powered").and_then(|x| bool::try_from(x).ok()) {
                powered = v;
            }
            if let Some(v) = ad.get("Discoverable").and_then(|x| bool::try_from(x).ok()) {
                discoverable = v;
            }
            if let Some(v) = ad.get("Pairable").and_then(|x| bool::try_from(x).ok()) {
                pairable = v;
            }
            if let Some(v) = ad.get("Alias").and_then(|x| <&str>::try_from(x).ok()) {
                if !v.is_empty() {
                    alias = v.to_string();
                }
            }
            if let Some(v) = ad.get("Address").and_then(|x| <&str>::try_from(x).ok()) {
                mac = v.to_string();
            }
        }
        if let Some(dev) = ifaces.get("org.bluez.Device1") {
            let d_paired = dev.get("Paired").and_then(|x| bool::try_from(x).ok()).unwrap_or(false);
            let d_trusted = dev.get("Trusted").and_then(|x| bool::try_from(x).ok()).unwrap_or(false);
            let d_connected = dev.get("Connected").and_then(|x| bool::try_from(x).ok()).unwrap_or(false);
            if !d_paired && !d_connected {
                continue;
            }
            let d_mac = dev
                .get("Address")
                .and_then(|x| <&str>::try_from(x).ok())
                .map(str::to_string)
                .unwrap_or_else(|| mac_from_device_path(p_str));
            let d_name = dev
                .get("Alias")
                .or_else(|| dev.get("Name"))
                .and_then(|x| <&str>::try_from(x).ok())
                .map(str::to_string)
                .unwrap_or_else(|| d_mac.clone());
            let mut has_a2dp = false;
            if let Some(ZValue::Array(arr)) = dev.get("UUIDs").map(|v| &**v) {
                for item in arr.iter() {
                    if let ZValue::Str(s) = item {
                        if s.starts_with("0000110a") || s.starts_with("0000110b") {
                            has_a2dp = true;
                            break;
                        }
                    }
                }
            }
            devs.push(BtDeviceEntry {
                path: p_str.to_string(),
                mac: d_mac,
                name: d_name,
                paired: d_paired,
                trusted: d_trusted,
                connected: d_connected,
                a2dp: has_a2dp,
            });
        }
    }
    devs.sort_by(|a, b| (b.connected, b.paired, &a.name).cmp(&(a.connected, a.paired, &b.name)));
    (powered, discoverable, pairable, alias, mac, devs)
}

#[derive(Clone, Debug, Default)]
struct AvrcpState {
    control_path: Option<String>,
    player_path: Option<String>,
    status: String,
    track: String,
    artist: String,
}

fn avrcp_method_for(action: &str) -> Option<&'static str> {
    match action.trim().to_ascii_lowercase().as_str() {
        "play" | "resume" => Some("Play"),
        "pause" => Some("Pause"),
        "next" => Some("Next"),
        "prev" | "previous" => Some("Previous"),
        "stop" => Some("Stop"),
        _ => None,
    }
}

async fn inspect_avrcp_state(conn: &Connection) -> AvrcpState {
    let mut st = AvrcpState::default();
    let Ok(proxy) = Proxy::new(conn, "org.bluez", "/", "org.freedesktop.DBus.ObjectManager").await else {
        return st;
    };
    type ManagedObjects = HashMap<OwnedObjectPath, HashMap<String, HashMap<String, OwnedValue>>>;
    let Ok(objs) = proxy.call::<_, _, ManagedObjects>("GetManagedObjects", &()).await else {
        return st;
    };
    for (path, ifaces) in objs {
        let p_str = path.as_str();
        if let Some(dev) = ifaces.get("org.bluez.Device1") {
            let connected = dev.get("Connected").and_then(|x| bool::try_from(x).ok()).unwrap_or(false);
            if connected && ifaces.contains_key("org.bluez.MediaControl1") && st.control_path.is_none() {
                st.control_path = Some(p_str.to_string());
            }
        }
        if let Some(mp) = ifaces.get("org.bluez.MediaPlayer1") {
            st.player_path = Some(p_str.to_string());
            if let Some(v) = mp.get("Status").and_then(|x| <&str>::try_from(x).ok()) {
                st.status = v.to_string();
            }
            if let Some(ZValue::Dict(dict)) = mp.get("Track").map(|v| &**v) {
                for (k, v) in dict.iter() {
                    let ks = match k {
                        ZValue::Str(s) => s.as_str(),
                        _ => continue,
                    };
                    let vs = match v {
                        ZValue::Str(s) => s.as_str(),
                        _ => continue,
                    };
                    if ks == "Title" {
                        st.track = vs.to_string();
                    } else if ks == "Artist" {
                        st.artist = vs.to_string();
                    }
                }
            }
        }
    }
    st
}

async fn send_bt_avrcp(conn: &Connection, action: &str) -> bool {
    let Some(method) = avrcp_method_for(action) else {
        return false;
    };
    let av = inspect_avrcp_state(conn).await;
    if let Some(ref p) = av.player_path {
        if conn
            .call_method(Some("org.bluez"), p.as_str(), Some("org.bluez.MediaPlayer1"), method, &())
            .await
            .is_ok()
        {
            return true;
        }
    }
    if let Some(ref cp) = av.control_path {
        if conn
            .call_method(Some("org.bluez"), cp.as_str(), Some("org.bluez.MediaControl1"), method, &())
            .await
            .is_ok()
        {
            return true;
        }
    }
    false
}

fn is_yandex_start_action(action: &str) -> bool {
    matches!(action, "wave" | "liked" | "resume" | "radio_default")
        || action.starts_with("track:")
        || action.starts_with("wave:")
        || action.starts_with("radio:")
}

async fn apply_adapter_state(conn: &Connection, cfg: &BtConfig) {
    if cfg.enabled {
        // Recover Amlogic UART BT chip only if hci0 is somehow DOWN.
        if let Ok(out) = Command::new("hciconfig").arg("hci0").output() {
            if String::from_utf8_lossy(&out.stdout).contains("DOWN") {
                let _ = Command::new("/etc/init.d/S55hciattach.sh").arg("stop").status();
                sleep(Duration::from_millis(500)).await;
                let _ = Command::new("/etc/init.d/S55hciattach.sh").arg("start").status();
                sleep(Duration::from_secs(2)).await;
            }
        }
        set_bluez_prop(conn, "/org/bluez/hci0", "org.bluez.Adapter1", "Powered", ZValue::Bool(true)).await;
        set_bluez_prop(conn, "/org/bluez/hci0", "org.bluez.Adapter1", "PairableTimeout", ZValue::U32(0)).await;
        set_bluez_prop(conn, "/org/bluez/hci0", "org.bluez.Adapter1", "Pairable", ZValue::Bool(true)).await;
        set_bluez_prop(conn, "/org/bluez/hci0", "org.bluez.Adapter1", "DiscoverableTimeout", ZValue::U32(0)).await;
        set_bluez_prop(conn, "/org/bluez/hci0", "org.bluez.Adapter1", "Discoverable", ZValue::Bool(cfg.discoverable)).await;
        set_bluez_prop(conn, "/org/bluez/hci0", "org.bluez.Adapter1", "Alias", ZValue::from(cfg.alias.as_str())).await;

        let _ = Command::new("hciconfig").args(["hci0", "class", "0x200414"]).status();
        let _ = Command::new("hciconfig").args(["hci0", "sspmode", "1"]).status();
        let _ = Command::new("hciconfig").args(["hci0", "name", &cfg.alias]).status();
        let scan_mode = if cfg.discoverable { "piscan" } else { "pscan" };
        let _ = Command::new("hciconfig").args(["hci0", scan_mode]).status();
    } else {
        let (_, _, _, _, _, devs) = list_bluez_devices(conn).await;
        for d in devs {
            if d.connected {
                let _ = conn.call_method(Some("org.bluez"), d.path.as_str(), Some("org.bluez.Device1"), "Disconnect", &()).await;
            }
        }
        // Keep Powered=true on Amlogic sdio_bt so hci0 doesn't lose UART firmware init;
        // turn off Discoverable, Pairable, and scan modes instead.
        set_bluez_prop(conn, "/org/bluez/hci0", "org.bluez.Adapter1", "Discoverable", ZValue::Bool(false)).await;
        set_bluez_prop(conn, "/org/bluez/hci0", "org.bluez.Adapter1", "Pairable", ZValue::Bool(false)).await;
        let _ = Command::new("hciconfig").args(["hci0", "noscan"]).status();
    }
}

struct BtAgent {
    conn: Connection,
}

#[interface(name = "org.bluez.Agent1")]
impl BtAgent {
    async fn release(&self) {
        println!("[BT-Agent] Agent released");
    }

    async fn request_pin_code(&self, device: ObjectPath<'_>) -> zbus::fdo::Result<String> {
        println!("[BT-Agent] RequestPinCode: {device}");
        trust_bluez_device(&self.conn, device.as_str()).await;
        Ok("0000".to_string())
    }

    async fn display_pin_code(&self, device: ObjectPath<'_>, pincode: &str) -> zbus::fdo::Result<()> {
        println!("[BT-Agent] DisplayPinCode {device}: {pincode}");
        trust_bluez_device(&self.conn, device.as_str()).await;
        Ok(())
    }

    async fn request_passkey(&self, device: ObjectPath<'_>) -> zbus::fdo::Result<u32> {
        println!("[BT-Agent] RequestPasskey: {device}");
        trust_bluez_device(&self.conn, device.as_str()).await;
        Ok(0)
    }

    async fn display_passkey(&self, device: ObjectPath<'_>, passkey: u32, _entered: u16) -> zbus::fdo::Result<()> {
        println!("[BT-Agent] DisplayPasskey {device}: {passkey}");
        trust_bluez_device(&self.conn, device.as_str()).await;
        Ok(())
    }

    async fn request_confirmation(&self, device: ObjectPath<'_>, passkey: u32) -> zbus::fdo::Result<()> {
        println!("[BT-Agent] Auto-confirming JustWorks pairing {device} ({passkey:06})");
        trust_bluez_device(&self.conn, device.as_str()).await;
        Ok(())
    }

    async fn request_authorization(&self, device: ObjectPath<'_>) -> zbus::fdo::Result<()> {
        println!("[BT-Agent] Auto-authorizing device {device}");
        trust_bluez_device(&self.conn, device.as_str()).await;
        Ok(())
    }

    async fn authorize_service(&self, device: ObjectPath<'_>, uuid: &str) -> zbus::fdo::Result<()> {
        println!("[BT-Agent] Auto-authorizing service {uuid} for {device}");
        trust_bluez_device(&self.conn, device.as_str()).await;
        Ok(())
    }

    async fn cancel(&self) {
        println!("[BT-Agent] Pairing canceled");
    }
}

struct SharedFd(RawFd);

impl Drop for SharedFd {
    fn drop(&mut self) {
        unsafe { libc::close(self.0); }
    }
}

struct FdReader {
    fd: Arc<SharedFd>,
}

impl std::io::Read for FdReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = unsafe { libc::read(self.fd.0, buf.as_mut_ptr() as *mut libc::c_void, buf.len()) };
        if n < 0 {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(n as usize)
        }
    }
}

fn write_all_fd(fd: RawFd, data: &[u8]) -> std::io::Result<()> {
    let mut off = 0usize;
    while off < data.len() {
        let n = unsafe {
            libc::write(
                fd,
                data[off..].as_ptr() as *const libc::c_void,
                data.len() - off,
            )
        };
        if n < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if n == 0 {
            return Err(std::io::Error::new(std::io::ErrorKind::WriteZero, "eof"));
        }
        off += n as usize;
    }
    Ok(())
}

struct BtSppProfile {
    shared: SharedState,
}

#[interface(name = "org.bluez.Profile1")]
impl BtSppProfile {
    async fn release(&self) {
        println!("[BT-SPP] Profile released");
    }

    async fn new_connection(
        &self,
        device: ObjectPath<'_>,
        fd: OwnedFd,
        _fd_properties: HashMap<String, OwnedValue>,
    ) -> zbus::fdo::Result<()> {
        let raw_orig = fd.as_raw_fd();
        let dup_fd = unsafe { libc::dup(raw_orig) };
        if dup_fd < 0 {
            return Err(zbus::fdo::Error::Failed("dup failed".into()));
        }
        unsafe {
            let flags = libc::fcntl(dup_fd, libc::F_GETFL);
            if flags >= 0 {
                libc::fcntl(dup_fd, libc::F_SETFL, flags & !libc::O_NONBLOCK);
            }
        }
        let cid = self.shared.client_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let mac = mac_from_device_path(device.as_str());
        println!("[BT-SPP] Client #{cid} connected from {mac} ({device})");

        let shared = self.shared.clone();
        let dev_path = device.to_string();
        tokio::spawn(async move {
            trust_bluez_device(&shared.conn, &dev_path).await;
            handle_spp_session(cid, dup_fd, shared).await;
            println!("[BT-SPP] Client #{cid} disconnected");
        });
        Ok(())
    }

    async fn request_disconnection(&self, device: ObjectPath<'_>) -> zbus::fdo::Result<()> {
        println!("[BT-SPP] RequestDisconnection for {device}");
        Ok(())
    }
}

async fn handle_spp_session(cid: u64, raw_fd: RawFd, shared: SharedState) {
    let fd = Arc::new(SharedFd(raw_fd));
    let reader_fd = fd.clone();
    let (line_tx, mut line_rx) = mpsc::unbounded_channel::<Option<String>>();

    std::thread::spawn(move || {
        let mut br = BufReader::new(FdReader { fd: reader_fd });
        let mut line = String::new();
        loop {
            line.clear();
            match br.read_line(&mut line) {
                Ok(0) => {
                    let _ = line_tx.send(None);
                    break;
                }
                Ok(_) => {
                    let trimmed = line.trim_end_matches(['\r', '\n']).to_string();
                    if line_tx.send(Some(trimmed)).is_err() {
                        break;
                    }
                }
                Err(_) => {
                    let _ = line_tx.send(None);
                    break;
                }
            }
        }
    });

    // Dedicated writer task so slow commands (SCAN, WIFI, OTA_CHECK, ALICE|ask)
    // never block PING/VOL/light replies.
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();
    let writer_fd = fd.clone();
    let writer_task = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            let mut payload = msg.into_bytes();
            payload.push(b'\n');
            let raw = writer_fd.0;
            let ok = tokio::task::spawn_blocking(move || write_all_fd(raw, &payload))
                .await
                .ok()
                .and_then(|r| r.ok())
                .is_some();
            if !ok {
                unsafe { libc::shutdown(writer_fd.0, libc::SHUT_RDWR); }
                break;
            }
        }
    });

    let cmd_sem = Arc::new(Semaphore::new(8));
    while let Some(Some(cmd)) = line_rx.recv().await {
        let trimmed = cmd.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.starts_with("PING") {
            let _ = out_tx.send(format!("PONG|{}", read_hostname()));
            continue;
        }
        if trimmed == "REBOOT" {
            let _ = out_tx.send("REBOOT_OK".to_string());
            sleep(Duration::from_millis(450)).await;
            let _ = Command::new("sync").status();
            let _ = Command::new("reboot").status();
            break;
        }
        let cmd_owned = trimmed.to_string();
        let sh = shared.clone();
        let tx = out_tx.clone();
        let sem = cmd_sem.clone();
        tokio::spawn(async move {
            let Ok(_permit) = sem.acquire_owned().await else { return };
            let replies = execute_spp_command(&cmd_owned, &sh).await;
            for rep in replies {
                if tx.send(rep).is_err() {
                    break;
                }
            }
        });
    }

    drop(out_tx);
    let _ = writer_task.await;
    let _ = cid;
    unsafe { libc::shutdown(fd.0, libc::SHUT_RDWR); }
}

fn wifi_status_fields() -> (String, String, String) {
    let ip = Command::new("ip")
        .args(["-4", "addr", "show", "wlan0"])
        .output()
        .ok()
        .and_then(|o| {
            String::from_utf8_lossy(&o.stdout)
                .lines()
                .find_map(|l| l.trim().strip_prefix("inet "))
                .and_then(|r| r.split('/').next())
                .map(str::to_string)
        })
        .unwrap_or_default();

    let wpa_out = Command::new("wpa_cli")
        .args(["-i", "wlan0", "status"])
        .output()
        .ok()
        .map(|o| String::from_utf8_lossy(&o.stdout).to_string())
        .unwrap_or_default();

    let mut state = String::new();
    let mut ssid = String::new();
    for line in wpa_out.lines() {
        if let Some(v) = line.strip_prefix("wpa_state=") {
            state = v.trim().to_string();
        } else if let Some(v) = line.strip_prefix("ssid=") {
            ssid = v.trim().to_string();
        }
    }
    (ip, state, ssid)
}

fn read_hostname() -> String {
    fs::read_to_string("/etc/hostname")
        .or_else(|_| fs::read_to_string("/proc/sys/kernel/hostname"))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "capsula-mini".to_string())
}

fn read_yandex_account_summary() -> (bool, String) {
    for p in CREDENTIAL_PATHS {
        if let Ok(raw) = fs::read_to_string(p) {
            if let Ok(v) = serde_json::from_str::<Value>(&raw) {
                let has_tok = v.get("access_token").and_then(Value::as_str).is_some_and(|t| !t.is_empty());
                if has_tok {
                    let name = v
                        .get("first_name")
                        .or_else(|| v.get("display_name"))
                        .and_then(Value::as_str)
                        .unwrap_or("Яндекс пользователь")
                        .to_string();
                    return (true, name);
                }
            }
        }
    }
    (false, String::new())
}

async fn send_alice_ipc(cmd: &str) -> Option<String> {
    let stream = timeout(Duration::from_secs(3), UnixStream::connect(ALICE_CONTROL_SOCK))
        .await
        .ok()?
        .ok()?;
    let (r, mut w) = stream.into_split();
    timeout(Duration::from_secs(2), w.write_all(format!("{cmd}\n").as_bytes()))
        .await
        .ok()?
        .ok()?;
    let mut reader = TokioBufReader::new(r);
    let mut resp = String::new();
    timeout(Duration::from_secs(12), reader.read_line(&mut resp))
        .await
        .ok()?
        .ok()?;
    Some(resp.trim_end_matches(['\r', '\n']).to_string())
}

fn save_yandex_credentials(json_str: &str) -> Result<()> {
    let val: Value = serde_json::from_str(json_str).context("invalid JSON")?;
    let tok = val.get("access_token").and_then(Value::as_str).unwrap_or("");
    if tok.is_empty() {
        anyhow::bail!("missing access_token");
    }
    for path in CREDENTIAL_PATHS {
        if let Some(p) = Path::new(path).parent() {
            let _ = fs::create_dir_all(p);
        }
        let _ = fs::write(path, format!("{json_str}\n"));
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    }
    let _ = fs::remove_file(PLAYER_STATE_PATH);
    let _ = Command::new("killall").args(["-9", "capsula-yandex", "capsula-alice"]).status();
    let _ = Command::new("/usr/bin/capsula-alice-launcher.sh").spawn();
    Ok(())
}

async fn build_bt_status_json(shared: &SharedState) -> Value {
    let cfg = shared.config.lock().await.clone();
    let (powered, discoverable, pairable, alias, mac, devs) = list_bluez_devices(&shared.conn).await;
    let a2dp_connected = devs.iter().any(|d| d.connected && d.a2dp);
    let av = if a2dp_connected {
        inspect_avrcp_state(&shared.conn).await
    } else {
        AvrcpState::default()
    };
    json!({
        "enabled": cfg.enabled,
        "powered": powered && cfg.enabled,
        "discoverable": discoverable,
        "pairable": pairable,
        "name": alias,
        "mac": mac,
        "a2dp_connected": a2dp_connected,
        "bt_status": av.status,
        "bt_track": av.track,
        "bt_artist": av.artist,
        "devices": devs,
    })
}

async fn build_sys_info_json(shared: &SharedState) -> Value {
    let (ip, wpa_state, ssid) = wifi_status_fields();
    let hostname = read_hostname();
    let (y_bound, y_user) = read_yandex_account_summary();
    let ota_version = fs::read_to_string("/data/ota/current_version")
        .ok()
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|| "unknown".to_string());
    let ota_last = fs::read_to_string("/data/ota/last_result")
        .ok()
        .map(|s| s.trim().to_string())
        .unwrap_or_default();

    let player_state: Value = fs::read_to_string(PLAYER_STATE_PATH)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or(Value::Null);

    let alice_state: Value = send_alice_ipc("STATUS")
        .await
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_else(|| json!({}));

    let bt = build_bt_status_json(shared).await;
    json!({
        "ip": ip,
        "ssid": ssid,
        "wpa_state": wpa_state,
        "hostname": hostname,
        "yandex_bound": y_bound,
        "yandex_user": y_user,
        "ota_version": ota_version,
        "ota_last": ota_last,
        "bt": bt,
        "player": player_state,
        "alice": alice_state,
    })
}

async fn execute_spp_command(cmd: &str, shared: &SharedState) -> Vec<String> {
    if cmd.starts_with("PING") {
        return vec![format!("PONG|{}", read_hostname())];
    }

    if cmd == "STATUS" {
        let (ip, state, ssid) = wifi_status_fields();
        let (bound, _) = read_yandex_account_summary();
        return vec![format!(
            "STATUS|{ip}|{state}|{}|{}|{}",
            if bound { "yes" } else { "no" },
            read_hostname(),
            b64_enc(&ssid)
        )];
    }

    if cmd == "SCAN" {
        let _ = Command::new("wpa_cli").args(["-i", "wlan0", "scan"]).status();
        sleep(Duration::from_millis(2200)).await;
        let mut out = vec!["SCAN_BEGIN".to_string()];
        if let Ok(res) = Command::new("wpa_cli").args(["-i", "wlan0", "scan_results"]).output() {
            let txt = String::from_utf8_lossy(&res.stdout);
            let mut seen = Vec::new();
            for line in txt.lines().skip(1) {
                let parts: Vec<&str> = line.splitn(5, '\t').collect();
                if parts.len() == 5 {
                    let s = parts[4].trim();
                    if !s.is_empty() && !seen.iter().any(|x| x == s) {
                        seen.push(s.to_string());
                        out.push(format!("SSID|{}", b64_enc(s)));
                    }
                }
            }
        }
        out.push("SCAN_END".to_string());
        return out;
    }

    if let Some(rest) = cmd.strip_prefix("WIFI|") {
        let parts: Vec<&str> = rest.splitn(2, '|').collect();
        let ssid = parts.first().and_then(|s| b64_dec(s)).unwrap_or_default();
        let pass = parts.get(1).and_then(|s| b64_dec(s)).unwrap_or_default();
        if ssid.trim().is_empty() {
            return vec![format!("WIFI_FAIL|{}", b64_enc("empty_ssid"))];
        }
        let conf = build_wpa_supplicant_conf(ssid.trim(), &pass);
        if let Err(e) = fs::write("/etc/wpa_supplicant.conf", conf) {
            return vec![format!("WIFI_FAIL|{}", b64_enc(&e.to_string()))];
        }
        let _ = Command::new("wpa_cli").args(["-i", "wlan0", "reconfigure"]).status();
        let _ = Command::new("wpa_cli").args(["-i", "wlan0", "reconnect"]).status();
        let mut last_state = String::new();
        let mut last_ip = String::new();
        for _ in 0..14 {
            sleep(Duration::from_millis(500)).await;
            let (ip, state, _) = wifi_status_fields();
            last_state = state;
            last_ip = ip;
            if last_state == "COMPLETED" && !last_ip.is_empty() {
                break;
            }
        }
        return vec![format!("WIFI_OK|{last_state}|{last_ip}")];
    }

    if cmd == "YANDEX_START" {
        let res = shared
            .http
            .post("https://oauth.yandex.ru/device/code")
            .form(&[("client_id", CLIENT_ID), ("device_name", "CapsuleMiniAlice")])
            .send()
            .await;
        let Ok(resp) = res else {
            return vec!["YANDEX_FAIL|network".to_string()];
        };
        let Ok(json) = resp.json::<Value>().await else {
            return vec!["YANDEX_FAIL|json".to_string()];
        };
        let user_code = json.get("user_code").and_then(Value::as_str).unwrap_or("").to_string();
        let dev_code = json.get("device_code").and_then(Value::as_str).unwrap_or("").to_string();
        let interval = json.get("interval").and_then(Value::as_u64).unwrap_or(5).max(3);
        if user_code.is_empty() || dev_code.is_empty() {
            return vec!["YANDEX_FAIL|code_request".to_string()];
        }
        let _ = fs::write("/tmp/capsule-bt-yandex.user", &user_code);
        let _ = fs::write("/tmp/capsule-bt-yandex.state", "PENDING");

        let mut guard = shared.yandex_poll.lock().await;
        if let Some(old) = guard.take() {
            old.abort();
        }
        let http = shared.http.clone();
        *guard = Some(tokio::spawn(async move {
            for _ in 0..90 {
                sleep(Duration::from_secs(interval)).await;
                let Ok(resp) = http
                    .post("https://oauth.yandex.ru/token")
                    .form(&[
                        ("grant_type", "device_code"),
                        ("code", dev_code.as_str()),
                        ("client_id", CLIENT_ID),
                        ("client_secret", CLIENT_SECRET),
                    ])
                    .send()
                    .await
                else {
                    continue;
                };
                let Ok(tok_json) = resp.json::<Value>().await else {
                    continue;
                };
                if let Some(access) = tok_json.get("access_token").and_then(Value::as_str) {
                    let refresh = tok_json.get("refresh_token").and_then(Value::as_str).unwrap_or("");
                    let mut uname = "Пользователь".to_string();
                    if let Ok(u_resp) = http
                        .get("https://login.yandex.ru/info?format=json")
                        .header("Authorization", format!("OAuth {access}"))
                        .send()
                        .await
                    {
                        if let Ok(uj) = u_resp.json::<Value>().await {
                            if let Some(n) = uj.get("first_name").or_else(|| uj.get("display_name")).and_then(Value::as_str) {
                                if !n.is_empty() {
                                    uname = n.to_string();
                                }
                            }
                        }
                    }
                    let creds = json!({
                        "access_token": access,
                        "refresh_token": refresh,
                        "first_name": uname,
                        "expires_in": 31536000
                    });
                    if save_yandex_credentials(&creds.to_string()).is_ok() {
                        let _ = fs::write("/tmp/capsule-bt-yandex.state", format!("OK|{uname}"));
                    }
                    return;
                }
                if let Some(err) = tok_json.get("error").and_then(Value::as_str) {
                    if err != "authorization_pending" {
                        let _ = fs::write("/tmp/capsule-bt-yandex.state", format!("ERROR|{err}"));
                        return;
                    }
                }
            }
        }));
        return vec![format!(
            "YANDEX_CODE|{}|{}",
            b64_enc(&user_code),
            b64_enc("https://ya.ru/device")
        )];
    }

    if cmd == "YANDEX_CHECK" {
        let state_str = fs::read_to_string("/tmp/capsule-bt-yandex.state").ok();
        let (code, payload) = if let Some(st) = state_str {
            let mut it = st.trim().splitn(2, '|');
            let c = it.next().unwrap_or("NONE").to_string();
            let mut p = it.next().unwrap_or("").to_string();
            if c == "PENDING" || p.is_empty() {
                if let Ok(u) = fs::read_to_string("/tmp/capsule-bt-yandex.user") {
                    p = u.trim().to_string();
                }
            }
            (c, p)
        } else {
            let (bound, name) = read_yandex_account_summary();
            if bound {
                ("OK".to_string(), name)
            } else {
                ("NONE".to_string(), String::new())
            }
        };
        return vec![format!("YANDEX_STATE|{code}|{}", b64_enc(&payload))];
    }

    if cmd == "YANDEX_RESET" {
        if let Some(h) = shared.yandex_poll.lock().await.take() {
            h.abort();
        }
        for p in CREDENTIAL_PATHS {
            let _ = fs::remove_file(p);
        }
        for p in [
            "/data/capsula-hub/credentials.json",
            "/data/yandex_credentials.json",
            "/tmp/yandex_credentials.json",
        ] {
            let _ = fs::remove_file(p);
        }
        let _ = fs::remove_file(PLAYER_STATE_PATH);
        let _ = fs::remove_file("/tmp/capsule-bt-yandex.state");
        let _ = fs::remove_file("/tmp/capsule-bt-yandex.user");
        let _ = Command::new("killall").args(["-9", "capsula-yandex", "capsula-alice"]).status();
        let _ = Command::new("/usr/bin/capsula-alice-launcher.sh").spawn();
        return vec!["YANDEX_RESET_OK".to_string()];
    }

    if let Some(b64) = cmd.strip_prefix("YANDEX|") {
        let Some(raw_json) = b64_dec(b64) else {
            return vec!["YANDEX_FAIL|bad_b64".to_string()];
        };
        return match save_yandex_credentials(&raw_json) {
            Ok(()) => vec!["YANDEX_OK".to_string()],
            Err(_) => vec!["YANDEX_FAIL|bad_json".to_string()],
        };
    }

    if cmd == "REBOOT" {
        return vec!["REBOOT_OK".to_string()];
    }

    if cmd == "PC_GET" {
        let cfg = capsula_lib::config::AppConfig::load_or_create(Path::new(capsula_lib::config::CONFIG_PATH))
            .unwrap_or_default();
        let payload = serde_json::json!({
            "mac": cfg.mac,
            "broadcast": cfg.broadcast,
            "port": cfg.port,
            "deskctl_url": cfg.deskctl_url,
            "deskctl_api_key": cfg.deskctl_api_key,
            "apps": cfg.apps,
        });
        return vec![format!("PC_CONFIG|{}", b64_enc(&payload.to_string()))];
    }

    if let Some(b64) = cmd.strip_prefix("PC_SET|") {
        let Some(raw) = b64_dec(b64) else {
            return vec!["PC_ERR|Некорректный base64".to_string()];
        };
        let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) else {
            return vec!["PC_ERR|Некорректный JSON".to_string()];
        };
        let cfg_path = Path::new(capsula_lib::config::CONFIG_PATH);
        let mut cfg = capsula_lib::config::AppConfig::load_or_create(cfg_path).unwrap_or_default();
        if let Some(s) = val.get("mac").and_then(|v| v.as_str()) {
            cfg.mac = s.to_string();
        }
        if let Some(s) = val.get("broadcast").and_then(|v| v.as_str()) {
            cfg.broadcast = s.to_string();
        }
        if let Some(p) = val.get("port").and_then(|v| v.as_u64()) {
            cfg.port = p as u16;
        }
        if let Some(s) = val.get("deskctl_url").and_then(|v| v.as_str()) {
            cfg.deskctl_url = s.to_string();
        }
        if let Some(s) = val.get("deskctl_api_key").and_then(|v| v.as_str()) {
            cfg.deskctl_api_key = s.to_string();
        }
        if let Some(apps_val) = val.get("apps") {
            if let Ok(apps) = serde_json::from_value::<Vec<capsula_lib::config::PcApp>>(apps_val.clone()) {
                cfg.apps = apps;
            }
        }
        if let Err(e) = cfg.validate() {
            return vec![format!("PC_ERR|{e}")];
        }
        return match capsula_lib::config::save(cfg_path, &cfg) {
            Ok(()) => vec!["PC_SAVED|ok".to_string()],
            Err(e) => vec![format!("PC_ERR|{e}")],
        };
    }

    // --- Extended App Control Protocol ---
    if cmd == "SYS_INFO" {
        let info = build_sys_info_json(shared).await;
        return vec![format!("SYS_INFO|{}", b64_enc(&info.to_string()))];
    }

    if cmd == "BT_STATUS" {
        let st = build_bt_status_json(shared).await;
        return vec![format!("BT_STATUS|{}", b64_enc(&st.to_string()))];
    }

    if let Some(rest) = cmd.strip_prefix("BT_SET|") {
        let parts: Vec<&str> = rest.splitn(2, '|').collect();
        if parts.len() == 2 {
            let val = matches!(parts[1], "1" | "true" | "on");
            let mut cfg = shared.config.lock().await;
            match parts[0] {
                "enabled" => {
                    cfg.enabled = val;
                    write_flag_bool(BT_ENABLED_FILE, val);
                }
                "discoverable" => {
                    cfg.discoverable = val;
                    if val {
                        cfg.enabled = true;
                        write_flag_bool(BT_ENABLED_FILE, true);
                    }
                    write_flag_bool(BT_DISC_FILE, val);
                }
                _ => {}
            }
            let clone = cfg.clone();
            drop(cfg);
            apply_adapter_state(&shared.conn, &clone).await;
            if clone.enabled {
                ensure_pulse_bluetooth();
            }
        }
        let st = build_bt_status_json(shared).await;
        return vec![format!("BT_STATUS|{}", b64_enc(&st.to_string()))];
    }

    if let Some(b64_name) = cmd.strip_prefix("BT_RENAME|") {
        if let Some(new_name) = b64_dec(b64_name) {
            let clean: String = new_name.chars().filter(|c| !c.is_control()).take(32).collect();
            let clean = clean.trim();
            if !clean.is_empty() {
                let _ = fs::write(BT_NAME_FILE, format!("{clean}\n"));
                let mut cfg = shared.config.lock().await;
                cfg.alias = clean.to_string();
                let clone = cfg.clone();
                drop(cfg);
                apply_adapter_state(&shared.conn, &clone).await;
            }
        }
        let st = build_bt_status_json(shared).await;
        return vec![format!("BT_STATUS|{}", b64_enc(&st.to_string()))];
    }

    if let Some(mac) = cmd.strip_prefix("BT_CONNECT|").map(str::trim) {
        let dev_path = format!("/org/bluez/hci0/dev_{}", mac.replace(':', "_"));
        let res = shared
            .conn
            .call_method(Some("org.bluez"), dev_path.as_str(), Some("org.bluez.Device1"), "Connect", &())
            .await;
        if res.is_ok() {
            ensure_pulse_bluetooth();
        }
        let msg = if res.is_ok() { "ok" } else { "err" };
        let st = build_bt_status_json(shared).await;
        return vec![
            format!("BT_ACTION|{msg}|{}", b64_enc(mac)),
            format!("BT_STATUS|{}", b64_enc(&st.to_string())),
        ];
    }

    if let Some(mac) = cmd.strip_prefix("BT_DISCONNECT|").map(str::trim) {
        let dev_path = format!("/org/bluez/hci0/dev_{}", mac.replace(':', "_"));
        let res = shared
            .conn
            .call_method(Some("org.bluez"), dev_path.as_str(), Some("org.bluez.Device1"), "Disconnect", &())
            .await;
        let msg = if res.is_ok() { "ok" } else { "err" };
        let st = build_bt_status_json(shared).await;
        return vec![
            format!("BT_ACTION|{msg}|{}", b64_enc(mac)),
            format!("BT_STATUS|{}", b64_enc(&st.to_string())),
        ];
    }

    if let Some(mac) = cmd.strip_prefix("BT_REMOVE|").map(str::trim) {
        let dev_path = format!("/org/bluez/hci0/dev_{}", mac.replace(':', "_"));
        if let Ok(op) = ObjectPath::try_from(dev_path.as_str()) {
            let _ = shared
                .conn
                .call_method(Some("org.bluez"), "/org/bluez/hci0", Some("org.bluez.Adapter1"), "RemoveDevice", &(op,))
                .await;
        }
        let st = build_bt_status_json(shared).await;
        return vec![format!("BT_STATUS|{}", b64_enc(&st.to_string()))];
    }

    if let Some(action) = cmd.strip_prefix("BT_MEDIA|").map(str::trim) {
        let ok = send_bt_avrcp(&shared.conn, action).await;
        let msg = if ok { "ok" } else { "err" };
        let st = build_bt_status_json(shared).await;
        return vec![
            format!("BT_ACTION|{msg}|{}", b64_enc(action)),
            format!("BT_STATUS|{}", b64_enc(&st.to_string())),
        ];
    }

    if let Some(b64_f) = cmd.strip_prefix("RADIO_LIST|") {
        let resp = send_alice_ipc(&format!("RADIO_LIST|{b64_f}")).await.unwrap_or_else(|| "[]".into());
        return vec![format!("RADIO_LIST|{}", b64_enc(&resp))];
    }

    if let Some(action) = cmd.strip_prefix("MEDIA|") {
        if is_yandex_start_action(action) {
            let av = inspect_avrcp_state(&shared.conn).await;
            if av.status == "playing" {
                let _ = send_bt_avrcp(&shared.conn, "pause").await;
            }
        }
        let alice_status: Option<Value> = if matches!(action, "pause" | "resume" | "next" | "prev" | "stop") {
            send_alice_ipc("STATUS").await.and_then(|s| serde_json::from_str(&s).ok())
        } else {
            None
        };
        let ipc_res = send_alice_ipc(&format!("MEDIA|{action}")).await;
        if let Some(ref st) = alice_status {
            let y_radio = st.get("radio_active").and_then(Value::as_bool).unwrap_or(false);
            let y_music = st.get("music_playing").and_then(Value::as_bool).unwrap_or(false);
            if !y_radio && !y_music && avrcp_method_for(action).is_some() {
                let _ = send_bt_avrcp(&shared.conn, action).await;
            }
        }
        if ipc_res.is_none() {
            // Direct fallback to Yandex FIFO if capsula-alice control socket unavailable
            if let Ok(mut f) = OpenOptions::new().write(true).open(YANDEX_FIFO) {
                use std::io::Write;
                let mapped = if let Some(b64q) = action.strip_prefix("track:") {
                    format!("track:{}", b64_dec(b64q).unwrap_or_default())
                } else if let Some(b64q) = action.strip_prefix("wave:") {
                    format!("wave:{}", b64_dec(b64q).unwrap_or_default())
                } else {
                    action.to_string()
                };
                let _ = writeln!(f, "{mapped}");
            }
        }
        return vec![format!("MEDIA_OK|{}", ipc_res.unwrap_or_else(|| action.to_string()))];
    }

    if let Some(vol_str) = cmd.strip_prefix("VOL|") {
        if let Ok(v) = vol_str.trim().parse::<u32>() {
            let v = v.min(100);
            if send_alice_ipc(&format!("VOL|{v}")).await.is_none() {
                if let Some(sock) = find_pulse_socket() {
                    if is_base_capsule() {
                        let _ = run_pactl(&sock, &["set-sink-volume", "master", "65536"]);
                        let pa_raw: u32 = if v == 0 {
                            0
                        } else {
                            let db = if v <= 10 {
                                -39.22 + (v as f32) * 1.222
                            } else {
                                -27.0 + ((v as f32 - 10.0) / 90.0) * 27.0
                            };
                            (65536.0f32 * 10.0f32.powf(db / 60.0)).round().clamp(1.0, 65536.0) as u32
                        };
                        let _ = run_pactl(&sock, &["set-sink-volume", "alsa_playback", &pa_raw.to_string()]);
                    } else {
                        let _ = run_pactl(&sock, &["set-sink-volume", "master", &format!("{v}%")]);
                    }
                }
            }
            return vec![format!("VOL_OK|{v}")];
        }
        return vec!["VOL_ERR".to_string()];
    }

    if let Some(sub) = cmd.strip_prefix("ALICE|") {
        let resp = send_alice_ipc(&format!("ALICE|{sub}")).await.unwrap_or_else(|| "OK".into());
        return vec![format!("ALICE_OK|{}", b64_enc(&resp))];
    }

    if cmd == "OTA_CHECK" {
        let check_out = tokio::task::spawn_blocking(|| {
            let _ = Command::new("/usr/bin/capsula-ota").arg("check").output();
            let ver = fs::read_to_string("/data/ota/current_version").unwrap_or_default().trim().to_string();
            let last = fs::read_to_string("/data/ota/last_result").unwrap_or_default().trim().to_string();
            let checked = fs::read_to_string("/data/ota/last_check").unwrap_or_default().trim().to_string();
            json!({ "version": ver, "last_result": last, "last_check": checked }).to_string()
        })
        .await
        .unwrap_or_else(|_| "{}".into());
        return vec![format!("OTA_RES|{}", b64_enc(&check_out))];
    }

    vec![format!("UNKNOWN|{cmd}")]
}

async fn register_bluez_agent_and_profile(shared: &SharedState) -> Result<()> {
    let conn = &shared.conn;
    conn.call_method(
        Some("org.bluez"),
        "/org/bluez",
        Some("org.bluez.AgentManager1"),
        "RegisterAgent",
        &(ObjectPath::try_from("/com/capsula/bt/agent")?, "NoInputNoOutput"),
    )
    .await
    .context("RegisterAgent failed")?;

    conn.call_method(
        Some("org.bluez"),
        "/org/bluez",
        Some("org.bluez.AgentManager1"),
        "RequestDefaultAgent",
        &(ObjectPath::try_from("/com/capsula/bt/agent")?,),
    )
    .await
    .context("RequestDefaultAgent failed")?;

    let mut opts: HashMap<&str, ZValue<'_>> = HashMap::new();
    opts.insert("Name", ZValue::from("Alice Capsule Control"));
    opts.insert("Service", ZValue::from(SPP_UUID));
    opts.insert("Role", ZValue::from("server"));
    opts.insert("Channel", ZValue::U16(5));
    opts.insert("RequireAuthentication", ZValue::Bool(false));
    opts.insert("RequireAuthorization", ZValue::Bool(false));
    opts.insert("AutoConnect", ZValue::Bool(true));

    conn.call_method(
        Some("org.bluez"),
        "/org/bluez",
        Some("org.bluez.ProfileManager1"),
        "RegisterProfile",
        &(ObjectPath::try_from("/com/capsula/bt/spp")?, SPP_UUID, opts),
    )
    .await
    .context("RegisterProfile SPP failed")?;

    println!("[BT] Agent1 (NoInputNoOutput) и Profile1 SPP (ch 5) зарегистрированы в BlueZ.");
    Ok(())
}

async fn run_local_control_ipc(shared: SharedState) {
    let sock_path = PathBuf::from(BT_CONTROL_SOCK);
    if let Some(p) = sock_path.parent() {
        let _ = fs::create_dir_all(p);
    }
    let _ = fs::remove_file(&sock_path);
    let Ok(listener) = UnixListener::bind(&sock_path) else {
        eprintln!("[BT-IPC] Не удалось открыть {BT_CONTROL_SOCK}");
        return;
    };
    let _ = fs::set_permissions(&sock_path, fs::Permissions::from_mode(0o666));

    loop {
        let Ok((stream, _)) = listener.accept().await else {
            sleep(Duration::from_millis(200)).await;
            continue;
        };
        let s = shared.clone();
        tokio::spawn(async move {
            let (r, mut w) = stream.into_split();
            let mut reader = TokioBufReader::new(r);
            let mut line = String::new();
            if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                return;
            }
            let cmd = line.trim();
            let reply = match cmd {
                "ENABLE" => {
                    {
                        let mut cfg = s.config.lock().await;
                        cfg.enabled = true;
                        cfg.discoverable = true;
                        write_flag_bool(BT_ENABLED_FILE, true);
                        write_flag_bool(BT_DISC_FILE, true);
                        let clone = cfg.clone();
                        drop(cfg);
                        apply_adapter_state(&s.conn, &clone).await;
                    }
                    ensure_pulse_bluetooth();
                    let cfg = s.config.lock().await;
                    format!(
                        "Блютуз включен. Имя колонки — {}. Можно подключаться с телефона.",
                        cfg.alias
                    )
                }
                "DISABLE" => {
                    {
                        let mut cfg = s.config.lock().await;
                        cfg.enabled = false;
                        write_flag_bool(BT_ENABLED_FILE, false);
                        let clone = cfg.clone();
                        drop(cfg);
                        apply_adapter_state(&s.conn, &clone).await;
                    }
                    "Блютуз выключен.".to_string()
                }
                "STATUS" => {
                    let enabled = s.config.lock().await.enabled;
                    let (powered, _disc, _pair, alias, _mac, devs) = list_bluez_devices(&s.conn).await;
                    if !enabled || !powered {
                        "Блютуз выключен.".to_string()
                    } else {
                        let connected: Vec<String> = devs.into_iter().filter(|d| d.connected).map(|d| d.name).collect();
                        if !connected.is_empty() {
                            format!("К колонке подключено по блютуз: {}.", connected.join(", "))
                        } else {
                            format!("Блютуз включен. Имя колонки — {alias}. Колонка готова к подключению.")
                        }
                    }
                }
                "JSON_STATUS" => build_bt_status_json(&s).await.to_string(),
                _ if cmd.starts_with("AVRCP|") => {
                    let act = cmd.trim_start_matches("AVRCP|");
                    if send_bt_avrcp(&s.conn, act).await {
                        "OK".to_string()
                    } else {
                        "ERR".to_string()
                    }
                }
                _ => "ERR".to_string(),
            };
            let _ = w.write_all(format!("{reply}\n").as_bytes()).await;
        });
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    println!("[BT] Запуск capsula-bt (BlueZ JustWorks Agent + SPP Server + A2DP Bridge)...");
    let _ = fs::create_dir_all(BT_DATA_DIR);

    // Wait up to 30s for system D-Bus and BlueZ daemon
    let mut conn_opt = None;
    for _ in 0..30 {
        if let Ok(c) = zbus::connection::Builder::system() {
            if let Ok(built) = c.build().await {
                conn_opt = Some(built);
                break;
            }
        }
        sleep(Duration::from_secs(1)).await;
    }
    let conn = conn_opt.context("D-Bus system bus недоступен")?;

    let shared = SharedState {
        conn: conn.clone(),
        config: Arc::new(Mutex::new(load_bt_config())),
        yandex_poll: Arc::new(Mutex::new(None)),
        client_seq: Arc::new(AtomicU64::new(0)),
        http: reqwest::Client::builder().timeout(Duration::from_secs(15)).build()?,
    };

    conn.object_server()
        .at("/com/capsula/bt/agent", BtAgent { conn: conn.clone() })
        .await?;
    conn.object_server()
        .at("/com/capsula/bt/spp", BtSppProfile { shared: shared.clone() })
        .await?;

    // Retry registration until bluetoothd finishes initializing
    let mut registered = false;
    for attempt in 0..20 {
        match register_bluez_agent_and_profile(&shared).await {
            Ok(()) => {
                registered = true;
                break;
            }
            Err(e) => {
                if attempt == 0 {
                    println!("[BT] Ожидание BlueZ org.bluez: {e:#}");
                }
                sleep(Duration::from_secs(1)).await;
            }
        }
    }
    if !registered {
        eprintln!("[BT] Внимание: не удалось сразу зарегистрировать Agent/Profile; повторю в фоне");
    }

    let cfg0 = shared.config.lock().await.clone();
    apply_adapter_state(&conn, &cfg0).await;
    if cfg0.enabled {
        ensure_pulse_bluetooth();
    }

    let ipc_shared = shared.clone();
    tokio::spawn(async move {
        run_local_control_ipc(ipc_shared).await;
    });

    // Supervisor loop: keep adapter state healthy, auto-trust paired devices, keep A2DP loopback alive
    let mut last_recheck_reg = !registered;
    loop {
        sleep(Duration::from_secs(3)).await;
        if last_recheck_reg {
            if register_bluez_agent_and_profile(&shared).await.is_ok() {
                last_recheck_reg = false;
            }
        }
        let cfg = shared.config.lock().await.clone();
        let (powered, discoverable, pairable, alias, _mac, devs) = list_bluez_devices(&conn).await;
        if cfg.enabled {
            if !powered || !pairable || discoverable != cfg.discoverable || alias != cfg.alias {
                apply_adapter_state(&conn, &cfg).await;
            }
            for d in devs {
                if d.paired && !d.trusted {
                    trust_bluez_device(&conn, &d.path).await;
                }
            }
            ensure_pulse_bluetooth();
        } else if discoverable || pairable {
            apply_adapter_state(&conn, &cfg).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitizes_wpa_values_and_keeps_setup_network() {
        let conf = build_wpa_supplicant_conf("Home\"WiFi\n", "pass\\1234\"");
        assert!(conf.contains("ssid=\"Setup\""));
        assert!(conf.contains("priority=100"));
        assert!(conf.contains("ssid=\"HomeWiFi\""));
        assert!(conf.contains("psk=\"pass1234\""));
    }

    #[test]
    fn parses_mac_from_bluez_object_path() {
        assert_eq!(
            mac_from_device_path("/org/bluez/hci0/dev_FC_A9_F5_7C_98_AE"),
            "FC:A9:F5:7C:98:AE"
        );
    }

    #[test]
    fn maps_avrcp_and_yandex_start_actions() {
        assert_eq!(avrcp_method_for("pause"), Some("Pause"));
        assert_eq!(avrcp_method_for("resume"), Some("Play"));
        assert_eq!(avrcp_method_for("prev"), Some("Previous"));
        assert_eq!(avrcp_method_for("unknown"), None);
        assert!(is_yandex_start_action("wave"));
        assert!(is_yandex_start_action("radio:europa_plus"));
        assert!(!is_yandex_start_action("pause"));
    }
}
