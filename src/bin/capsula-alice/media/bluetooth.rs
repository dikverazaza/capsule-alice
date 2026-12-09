use std::{
    io::{BufRead, BufReader, Write},
    os::unix::net::UnixStream,
    path::Path,
    process::{Command, Stdio},
    time::Duration,
};

use crate::config::{find_pulse_socket, BT_CONTROL_SOCK, BT_DEVICE_NAME};

pub(crate) fn notify_bt_ipc_fire_and_forget(cmd: &str) {
    let msg = format!("{cmd}\n");
    std::thread::spawn(move || {
        use std::os::unix::net::UnixStream;
        if let Ok(mut s) = UnixStream::connect(BT_CONTROL_SOCK) {
            let _ = s.set_write_timeout(Some(Duration::from_millis(300)));
            let _ = s.write_all(msg.as_bytes());
        }
    });
}

pub(crate) fn send_bt_ipc(cmd: &str) -> Option<String> {
    use std::io::{BufRead, BufReader};
    let mut stream = std::os::unix::net::UnixStream::connect("/run/capsula-bt/control.sock").ok()?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(1)));
    stream.write_all(format!("{cmd}\n").as_bytes()).ok()?;
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).ok()?;
    let trimmed = line.trim();
    if trimmed.is_empty() { None } else { Some(trimmed.to_string()) }
}

pub(crate) fn enable_bluetooth() -> String {
    if let Some(reply) = send_bt_ipc("ENABLE") {
        return reply;
    }
    let _ = Command::new("hciconfig").args(["hci0", "up"]).status();
    let _ = Command::new("hciconfig").args(["hci0", "name", BT_DEVICE_NAME]).status();
    let _ = Command::new("hciconfig").args(["hci0", "class", "0x200414"]).status();
    let _ = Command::new("hciconfig").args(["hci0", "sspmode", "1"]).status();
    let _ = Command::new("hciconfig").args(["hci0", "piscan"]).status();
    let _ = Command::new("dbus-send")
        .args(["--system", "--dest=org.bluez", "/org/bluez/hci0", "org.freedesktop.DBus.Properties.Set", "string:org.bluez.Adapter1", "string:Powered", "variant:boolean:true"])
        .status();
    let _ = Command::new("dbus-send")
        .args(["--system", "--dest=org.bluez", "/org/bluez/hci0", "org.freedesktop.DBus.Properties.Set", "string:org.bluez.Adapter1", "string:Pairable", "variant:boolean:true"])
        .status();
    let _ = Command::new("dbus-send")
        .args(["--system", "--dest=org.bluez", "/org/bluez/hci0", "org.freedesktop.DBus.Properties.Set", "string:org.bluez.Adapter1", "string:Discoverable", "variant:boolean:true"])
        .status();
    if let Some(s) = find_pulse_socket() {
        let env_s = format!("unix:{s}");
        let _ = Command::new("pactl").env("PULSE_SERVER", &env_s).args(["load-module", "module-bluetooth-discover", "headset=native"]).status();
        let _ = Command::new("pactl").env("PULSE_SERVER", &env_s).args(["load-module", "module-bluetooth-policy"]).status();
    }
    format!("Блютуз включен. Имя колонки — {BT_DEVICE_NAME}. Теперь вы можете подключиться с телефона.")
}

pub(crate) fn disable_bluetooth() {
    if send_bt_ipc("DISABLE").is_some() {
        return;
    }
    let _ = Command::new("dbus-send")
        .args(["--system", "--dest=org.bluez", "/org/bluez/hci0", "org.freedesktop.DBus.Properties.Set", "string:org.bluez.Adapter1", "string:Discoverable", "variant:boolean:false"])
        .status();
    let _ = Command::new("dbus-send")
        .args(["--system", "--dest=org.bluez", "/org/bluez/hci0", "org.freedesktop.DBus.Properties.Set", "string:org.bluez.Adapter1", "string:Pairable", "variant:boolean:false"])
        .status();
    let _ = Command::new("hciconfig").args(["hci0", "noscan"]).status();
}

pub(crate) fn get_bluetooth_status() -> String {
    if let Some(reply) = send_bt_ipc("STATUS") {
        return reply;
    }
    let out = Command::new("hciconfig").args(["hci0"]).output();
    if let Ok(o) = out {
        let text = String::from_utf8_lossy(&o.stdout);
        if text.contains("ISCAN") {
            let conn = Command::new("hcitool").args(["con"]).output();
            if let Ok(co) = conn {
                let co_text = String::from_utf8_lossy(&co.stdout);
                if co_text.contains("ACL") {
                    return "К колонке подключено устройство по блютуз.".to_string();
                }
            }
            return format!("Блютуз включен. Имя колонки — {BT_DEVICE_NAME}. Колонка готова к подключению.");
        }
    }
    "Блютуз выключен.".to_string()
}
