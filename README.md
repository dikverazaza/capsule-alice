# Capsule Alice — автономная Алиса для VK Капсулы Мини и Base

Полностью автономный голосовой стек на **Rust** и **C/C++** для умных колонок **VK Капсула Мини** и **VK Капсула Base** (ARM64 Linux `aarch64-unknown-linux-musl`), работающий прямо на устройстве без стороннего сервера.

---

## Основные возможности

- **Wakeword `microWakeWord` (`wakewordd`)**: компактная модель `alisa.tflite` + `libc_ww.so`, работающая в реальном времени через стоковый ALSA-источник `pcm.uroc` (в PulseAudio — `speex`, 16 кГц моно).
- **Голосовой ассистент (`capsula-alice`)**:
  - Потоковое распознавание речи (ASR) и синтез (TTS) через Yandex Uniproxy с предпрогретым WebSocket-соединением.
  - Диалог через Yandex Vins + автоматический fallback на поиск в Википедии при отказах/заглушках фактоидных ответов.
  - Режим шёпота и авто-шёпот, локальные таймеры, будильники и напоминания.
  - Управление громкостью, микрофоном, ночником, часами и погодой на LED-матрице (Mini) / световом кольце (Base, `ring_daemon`, `capsula-led`).
- **Музыка, Радио и Bluetooth**:
  - Воспроизведение Яндекс Музыки («Моя волна», треки, плейлисты, лайки, «Продолжай») и 310+ FM-станций / 700+ Rotor-волн через `capsula-yandex` и `capsula-audio`.
  - Режим Bluetooth-колонки (`capsula-bt`, `S60bluetooth`).
- **Управление ПК по голосу (Deskctl Bridge + Wake-on-LAN)**:
  - Включение ПК по локальной сети (WOL magic packet).
  - Выключение, перезагрузка, сон, гибернация.
  - Запуск и закрытие настроенных приложений на ПК (браузер, игры, лаунчеры, мессенджеры и др.).
- **OTA-обновления (`capsula-ota`)**:
  - Автоматическая проверка и обновление с основного источника **GitFlic** и резервных зеркал, с проверкой SHA-256 и откатным бэкапом.

---

## Быстрая установка на колонку (через ADB)

Подключитесь к колонке по ADB (замените `<IP_КОЛОНКИ>` на локальный IP устройства):

```sh
adb connect <IP_КОЛОНКИ>:5555
```

Модель колонки (**Mini** или **Base**) определяется автоматически. Выполните установку:

```sh
adb -s <IP_КОЛОНКИ>:5555 shell '
wget -O /usr/bin/capsula-ota "https://gitflic.ru/project/sawapap/capsule-alice/blob/raw?file=ota/assets/capsula-ota.sh&branch=main" &&
wget -O /etc/capsula-ota.conf "https://gitflic.ru/project/sawapap/capsule-alice/blob/raw?file=ota/assets/capsula-ota.conf&branch=main" &&
chmod 755 /usr/bin/capsula-ota &&
chmod 644 /etc/capsula-ota.conf &&
/usr/bin/capsula-ota force
'
```

Если модель не определилась автоматически, для **VK Капсула Base** можно указать её явно:
`CAPSULA_MODEL=base /usr/bin/capsula-ota force`.

После установки перезагрузите колонку (`adb -s <IP_КОЛОНКИ>:5555 shell reboot`).

---

## Android-приложение для подключения и настройки (`capsule-bt-setup.apk`)

Для удобного первоначального подключения колонки к Wi-Fi, привязки аккаунта Яндекс и **настройки управления ПК (Deskctl Bridge & WOL)** со смартфона (через Bluetooth) доступно Android-приложение **`capsule-bt-setup.apk`**:

- **Скачать с GitFlic**: [`app/capsule-bt-setup.apk`](https://gitflic.ru/project/sawapap/capsule-alice/blob/raw?file=app/capsule-bt-setup.apk&branch=main)
- **Скачать с GitHub Releases**: [`v20261209.52`](https://github.com/dikverazaza/capsule-alice/releases/tag/v20261209.52)

---

## Настройка аккаунта Яндекс и управления ПК

### 1. Авторизация Яндекс
Токен Яндекс считывается демонами автоматически из одного из файлов:
- `/data/capsula-yandex/credentials.json`
- `/etc/alice/yandex_credentials.json`
- `/data/capsula-hub/credentials.json`

### 2. Управление ПК (Deskctl Bridge + Wake-on-LAN)
1. Установите и запустите **Deskctl Bridge** на ПК (по умолчанию порт `9990`).
2. В конфиге Deskctl Bridge (`%APPDATA%\com.codewithevilxd.deskctl-bridge\config.json`) при включённой авторизации добавьте IP колонки в `auth.allowed_ips` (или используйте `api_key`).
3. **Настройте колонку через Android-приложение `capsule-bt-setup.apk`**: откройте вкладку **«Система» → «Управление ПК»**, нажмите **«Загрузить»**, укажите MAC-адрес ПК, Broadcast IP, URL Deskctl Bridge (`http://<PC_IP>:9990`), API-ключ и список приложений, затем нажмите **«Сохранить настройки ПК»**.
4. Либо вручную создайте на колонке файл `/data/capsula-hub/config.json` (права `0600`):

```json
{
  "device_name": "Мой компьютер",
  "mac": "<PC_MAC>",
  "broadcast": "192.168.1.255",
  "port": 9,
  "deskctl_url": "http://<PC_IP>:9990",
  "deskctl_api_key": "<API_KEY>",
  "voice_enabled": true,
  "apps": [
    {
      "id": "brave",
      "label": "Brave",
      "path": "C:\\Program Files\\BraveSoftware\\Brave-Browser\\Application\\brave.exe"
    },
    {
      "id": "steam",
      "label": "Steam",
      "path": "C:\\Program Files (x86)\\Steam\\steam.exe"
    }
  ]
}
```

### Примеры голосовых команд для ПК
- **Включение**: «Алиса, включи компьютер» / «разбуди ПК».
- **Питание**: «выключи компьютер», «перезагрузи ПК», «усыпи комп», «отправь ПК в гибернацию».
- **Приложения**: «включи/запусти/открой браузер» (или «стим», «дискорд», «телеграм», «танки», «майнкрафт», «роблокс» и др.), «выключи/закрой браузер».

---

## Управление OTA-обновлениями на колонке

```sh
capsula-ota status    # текущая версия и статус клиента
capsula-ota check     # проверить и установить обновление
capsula-ota force     # принудительно переустановить файлы текущей версии
capsula-ota rollback  # откат к предыдущему снимку
```

Настройки источников хранятся в `/etc/capsula-ota.conf` (по умолчанию: GitFlic → резервные зеркала). Лог клиента: `/tmp/capsula-ota.log`.

Чтобы **отключить автообновления OTA**, поменяйте в `/etc/capsula-ota.conf` параметр `ENABLED=1` на `ENABLED=0` (перезагрузка не требуется — конфиг перечитывается при каждой проверке):

```sh
sed -i 's/^ENABLED=.*/ENABLED=0/' /etc/capsula-ota.conf
```

Чтобы включить обратно — установите `ENABLED=1`.

---

## Сборка из исходников (кросс-компиляция под `aarch64-unknown-linux-musl`)

Требуются `rustup` с target `aarch64-unknown-linux-musl` и `cargo-zigbuild` (`zig`).

```sh
# Сборка для VK Капсула Мини
cargo zigbuild --release --target aarch64-unknown-linux-musl --bin capsula-alice

# Сборка для VK Капсула Base
cargo zigbuild --release --target aarch64-unknown-linux-musl --bin capsula-alice --features base

# Проверка компиляции юнит-тестов
cargo zigbuild --tests --target aarch64-unknown-linux-musl --bin capsula-alice
```

Собранные бинарники размещаются в `target/aarch64-unknown-linux-musl/release/capsula-alice`.

---

## Структура репозитория

- `src/bin/capsula-alice/` — модульный голосовой демон (`audio/`, `commands/`, `hardware/`, `media/`, `protocol/`).
- `src/` — общие модули (`config.rs`, `deskctl.rs`, `wol.rs`) и сервисы (`capsula-audio`, `capsula-yandex`, `capsula-bt`).
- `services/` — C/C++ сервисы (`wakeword/`, `ring_daemon/`, `capsula_led/`, `onboarding/`).
- `ota/` — клиент `capsula-ota.sh`, конфиг, манифесты (`manifest.txt`, `manifest-base.txt`) и бинарные ассеты (`ota/assets/`).
- `scripts/` — вспомогательные init/утилиты настройки.

## Лицензия

MIT
