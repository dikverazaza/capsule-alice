# OTA-обновления Capsule Alice

В папке `ota/` хранятся актуальные манифесты, конфиг клиента и бинарные ассеты для **VK Капсула Мини** и **VK Капсула Base**.

## Файлы

- `manifest.txt` / `manifest.json` — актуальный манифест для **VK Капсула Мини**.
- `manifest-base.txt` / `manifest-base.json` — актуальный манифест для **VK Капсула Base**.
- `release.json` / `release-base.json` — описание релизов и список файлов для генерации манифестов.
- `publish_release.py` — генератор манифестов с подсчётом SHA-256 и размеров.
- `assets/` — бинарники и скрипты для Mini (и общие компоненты).
- `assets/base/` — специфичные бинарники и скрипты для Base (`capsula-alice`, `ring_daemon`, `capsula-led`, `S97voice-agent.sh`).

## Пересборка и обновление OTA-манифестов

```sh
# 1. Собрать Mini и обновить ассет
cargo zigbuild --release --target aarch64-unknown-linux-musl --bin capsula-alice
cp target/aarch64-unknown-linux-musl/release/capsula-alice ota/assets/capsula-alice

# 2. Собрать Base и обновить ассет
cargo zigbuild --release --target aarch64-unknown-linux-musl --bin capsula-alice --features base
cp target/aarch64-unknown-linux-musl/release/capsula-alice ota/assets/base/capsula-alice

# 3. Обновить версию в release.json / release-base.json и перегенерировать манифесты
python3 ota/publish_release.py --manifest-only --config ota/release.json
python3 ota/publish_release.py --manifest-only --config ota/release-base.json
```

Основной источник OTA на устройствах настроен в `ota/assets/capsula-ota.conf` (ветка `main` на GitFlic + резервные зеркала).
