#!/usr/bin/env python3
"""Zero-dependency local HTTP OTA server for VK Capsule Mini.

Serves the ota/ directory on LAN over HTTP so capsules can update directly
over Wi-Fi without GitHub or external internet hosting.

Usage:
  python3 ota/serve_ota.py
  python3 ota/serve_ota.py --port 8088 --version 20261124.28
"""

from __future__ import annotations

import argparse
import functools
import hashlib
import http.server
import json
import socket
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OTA_DIR = ROOT / "ota"


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def detect_lan_ip() -> str:
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("192.168.1.196", 5555))
            return s.getsockname()[0]
    except OSError:
        return "127.0.0.1"


def refresh_manifest(base_url: str, version_override: str | None) -> str:
    cfg_path = OTA_DIR / "release.json"
    cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    version = version_override or cfg["version"]
    tag = f"v{version}" if not version.startswith("v") else version

    lines = ["V|1", f"VERSION|{version}"]
    json_files = []
    base = base_url.rstrip("/")

    for item in cfg["files"]:
        src = (ROOT / item["source"]).resolve()
        if not src.is_file():
            raise FileNotFoundError(f"missing OTA asset source: {src}")
        digest = sha256_file(src)
        size = src.stat().st_size
        asset = item["asset"]
        url = f"{base}/assets/{asset}"
        mode = str(item.get("mode", "755"))
        lines.append("|".join(["FILE", item["dest"], asset, url, digest, str(size), mode]))
        json_files.append({
            "dest": item["dest"],
            "asset": asset,
            "url": url,
            "sha256": digest,
            "size": size,
            "mode": mode,
        })

    (OTA_DIR / "manifest.txt").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    (OTA_DIR / "manifest.json").write_text(
        json.dumps({"version": version, "tag": tag, "files": json_files}, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
        newline="\n",
    )
    return version


class QuietHandler(http.server.SimpleHTTPRequestHandler):
    def end_headers(self):
        self.send_header("Cache-Control", "no-store, no-cache, must-revalidate")
        super().end_headers()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8088)
    parser.add_argument("--version", default=None, help="Override manifest version")
    args = parser.parse_args()

    lan_ip = detect_lan_ip()
    base_url = f"http://{lan_ip}:{args.port}"
    ver = refresh_manifest(base_url, args.version)

    handler = functools.partial(QuietHandler, directory=str(OTA_DIR))
    srv = http.server.ThreadingHTTPServer((args.host, args.port), handler)
    print(f"Serving Capsula OTA v{ver} from {OTA_DIR}")
    print(f"Manifest URL: {base_url}/manifest.txt")
    print(f"Set on capsule (/etc/capsula-ota.conf): CAPSULA_OTA_BASE_URL=\"{base_url}\"")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
