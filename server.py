#!/usr/bin/env python3
"""Lightweight 24/7 Internet & Network Monitor for Raspberry Pi Zero W (Alpine Linux)."""

import concurrent.futures
import json
import os
import re
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

PORT = int(os.environ.get("NETMON_PORT", "8080"))
BIND = os.environ.get("NETMON_BIND", "0.0.0.0")
APP_DIR = Path(__file__).resolve().parent
RAM_DB_DIR = Path(os.environ.get("NETMON_RAM_DIR", "/var/lib/netmon"))
PERSIST_DIR = Path(os.environ.get("NETMON_PERSIST_DIR", "/media/mmcblk0p1/netmon"))
IS_ALPINE_DISKLESS = Path("/media/mmcblk0p1").is_dir()
WPA_CONF = Path(os.environ.get("NETMON_WPA_CONF", "/etc/wpa_supplicant/wpa_supplicant.conf"))

RAM_DB = RAM_DB_DIR / "netmon.db"
PERSIST_DB = PERSIST_DIR / "netmon.db"

PROBE_INTERVAL = 30        # seconds between ping/DNS probes
SCAN_INTERVAL = 120        # seconds between LAN device scans
SPEEDTEST_INTERVAL = 14400 # seconds between periodic speed tests (4 hours)
SYNC_INTERVAL = 600        # seconds between SD card DB snapshots
RETENTION_DAYS = 14        # prune probe rows older than 14 days

TARGETS = [
    ("router", "192.168.1.1", "Router (Gateway)"),
    ("cloudflare", "1.1.1.1", "Cloudflare DNS"),
    ("google", "8.8.8.8", "Google DNS"),
]

DNS_TEST_HOST = "google.com"

db_lock = threading.Lock()
speedtest_lock = threading.Lock()
speedtest_running = False
stop_event = threading.Event()
last_sync_ts = 0


def init_db():
    RAM_DB_DIR.mkdir(parents=True, exist_ok=True)
    if PERSIST_DB.exists() and not RAM_DB.exists():
        try:
            shutil.copy2(PERSIST_DB, RAM_DB)
        except Exception as e:
            print(f"[netmon] Warning: could not restore persisted DB: {e}", file=sys.stderr)

    with db_lock:
        conn = sqlite3.connect(RAM_DB)
        conn.executescript(
            """
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=NORMAL;
            CREATE TABLE IF NOT EXISTS probes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts INTEGER NOT NULL,
                target TEXT NOT NULL,
                host TEXT NOT NULL,
                latency_ms REAL,
                loss_pct REAL NOT NULL,
                ok INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_probes_ts_target ON probes(ts, target);

            CREATE TABLE IF NOT EXISTS outages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                start_ts INTEGER NOT NULL,
                end_ts INTEGER,
                kind TEXT NOT NULL,
                details TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_outages_start ON outages(start_ts);

            CREATE TABLE IF NOT EXISTS devices (
                ip TEXT PRIMARY KEY,
                mac TEXT,
                hostname TEXT,
                first_seen INTEGER NOT NULL,
                last_seen INTEGER NOT NULL,
                online INTEGER NOT NULL DEFAULT 1
            );

            CREATE TABLE IF NOT EXISTS device_labels (
                mac TEXT PRIMARY KEY,
                label TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS speedtests (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts INTEGER NOT NULL,
                down_mbps REAL,
                up_mbps REAL,
                ping_ms REAL,
                ok INTEGER NOT NULL,
                error TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_speedtests_ts ON speedtests(ts);
            """
        )
        conn.commit()
        conn.close()


def sync_db_to_sd():
    """On Alpine diskless mode, snapshot RAM SQLite DB to /media/mmcblk0p1/netmon/netmon.db."""
    global last_sync_ts
    if not IS_ALPINE_DISKLESS:
        last_sync_ts = int(time.time())
        return
    try:
        # Ensure /media/mmcblk0p1 is mounted read-write before writing
        subprocess.run(
            ["mount", "-o", "remount,rw", "/media/mmcblk0p1"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=5,
        )
        PERSIST_DIR.mkdir(parents=True, exist_ok=True)
        tmp_path = PERSIST_DIR / "netmon.db.tmp"
        with db_lock:
            src = sqlite3.connect(RAM_DB)
            dst = sqlite3.connect(tmp_path)
            src.backup(dst)
            dst.close()
            src.close()
        os.replace(tmp_path, PERSIST_DB)
        last_sync_ts = int(time.time())
    except Exception as e:
        print(f"[netmon] SD sync warning: {e}", file=sys.stderr)


def ping_host(host: str, count: int = 3, timeout: int = 2):
    """Run BusyBox/iputils ping and return (latency_ms_or_None, loss_pct, ok)."""
    try:
        proc = subprocess.run(
            ["ping", "-c", str(count), "-W", str(timeout), host],
            capture_output=True,
            text=True,
            timeout=count * timeout + 4,
        )
        out = proc.stdout + "\n" + proc.stderr
        loss_m = re.search(r"(\d+(?:\.\d+)?)%\s+packet loss", out)
        loss = float(loss_m.group(1)) if loss_m else (0.0 if proc.returncode == 0 else 100.0)
        # BusyBox: round-trip min/avg/max = 3.123/4.567/6.789 ms
        # iputils: rtt min/avg/max/mdev = 3.123/4.567/6.789/0.123 ms
        rtt_m = re.search(r"=\s*[\d.]+/([\d.]+)/[\d.]+", out)
        latency = round(float(rtt_m.group(1)), 2) if rtt_m else None
        ok = 1 if (loss < 100.0 and latency is not None) else 0
        return latency, loss, ok
    except Exception:
        return None, 100.0, 0


def probe_dns(hostname: str = DNS_TEST_HOST):
    t0 = time.monotonic()
    try:
        socket.getaddrinfo(hostname, 443, socket.AF_INET, socket.SOCK_STREAM)
        ms = round((time.monotonic() - t0) * 1000.0, 2)
        return ms, 0.0, 1
    except Exception:
        return None, 100.0, 0


def run_probes_once():
    ts = int(time.time())
    results = {}

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
        futs = {
            ex.submit(ping_host, host): (key, host)
            for key, host, _ in TARGETS
        }
        dns_fut = ex.submit(probe_dns, DNS_TEST_HOST)

        for fut, (key, host) in futs.items():
            lat, loss, ok = fut.result()
            results[key] = (host, lat, loss, ok)

        dns_lat, dns_loss, dns_ok = dns_fut.result()
        results["dns"] = (DNS_TEST_HOST, dns_lat, dns_loss, dns_ok)

    router_ok = results["router"][3]
    inet_ok = 1 if (results["cloudflare"][3] or results["google"][3]) else 0

    with db_lock:
        conn = sqlite3.connect(RAM_DB)
        cur = conn.cursor()
        for key, (host, lat, loss, ok) in results.items():
            cur.execute(
                "INSERT INTO probes (ts, target, host, latency_ms, loss_pct, ok) VALUES (?, ?, ?, ?, ?, ?)",
                (ts, key, host, lat, loss, ok),
            )

        # Outage state machine
        open_outage = cur.execute(
            "SELECT id, kind FROM outages WHERE end_ts IS NULL ORDER BY start_ts DESC LIMIT 1"
        ).fetchone()

        if not inet_ok:
            kind = "Router / Wi-Fi Drop" if not router_ok else "ISP Outage"
            details = (
                "Gateway 192.168.1.1 unreachable"
                if not router_ok
                else "Gateway reachable, 1.1.1.1 & 8.8.8.8 unreachable"
            )
            if open_outage is None:
                cur.execute(
                    "INSERT INTO outages (start_ts, end_ts, kind, details) VALUES (?, NULL, ?, ?)",
                    (ts, kind, details),
                )
            elif open_outage[1] != kind:
                cur.execute("UPDATE outages SET kind=?, details=? WHERE id=?", (kind, details, open_outage[0]))
        else:
            if open_outage is not None:
                cur.execute("UPDATE outages SET end_ts=? WHERE id=?", (ts, open_outage[0]))

        # Prune old data
        cutoff = ts - RETENTION_DAYS * 86400
        cur.execute("DELETE FROM probes WHERE ts < ?", (cutoff,))
        conn.commit()
        conn.close()


def get_local_subnet_prefix():
    """Return e.g. '192.168.1' from wlan0 IPv4 address."""
    try:
        out = subprocess.check_output(["ip", "-4", "addr", "show", "wlan0"], text=True, timeout=3)
        m = re.search(r"inet\s+(\d+\.\d+\.\d+)\.\d+/", out)
        if m:
            return m.group(1)
    except Exception:
        pass
    return "192.168.1"


def scan_lan_once():
    """Lightweight LAN discovery using parallel 1-packet pings + /proc/net/arp."""
    prefix = get_local_subnet_prefix()
    ts = int(time.time())

    def quick_ping(i):
        ip = f"{prefix}.{i}"
        subprocess.run(
            ["ping", "-c", "1", "-W", "1", ip],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=2,
        )

    # Low concurrency on single-core Pi Zero W so CPU stays responsive
    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
        list(ex.map(quick_ping, range(1, 255)))

    found = {}
    try:
        with open("/proc/net/arp", "r", encoding="utf-8") as f:
            lines = f.readlines()[1:]
        for line in lines:
            parts = line.split()
            if len(parts) >= 4:
                ip, _hw, flags, mac = parts[0], parts[1], parts[2], parts[3].lower()
                if flags != "0x0" and mac != "00:00:00:00:00:00":
                    found[ip] = mac
    except Exception:
        pass

    # Include the Pi itself
    try:
        out = subprocess.check_output(["ip", "-4", "addr", "show", "wlan0"], text=True, timeout=2)
        m_ip = re.search(r"inet\s+(\d+\.\d+\.\d+\.\d+)/", out)
        mac_self = Path("/sys/class/net/wlan0/address").read_text().strip().lower()
        if m_ip:
            found[m_ip.group(1)] = mac_self
    except Exception:
        pass

    with db_lock:
        conn = sqlite3.connect(RAM_DB)
        cur = conn.cursor()
        cur.execute("UPDATE devices SET online = 0")
        for ip, mac in found.items():
            hostname = ""
            try:
                socket.setdefaulttimeout(0.4)
                hostname = socket.gethostbyaddr(ip)[0]
            except Exception:
                pass
            existing = cur.execute("SELECT first_seen, hostname FROM devices WHERE ip=?", (ip,)).fetchone()
            if existing:
                keep_host = hostname or existing[1] or ""
                cur.execute(
                    "UPDATE devices SET mac=?, hostname=?, last_seen=?, online=1 WHERE ip=?",
                    (mac, keep_host, ts, ip),
                )
            else:
                cur.execute(
                    "INSERT INTO devices (ip, mac, hostname, first_seen, last_seen, online) VALUES (?, ?, ?, ?, ?, 1)",
                    (ip, mac, hostname, ts, ts),
                )
        conn.commit()
        conn.close()


def read_wifi_credentials():
    """Read SSID and PSK from wpa_supplicant.conf, NetworkManager, or cloud-init network-config."""
    if WPA_CONF.exists():
        text = WPA_CONF.read_text(encoding="utf-8", errors="ignore")
        ssid_m = re.search(r'ssid="([^"]+)"', text)
        psk_m = re.search(r'psk="([^"]+)"', text)
        if ssid_m:
            return ssid_m.group(1), (psk_m.group(1) if psk_m else None)

    nm_dir = Path("/etc/NetworkManager/system-connections")
    if nm_dir.is_dir():
        for p in sorted(nm_dir.glob("*.nmconnection")):
            try:
                text = p.read_text(encoding="utf-8", errors="ignore")
                ssid_m = re.search(r"^ssid=(.+)$", text, re.MULTILINE)
                psk_m = re.search(r"^psk=(.+)$", text, re.MULTILINE)
                if ssid_m:
                    return ssid_m.group(1).strip(), (psk_m.group(1).strip() if psk_m else None)
            except Exception:
                continue

    for nc in (Path("/boot/firmware/network-config"), Path("/boot/network-config")):
        if nc.exists():
            try:
                text = nc.read_text(encoding="utf-8", errors="ignore")
                m = re.search(r'access-points:\s*\n\s+"?([^":\n]+)"?:\s*\n\s+password:\s*"?([^"\n]+)"?', text)
                if m:
                    return m.group(1).strip(), m.group(2).strip()
            except Exception:
                continue

    return None, None


def escape_wifi_qr(val: str) -> str:
    return re.sub(r'([\\;,:"])', r"\\\1", val)


def generate_wifi_qr_svg():
    ssid, psk = read_wifi_credentials()
    if not ssid:
        return None, None, "Wi-Fi credentials not found in wpa_supplicant.conf"
    if psk:
        payload = f"WIFI:T:WPA;S:{escape_wifi_qr(ssid)};P:{escape_wifi_qr(psk)};;"
    else:
        payload = f"WIFI:T:nopass;S:{escape_wifi_qr(ssid)};;"

    try:
        proc = subprocess.run(
            ["qrencode", "-t", "SVG", "-m", "2", "-l", "M", "--inline", payload],
            capture_output=True,
            text=True,
            timeout=5,
        )
        if proc.returncode == 0 and "<svg" in proc.stdout:
            return ssid, proc.stdout, None
        return ssid, None, proc.stderr.strip() or "qrencode failed"
    except FileNotFoundError:
        return ssid, None, "qrencode is not installed"
    except Exception as e:
        return ssid, None, str(e)


def get_pi_stats():
    stats = {
        "hostname": socket.gethostname(),
        "cpu_temp_c": None,
        "mem_used_mb": None,
        "mem_total_mb": None,
        "uptime_sec": None,
        "load_1m": None,
        "wifi_ssid": None,
        "wifi_signal_dbm": None,
        "sd_free_gb": None,
        "last_sd_sync": last_sync_ts,
    }
    try:
        raw_t = Path("/sys/class/thermal/thermal_zone0/temp").read_text().strip()
        stats["cpu_temp_c"] = round(int(raw_t) / 1000.0, 1)
    except Exception:
        pass
    try:
        meminfo = {}
        for line in Path("/proc/meminfo").read_text().splitlines():
            k, v = line.split(":", 1)
            meminfo[k] = int(v.strip().split()[0])
        total = meminfo.get("MemTotal", 0)
        avail = meminfo.get("MemAvailable", meminfo.get("MemFree", 0))
        stats["mem_total_mb"] = round(total / 1024, 1)
        stats["mem_used_mb"] = round((total - avail) / 1024, 1)
    except Exception:
        pass
    try:
        up = float(Path("/proc/uptime").read_text().split()[0])
        stats["uptime_sec"] = int(up)
    except Exception:
        pass
    try:
        stats["load_1m"] = round(os.getloadavg()[0], 2)
    except Exception:
        pass
    try:
        out = subprocess.check_output(["iw", "dev", "wlan0", "link"], text=True, timeout=3)
        m_ssid = re.search(r"SSID:\s*(.+)", out)
        m_sig = re.search(r"signal:\s*(-?\d+)\s*dBm", out)
        if m_ssid:
            stats["wifi_ssid"] = m_ssid.group(1).strip()
        if m_sig:
            stats["wifi_signal_dbm"] = int(m_sig.group(1))
    except Exception:
        pass
    try:
        usage = shutil.disk_usage("/media/mmcblk0p1" if IS_ALPINE_DISKLESS else "/")
        stats["sd_free_gb"] = round(usage.free / (1024 ** 3), 2)
    except Exception:
        pass
    return stats


class CameraStreamer:
    """On-demand MJPEG streamer using rpicam-vid (0% CPU when no viewers connected)."""

    def __init__(self):
        self.lock = threading.Lock()
        self.cond = threading.Condition(self.lock)
        self.viewers = 0
        self.proc = None
        self.frame = None
        self.frame_seq = 0
        self.last_viewer_ts = 0.0
        self.reader_thread = None

    def available(self) -> bool:
        return shutil.which("rpicam-vid") is not None

    def _start_locked(self):
        if self.proc is not None and self.proc.poll() is None:
            return
        cmd = [
            "rpicam-vid",
            "--codec", "mjpeg",
            "--width", "640",
            "--height", "480",
            "--framerate", "10",
            "--quality", "75",
            "--nopreview",
            "-t", "0",
            "-o", "-",
        ]
        self.proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            bufsize=0,
        )
        self.reader_thread = threading.Thread(target=self._read_loop, args=(self.proc,), daemon=True)
        self.reader_thread.start()

    def _stop_locked(self):
        p = self.proc
        self.proc = None
        if p is not None and p.poll() is None:
            try:
                p.terminate()
                p.wait(timeout=2)
            except Exception:
                try:
                    p.kill()
                except Exception:
                    pass

    def _read_loop(self, proc):
        buf = bytearray()
        stdout = proc.stdout
        try:
            while not stop_event.is_set() and proc.poll() is None:
                chunk = stdout.read(16384)
                if not chunk:
                    break
                buf.extend(chunk)
                while True:
                    soi = buf.find(b"\xff\xd8")
                    if soi == -1:
                        buf.clear()
                        break
                    eoi = buf.find(b"\xff\xd9", soi + 2)
                    if eoi == -1:
                        if soi > 0:
                            del buf[:soi]
                        if len(buf) > 1_000_000:
                            buf.clear()
                        break
                    jpg = bytes(buf[soi : eoi + 2])
                    del buf[: eoi + 2]
                    with self.lock:
                        self.frame = jpg
                        self.frame_seq += 1
                        self.cond.notify_all()
                with self.lock:
                    if self.viewers == 0 and (time.monotonic() - self.last_viewer_ts) > 3.0:
                        self._stop_locked()
                        break
        finally:
            with self.lock:
                if self.proc is proc:
                    self._stop_locked()
                self.cond.notify_all()

    def acquire(self):
        with self.lock:
            self.viewers += 1
            self.last_viewer_ts = time.monotonic()
            self._start_locked()

    def release(self):
        with self.lock:
            self.viewers = max(0, self.viewers - 1)
            self.last_viewer_ts = time.monotonic()
            if self.viewers == 0:
                threading.Timer(3.5, self._maybe_stop).start()

    def _maybe_stop(self):
        with self.lock:
            if self.viewers == 0 and (time.monotonic() - self.last_viewer_ts) >= 3.0:
                self._stop_locked()

    def next_frame(self, last_seq: int, timeout: float = 5.0):
        with self.lock:
            if self.frame_seq == last_seq:
                self.cond.wait(timeout=timeout)
            return self.frame, self.frame_seq

    def snapshot(self):
        with self.lock:
            if self.proc is not None and self.proc.poll() is None and self.frame:
                return self.frame
        if shutil.which("rpicam-still"):
            proc = subprocess.run(
                [
                    "rpicam-still",
                    "--width", "1280",
                    "--height", "960",
                    "--quality", "85",
                    "--nopreview",
                    "--timeout", "800",
                    "-o", "-",
                ],
                capture_output=True,
                timeout=12,
            )
            if proc.returncode == 0 and proc.stdout.startswith(b"\xff\xd8"):
                return proc.stdout
        return None

    def stop(self):
        with self.lock:
            self.viewers = 0
            self._stop_locked()


camera = CameraStreamer()


def probe_loop():
    while not stop_event.is_set():
        try:
            run_probes_once()
        except Exception as e:
            print(f"[netmon] Probe error: {e}", file=sys.stderr)
        stop_event.wait(PROBE_INTERVAL)


def scan_loop():
    # Give initial probe a 5-second head start
    stop_event.wait(5)
    while not stop_event.is_set():
        try:
            scan_lan_once()
        except Exception as e:
            print(f"[netmon] LAN scan error: {e}", file=sys.stderr)
        stop_event.wait(SCAN_INTERVAL)


def run_speedtest_once():
    """Run a lightweight Cloudflare download/upload speed test and store it."""
    global speedtest_running
    if not speedtest_lock.acquire(blocking=False):
        return {"busy": True, "message": "Speed test already running"}

    speedtest_running = True
    ts = int(time.time())
    down_mbps = None
    up_mbps = None
    ping_ms = None
    ok = 0
    err_msg = None

    try:
        lat, _loss, _ok = ping_host("1.1.1.1", count=3, timeout=2)
        ping_ms = lat

        # Download test: 10 MB from Cloudflare speed endpoint
        dl_bytes = 10_000_000
        req_dl = urllib.request.Request(
            f"https://speed.cloudflare.com/__down?bytes={dl_bytes}",
            headers={"User-Agent": "PiZeroNetMon/1.0"},
        )
        t0 = time.monotonic()
        got = 0
        with urllib.request.urlopen(req_dl, timeout=30) as resp:
            while True:
                chunk = resp.read(65536)
                if not chunk:
                    break
                got += len(chunk)
        dt_dl = max(time.monotonic() - t0, 0.01)
        down_mbps = round((got * 8.0) / (dt_dl * 1_000_000.0), 2)

        # Upload test: 3 MB to Cloudflare speed endpoint
        ul_payload = b"0" * 3_000_000
        req_ul = urllib.request.Request(
            "https://speed.cloudflare.com/__up",
            data=ul_payload,
            method="POST",
            headers={
                "User-Agent": "PiZeroNetMon/1.0",
                "Content-Type": "application/octet-stream",
            },
        )
        t1 = time.monotonic()
        with urllib.request.urlopen(req_ul, timeout=30) as resp:
            resp.read()
        dt_ul = max(time.monotonic() - t1, 0.01)
        up_mbps = round((len(ul_payload) * 8.0) / (dt_ul * 1_000_000.0), 2)
        ok = 1
    except Exception as e:
        err_msg = str(e)[:200]
    finally:
        speedtest_running = False
        speedtest_lock.release()

    with db_lock:
        conn = sqlite3.connect(RAM_DB)
        conn.execute(
            "INSERT INTO speedtests (ts, down_mbps, up_mbps, ping_ms, ok, error) VALUES (?, ?, ?, ?, ?, ?)",
            (ts, down_mbps, up_mbps, ping_ms, ok, err_msg),
        )
        conn.execute("DELETE FROM speedtests WHERE ts < ?", (ts - 30 * 86400,))
        conn.commit()
        conn.close()

    return {
        "ts": ts,
        "down_mbps": down_mbps,
        "up_mbps": up_mbps,
        "ping_ms": ping_ms,
        "ok": ok,
        "error": err_msg,
    }


def send_wol(mac: str):
    """Send a Wake-on-LAN magic packet via UDP broadcast."""
    cleaned = re.sub(r"[^0-9a-fA-F]", "", mac or "")
    if len(cleaned) != 12:
        raise ValueError("Invalid MAC address")
    mac_bytes = bytes.fromhex(cleaned)
    packet = b"\xff" * 6 + mac_bytes * 16
    prefix = get_local_subnet_prefix()
    targets = [("255.255.255.255", 9), (f"{prefix}.255", 9)]
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        for dest in targets:
            try:
                s.sendto(packet, dest)
            except Exception:
                pass


def speedtest_loop():
    # Wait 25s after boot before running initial speed test
    stop_event.wait(25)
    while not stop_event.is_set():
        try:
            # Skip if a test was already recorded within the last 3 hours
            run_now = True
            with db_lock:
                conn = sqlite3.connect(RAM_DB)
                row = conn.execute("SELECT ts FROM speedtests ORDER BY ts DESC LIMIT 1").fetchone()
                conn.close()
                if row and (int(time.time()) - row[0]) < (SPEEDTEST_INTERVAL - 1800):
                    run_now = False
            if run_now:
                run_speedtest_once()
        except Exception as e:
            print(f"[netmon] Speedtest error: {e}", file=sys.stderr)
        stop_event.wait(SPEEDTEST_INTERVAL)


def sync_loop():
    stop_event.wait(60)
    while not stop_event.is_set():
        sync_db_to_sd()
        stop_event.wait(SYNC_INTERVAL)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass  # Keep RAM logs quiet

    def _send_json(self, obj, code=200):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_html(self, path: Path, head_only=False):
        body = path.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if not head_only:
            self.wfile.write(body)

    def _read_json(self):
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0 or length > 65536:
            return {}
        raw = self.rfile.read(length)
        return json.loads(raw.decode("utf-8"))

    def do_HEAD(self):
        parsed = urlparse(self.path)
        if parsed.path in ("/", "/index.html"):
            return self._send_html(APP_DIR / "index.html", head_only=True)
        self.send_error(404)

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path in ("/", "/index.html"):
            return self._send_html(APP_DIR / "index.html")

        if parsed.path == "/api/status":
            with db_lock:
                conn = sqlite3.connect(RAM_DB)
                conn.row_factory = sqlite3.Row
                latest = {}
                for key in ("router", "cloudflare", "google", "dns"):
                    row = conn.execute(
                        "SELECT ts, target, host, latency_ms, loss_pct, ok FROM probes WHERE target=? ORDER BY ts DESC LIMIT 1",
                        (key,),
                    ).fetchone()
                    latest[key] = dict(row) if row else None

                # 24h uptime % based on internet (cloudflare or google)
                since_24h = int(time.time()) - 86400
                r24 = conn.execute(
                    """
                    SELECT COUNT(*) as total,
                           SUM(CASE WHEN ok=1 THEN 1 ELSE 0 END) as ok_cnt
                    FROM probes
                    WHERE target IN ('cloudflare', 'google') AND ts >= ?
                    """,
                    (since_24h,),
                ).fetchone()
                uptime_24h = round((r24["ok_cnt"] / r24["total"]) * 100.0, 2) if r24["total"] else 100.0

                active_outage = conn.execute(
                    "SELECT id, start_ts, kind, details FROM outages WHERE end_ts IS NULL ORDER BY start_ts DESC LIMIT 1"
                ).fetchone()
                dev_cnt = conn.execute("SELECT COUNT(*) FROM devices WHERE online=1").fetchone()[0]
                conn.close()

            return self._send_json(
                {
                    "now": int(time.time()),
                    "latest": latest,
                    "uptime_24h_pct": uptime_24h,
                    "active_outage": dict(active_outage) if active_outage else None,
                    "online_devices": dev_cnt,
                    "pi": get_pi_stats(),
                }
            )

        if parsed.path == "/api/history":
            qs = parse_qs(parsed.query)
            hours = min(max(int(qs.get("hours", ["6"])[0]), 1), 336)
            since = int(time.time()) - hours * 3600
            with db_lock:
                conn = sqlite3.connect(RAM_DB)
                conn.row_factory = sqlite3.Row
                rows = conn.execute(
                    "SELECT ts, target, latency_ms, loss_pct, ok FROM probes WHERE ts >= ? ORDER BY ts ASC",
                    (since,),
                ).fetchall()
                outages = conn.execute(
                    "SELECT id, start_ts, end_ts, kind, details FROM outages ORDER BY start_ts DESC LIMIT 50"
                ).fetchall()
                conn.close()

            series = {"router": [], "cloudflare": [], "google": [], "dns": []}
            for r in rows:
                t = r["target"]
                if t in series:
                    series[t].append([r["ts"], r["latency_ms"], r["loss_pct"], r["ok"]])

            # Downsample if huge (>300 points per series) so browser stays snappy
            for k, pts in series.items():
                if len(pts) > 300:
                    step = max(1, len(pts) // 300)
                    series[k] = pts[::step]

            return self._send_json(
                {
                    "hours": hours,
                    "series": series,
                    "outages": [dict(o) for o in outages],
                }
            )

        if parsed.path == "/api/devices":
            with db_lock:
                conn = sqlite3.connect(RAM_DB)
                conn.row_factory = sqlite3.Row
                rows = conn.execute(
                    """
                    SELECT d.ip, d.mac, d.hostname, COALESCE(l.label, '') AS label,
                           d.first_seen, d.last_seen, d.online
                    FROM devices d
                    LEFT JOIN device_labels l ON LOWER(d.mac) = LOWER(l.mac)
                    ORDER BY d.online DESC, d.last_seen DESC
                    """
                ).fetchall()
                conn.close()
            return self._send_json({"devices": [dict(r) for r in rows]})

        if parsed.path == "/api/speedtests":
            with db_lock:
                conn = sqlite3.connect(RAM_DB)
                conn.row_factory = sqlite3.Row
                rows = conn.execute(
                    "SELECT id, ts, down_mbps, up_mbps, ping_ms, ok, error FROM speedtests ORDER BY ts DESC LIMIT 40"
                ).fetchall()
                conn.close()
            return self._send_json({
                "running": speedtest_running,
                "interval_hours": SPEEDTEST_INTERVAL // 3600,
                "tests": [dict(r) for r in rows],
            })

        if parsed.path == "/api/wifi-qr":
            ssid, svg, err = generate_wifi_qr_svg()
            if err:
                return self._send_json({"error": err, "ssid": ssid}, code=500)
            return self._send_json({"ssid": ssid, "svg": svg})

        if parsed.path == "/api/camera/status":
            return self._send_json({
                "available": camera.available(),
                "viewers": camera.viewers,
                "active": camera.proc is not None and camera.proc.poll() is None,
            })

        if parsed.path == "/api/camera/snapshot":
            jpg = camera.snapshot()
            if not jpg:
                return self._send_json({"error": "Camera snapshot failed"}, code=503)
            self.send_response(200)
            self.send_header("Content-Type", "image/jpeg")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(jpg)))
            self.end_headers()
            self.wfile.write(jpg)
            return

        if parsed.path == "/api/camera/stream":
            if not camera.available():
                return self._send_json({"error": "rpicam-vid not available"}, code=503)
            self.send_response(200)
            self.send_header("Content-Type", "multipart/x-mixed-replace; boundary=frame")
            self.send_header("Cache-Control", "no-store, no-cache, must-revalidate")
            self.send_header("Pragma", "no-cache")
            self.end_headers()
            camera.acquire()
            seq = -1
            try:
                while not stop_event.is_set():
                    jpg, seq = camera.next_frame(seq, timeout=6.0)
                    if not jpg:
                        break
                    part = (
                        b"--frame\r\n"
                        b"Content-Type: image/jpeg\r\n"
                        + f"Content-Length: {len(jpg)}\r\n\r\n".encode("ascii")
                        + jpg
                        + b"\r\n"
                    )
                    self.wfile.write(part)
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            finally:
                camera.release()
            return

        self.send_error(404)

    def do_POST(self):
        parsed = urlparse(self.path)

        if parsed.path == "/api/speedtest/run":
            if speedtest_running:
                return self._send_json({"started": False, "running": True, "message": "Speed test already in progress"})
            threading.Thread(target=run_speedtest_once, daemon=True).start()
            return self._send_json({"started": True, "running": True})

        if parsed.path == "/api/devices/label":
            try:
                data = self._read_json()
                mac = (data.get("mac") or "").strip().lower()
                label = (data.get("label") or "").strip()[:60]
                if not re.fullmatch(r"[0-9a-f]{2}(:[0-9a-f]{2}){5}", mac):
                    return self._send_json({"error": "Invalid MAC address"}, code=400)
                with db_lock:
                    conn = sqlite3.connect(RAM_DB)
                    if label:
                        conn.execute(
                            "INSERT INTO device_labels (mac, label) VALUES (?, ?) ON CONFLICT(mac) DO UPDATE SET label=excluded.label",
                            (mac, label),
                        )
                    else:
                        conn.execute("DELETE FROM device_labels WHERE mac=?", (mac,))
                    conn.commit()
                    conn.close()
                threading.Thread(target=sync_db_to_sd, daemon=True).start()
                return self._send_json({"ok": True, "mac": mac, "label": label})
            except Exception as e:
                return self._send_json({"error": str(e)}, code=400)

        if parsed.path == "/api/devices/wol":
            try:
                data = self._read_json()
                mac = (data.get("mac") or "").strip().lower()
                send_wol(mac)
                return self._send_json({"ok": True, "mac": mac, "message": f"Magic packet sent to {mac}"})
            except Exception as e:
                return self._send_json({"error": str(e)}, code=400)

        self.send_error(404)


def main():
    init_db()

    threads = [
        threading.Thread(target=probe_loop, daemon=True),
        threading.Thread(target=scan_loop, daemon=True),
        threading.Thread(target=speedtest_loop, daemon=True),
        threading.Thread(target=sync_loop, daemon=True),
    ]
    for t in threads:
        t.start()

    server = ThreadingHTTPServer((BIND, PORT), Handler)

    def handle_sig(signum, frame):
        stop_event.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, handle_sig)
    signal.signal(signal.SIGINT, handle_sig)

    print(f"[netmon] Listening on http://{BIND}:{PORT}", flush=True)
    try:
        server.serve_forever()
    finally:
        camera.stop()
        sync_db_to_sd()


if __name__ == "__main__":
    main()
