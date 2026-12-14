# Pi Zero W v1.1 — 24/7 Internet & Network Monitor

Lightweight, zero-dependency 24/7 internet & LAN monitor built for a **Raspberry Pi Zero W v1.1** (`armv6l`, 512 MB RAM) running **Alpine Linux (armhf)** in diskless mode.

## Features

- **ISP vs. Router Latency & Outage Tracking** — Probes gateway (`192.168.1.1`), Cloudflare (`1.1.1.1`), Google (`8.8.8.8`), and DNS every 30s; automatically distinguishes **ISP Outage** from **Router / Wi-Fi Drop** and logs outage durations.
- **Periodic Speed Test (Every 4 Hours + Manual Run)** — Measures Download/Upload Mbps against Cloudflare and plots speed history.
- **LAN Device Discovery (`192.168.1.0/24`)** — Lists active/offline devices with **custom MAC-based device names** and one-click **Wake-on-LAN (WoL)**.
- **Share Wi-Fi QR Code** — Generates a scannable SVG QR code directly from `/etc/wpa_supplicant/wpa_supplicant.conf` via `qrencode` (no hardcoded credentials).
- **SD-Card-Safe Persistence** — Runs SQLite live in RAM (`/var/lib/netmon/netmon.db`) and snapshots to `/media/mmcblk0p1/netmon/netmon.db` every 10 minutes and on shutdown.
- **Pi System Health** — CPU temperature, Wi-Fi signal strength (`dBm`), RAM, load, uptime, and free SD storage.

## Alpine Linux Deployment

1. Install packages on the Pi:
   ```sh
   apk add python3 sqlite iw avahi libqrencode-tools
   ```
2. Copy files to `/opt/netmon/` and install the OpenRC service:
   ```sh
   mkdir -p /opt/netmon /var/lib/netmon
   cp server.py index.html /opt/netmon/
   chmod +x /opt/netmon/server.py
   cp netmon.initd /etc/init.d/netmon
   chmod +x /etc/init.d/netmon
   rc-update add netmon default
   rc-service netmon start
   ```
3. Disable BCM43438 Wi-Fi power-save sleep (recommended for Pi Zero W):
   ```sh
   cat << 'EOF' > /etc/local.d/wifi-powersave.start
   #!/bin/sh
   iw dev wlan0 set power_save off
   EOF
   chmod +x /etc/local.d/wifi-powersave.start
   rc-update add local default
   ```
4. Persist everything across reboots on Alpine diskless mode:
   ```sh
   lbu include /opt/netmon
   lbu include /etc/init.d/netmon
   lbu commit -d
   ```
5. Open in your browser:
   - `http://<hostname>.local:8080` (with `avahi-daemon` using `enable-dbus=no`)
   - or `http://<pi-ip>:8080`
