# DUCO-WSS-Bridge

Lightweight WebSocket-to-TCP mining bridge built for the **[Duino-Coin](https://duinocoin.com)** project ([GitHub](https://github.com/revoxhere/duino-coin)) to serve browser-based miners (**Web Miner** and **Mini Miner**).

It terminates WebSocket connections (behind Caddy/Cloudflare) on `127.0.0.1:9000` and pipes newline-delimited DUCO-S1 protocol frames over raw TCP to a Duino-Coin mining pool, while also exposing local and public JSON status endpoints.

## Features

- **Transparent WebSocket ↔ TCP pipe** — one TCP pool socket per WebSocket worker, with newline framing and per-IP connection limits (`MAX_CONNECTIONS_PER_IP = 16`).
- **Automatic pool failover** — uses `POOL_OVERRIDE` when configured; if unreachable, enters a `60s` cooldown (`OVERRIDE_RETRY_COOLDOWN`) and automatically fails over to `https://server.duinocoin.com/getPool`, then `KNOWN_POOLS`, before probing `POOL_OVERRIDE` again.
- **Pre-pool ban check** — caches `http://server.duinocoin.com/poolsyncdata/bans.json` (30s TTL) and rejects banned usernames locally before forwarding `JOB` frames to the pool, preventing the bridge's IP from being banned.
- **HTTP Proxy (Redis) metrics** — polls local Redis (`127.0.0.1:6379`, `db 8`: `mini_proxy:workers` and `mini_proxy:rewards`) every 10s using a zero-dependency stdlib async RESP client.
- **Built-in HTTP status endpoints** on the same port (`9000`):
  - `GET /status` — full internal telemetry (active sessions, per-`ChipID`/IP device breakdown, hashrates, shares, recent rejects, and Redis HTTP proxy stats).
  - `GET /public-status` — sanitized aggregate stats (no IPs or usernames) with `Access-Control-Allow-Origin: *` and `Cache-Control: no-store`.

## Requirements

- Python 3.10+
- `pip install -r requirements.txt` (`websockets>=12.0`)

No other third-party dependencies are required (Redis and HTTP polling use Python's standard library).

## Configuration

All key settings can be overridden via environment variables (e.g. `Environment=` in systemd) without editing [duco_wss_bridge.py](duco_wss_bridge.py):

| Env Variable | Default | Description |
| --- | --- | --- |
| `DUCO_LISTEN_HOST` / `DUCO_LISTEN_PORT` | `127.0.0.1` / `9000` | Local bind address for WebSocket + HTTP status |
| `DUCO_POOL_OVERRIDE` | `jpx-node-1:194.164.171.244:32811` | Pinned pool `name:host:port`, or `none` to use `/getPool` |
| `DUCO_OVERRIDE_RETRY_COOLDOWN` | `60` | Seconds before retrying a failed `POOL_OVERRIDE` |
| `DUCO_GETPOOL_URL` | `https://server.duinocoin.com/getPool` | Official pool discovery endpoint |
| `DUCO_BANS_JSON_URL` | `http://server.duinocoin.com/poolsyncdata/bans.json` | Ban list checked before forwarding `JOB` |
| `DUCO_MAX_CONNECTIONS_PER_IP` | `16` | Max concurrent WebSocket workers per real client IP |
| `DUCO_REDIS_HOST` / `DUCO_REDIS_PORT` / `DUCO_REDIS_DB` | `127.0.0.1` / `6379` / `8` | Local Redis instance for `mini_proxy` metrics |

`KNOWN_POOLS` and `POOL_BLOCKLIST` can also be edited directly in [duco_wss_bridge.py](duco_wss_bridge.py).

## Running

```bash
python3 -u duco_wss_bridge.py
```

Or as a systemd service (see [duco-wss-bridge.service.example](duco-wss-bridge.service.example)):

```bash
sudo cp duco-wss-bridge.service.example /etc/systemd/system/duco-wss-bridge.service
# Edit User, WorkingDirectory, and ExecStart as needed
sudo systemctl daemon-reload
sudo systemctl enable --now duco-wss-bridge.service
sudo systemctl status duco-wss-bridge.service
```

Quick health checks:

```bash
curl -s http://127.0.0.1:9000/status | jq .
curl -s http://127.0.0.1:9000/public-status | jq .
```

## Reverse Proxy

See [Caddyfile.example](Caddyfile.example) for exposing `/ws` and `/public-status` over TLS while keeping `/status` localhost-only.

## License

Licensed under the [MIT License](LICENSE).
