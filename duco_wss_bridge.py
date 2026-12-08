#!/usr/bin/env python3
"""
Duino-Coin WebSocket-to-TCP mining bridge.

Dumb transport pipe for browser miners: WebSocket (from Caddy/Cloudflare)
<-> raw TCP (pool, DUCO-S1 line protocol).

Design rules:
- No auth, no mining logic, no secrets - LOGI/JOB/messages pass through
  untouched. Kolka, bans and validation stay on the pool side.
- One TCP connection to the pool per browser session.
- Line framing: pools speak newline-terminated lines, WebSocket is
  message-oriented. TCP bytes are accumulated and split on newline, each
  line forwarded as one text frame; text frames get a newline appended
  towards TCP.
- Pool selection via the official /getPool endpoint, cached for
  POOL_CACHE_TTL so browsers never touch the REST API.
"""

import asyncio
import json
import os
import time
import urllib.request

import websockets


def _parse_pool_override(default):
    raw = os.environ.get("DUCO_POOL_OVERRIDE")
    if raw is None:
        return default
    raw = raw.strip()
    if not raw or raw.lower() in ("none", "off", "false", "0"):
        return None
    parts = raw.split(":")
    if len(parts) != 3:
        raise ValueError(f"Invalid DUCO_POOL_OVERRIDE={raw!r}; expected name:host:port or none")
    return (parts[0].strip(), parts[1].strip(), int(parts[2].strip()))


LISTEN_HOST = os.environ.get("DUCO_LISTEN_HOST", "127.0.0.1")
LISTEN_PORT = int(os.environ.get("DUCO_LISTEN_PORT", "9000"))

GETPOOL_URL = os.environ.get("DUCO_GETPOOL_URL", "https://server.duinocoin.com/getPool")
POOL_CACHE_TTL = 300        # seconds
POOL_CONNECT_TIMEOUT = 10   # seconds

MAX_FRAME_BYTES = 1024      # mining messages are < 200 bytes
IDLE_TIMEOUT = 120          # seconds without traffic on the pool socket
# Per real client IP (a single browser miner uses up to 16 worker
# connections across tabs and reconnects).
MAX_CONNECTIONS_PER_IP = int(os.environ.get("DUCO_MAX_CONNECTIONS_PER_IP", "16"))

# Pools the bridge must not route to. Currently empty: the worker's hashrate
# inflation (fixed in v4.5) was the actual trigger for the rust-node-1 GH/s
# displays, so the pool is unblocked again. If a pool misbehaves on its own,
# add its name here and the bridge will reroute via KNOWN_POOLS.
POOL_BLOCKLIST = set()

# Known-good pool endpoints (name -> (host, port)), used when getPool's
# answer is blocklisted. Keep current as pools come and go; getPool is the
# preferred source, these are only the detour.
KNOWN_POOLS = {
    "mcjohn-node-2": ("152.53.18.76", 8080),
}

# Optional pinned pool override: (name, host, port) or None.
# When set, get_pool() returns this directly instead of querying /getPool.
# Override via env: DUCO_POOL_OVERRIDE=name:host:port (or "none" to disable).
POOL_OVERRIDE = _parse_pool_override(("jpx-node-1", "194.164.171.244", 32811))
OVERRIDE_RETRY_COOLDOWN = int(os.environ.get("DUCO_OVERRIDE_RETRY_COOLDOWN", "60"))
_override_down_until = 0.0

BANS_JSON_URL = os.environ.get("DUCO_BANS_JSON_URL", "http://server.duinocoin.com/poolsyncdata/bans.json")
_bans_cache = {"users": set(), "fetched": 0.0}

REDIS_HOST = os.environ.get("DUCO_REDIS_HOST", "127.0.0.1")
REDIS_PORT = int(os.environ.get("DUCO_REDIS_PORT", "6379"))
REDIS_DB = int(os.environ.get("DUCO_REDIS_DB", "8"))
MINIMINER_POLL_INTERVAL = 10  # seconds

_pool_cache = {"pool": None, "fetched": 0.0}
_miniminer_cache = {"ok": False, "error": "not polled yet"}
connections_per_ip = {}
users_per_ip = {}
shares_per_ip = {}
software_per_ip = {}
hashrate_per_ip = {}
conn_info = {}
recent_rejects = []  # newest-first, capped at 50
active_sessions = 0
total_connections = 0
peak_sessions = 0
shares_accepted = 0
shares_rejected = 0
share_reject_reasons = {}      # reason -> count, capped at 32 distinct reasons
messages_relayed = 0
STARTED_AT = time.time()


def _wss_devices():
    groups = {}
    for c in conn_info.values():
        key = c["chipid"] or c["ip"]
        g = groups.get(key)
        if not g:
            g = {
                "key": key,
                "ip": c["ip"],
                "username": c["username"],
                "connections": 0,
                "accepted": 0,
                "rejected": 0,
                "hashrate": 0.0,
                "software": c["software"],
                "reject_reasons": {},
            }
            groups[key] = g
        g["connections"] += 1
        g["accepted"] += c["accepted"]
        g["rejected"] += c["rejected"]
        g["hashrate"] += c["hashrate"]
        for r, cnt in c.get("reject_reasons", {}).items():
            g["reject_reasons"][r] = g["reject_reasons"].get(r, 0) + cnt
        if c["username"] != "—":
            g["username"] = c["username"]
        if c["software"] != "WSS Bridge":
            g["software"] = c["software"]
    return list(groups.values())


def status_json():
    return json.dumps({
        "now": now(),
        "active_sessions": active_sessions,
        "peak_sessions": peak_sessions,
        "total_connections": total_connections,
        "unique_ips": len(connections_per_ip),
        "connections_per_ip": connections_per_ip,
        "users_per_ip": users_per_ip,
        "shares_per_ip": shares_per_ip,
        "software_per_ip": software_per_ip,
        "hashrate_per_ip": {ip: sum(c.values()) for ip, c in hashrate_per_ip.items()},
        "wss_devices": _wss_devices(),
        "recent_rejects": recent_rejects,
        "pool": list(_pool_cache["pool"]) if _pool_cache["pool"] else None,
        "shares_accepted": shares_accepted,
        "shares_rejected": shares_rejected,
        "share_reject_reasons": share_reject_reasons,
        "messages_relayed": messages_relayed,
        "uptime_s": int(time.time() - STARTED_AT),
        "miniminer": _miniminer_cache,
    })


def public_status_json():
    mm = _miniminer_cache or {}
    return json.dumps({
        "ok": True,
        "now": now(),
        "uptime_s": int(time.time() - STARTED_AT),
        "wss_bridge": {
            "ok": True,
            "active_sessions": active_sessions,
            "peak_sessions": peak_sessions,
            "total_connections": total_connections,
            "unique_clients": len(connections_per_ip),
            "total_hashrate": sum(sum(c.values()) for c in hashrate_per_ip.values()),
            "shares_accepted": shares_accepted,
            "shares_rejected": shares_rejected,
            "messages_relayed": messages_relayed,
            "pool": _pool_cache["pool"][0] if _pool_cache["pool"] else None,
        },
        "http_bridge": {
            "ok": bool(mm.get("ok", False)),
            "active_miners": mm.get("active_miners", 0),
            "total_hashrate": mm.get("total_hashrate", 0),
            "total_accepted": mm.get("total_accepted", 0),
            "total_rejected": mm.get("total_rejected", 0),
            "updated": mm.get("updated"),
        },
    })


def process_request(*args):
    """Plain-HTTP GET /status and /public-status answer JSON.

    Everything else — including WebSocket upgrades — passes through to the
    normal handshake (returns None). Tolerates both websockets APIs:
    new: (connection, request) with connection.respond();
    legacy: (headers, path) returning a (status, headers, body) tuple.
    """
    if len(args) >= 2 and hasattr(args[0], "respond"):
        connection, request = args[0], args[1]
        req_path = getattr(request, "path", "")
        if req_path == "/status":
            return connection.respond(200, status_json())
        if req_path == "/public-status":
            resp = connection.respond(200, public_status_json())
            del resp.headers["Content-Type"]
            resp.headers["Content-Type"] = "application/json"
            resp.headers["Cache-Control"] = "no-store"
            resp.headers["Access-Control-Allow-Origin"] = "*"
            return resp
        return None
    if len(args) == 2 and hasattr(args[0], "get"):
        headers, path = args
        if path == "/status":
            return (200, [("Content-Type", "application/json")],
                    status_json().encode())
        if path == "/public-status":
            return (200, [
                ("Content-Type", "application/json"),
                ("Cache-Control", "no-store"),
                ("Access-Control-Allow-Origin", "*"),
            ], public_status_json().encode())
        return None
    return None


def now():
    return time.strftime("%H:%M:%S")


def _fetch_pool_blocking():
    """Best pool (host, port) from getPool, rerouting around the blocklist."""
    req = urllib.request.Request(
        GETPOOL_URL, headers={"User-Agent": "Duco-WSS-Bridge/1.0"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        data = json.loads(resp.read().decode())
    if not data.get("success"):
        raise RuntimeError(data.get("message", "getPool returned no pool"))

    name = str(data.get("name", ""))
    ip, port = str(data["ip"]), int(data["port"])

    if name in POOL_BLOCKLIST:
        detours = [(n, ep) for n, ep in KNOWN_POOLS.items()
                   if n not in POOL_BLOCKLIST]
        if not detours:
            raise RuntimeError("getPool answered with a blocklisted pool "
                               "and no fallback pool is configured")
        name, (ip, port) = detours[0]
        print(f"{now()} | getPool answered with a blocklisted pool - "
              f"rerouting to {name}")

    return name, ip, port


async def get_pool(allow_override=True):
    """(name, host, port), cached for POOL_CACHE_TTL. Stale beats failure."""
    if allow_override and POOL_OVERRIDE is not None and time.time() >= _override_down_until:
        _pool_cache["pool"] = POOL_OVERRIDE
        return POOL_OVERRIDE
    cached = _pool_cache["pool"]
    if (cached and cached != POOL_OVERRIDE
            and time.time() - _pool_cache["fetched"] < POOL_CACHE_TTL):
        return cached
    try:
        pool = await asyncio.to_thread(_fetch_pool_blocking)
        _pool_cache["pool"] = pool
        _pool_cache["fetched"] = time.time()
        return pool
    except Exception as exc:
        if cached and cached != POOL_OVERRIDE:
            print(f"{now()} | getPool failed ({exc}) - using cached pool")
            return cached
        raise


def _is_user_banned(username: str) -> bool:
    now_t = time.time()
    if now_t - _bans_cache["fetched"] > 30:
        banned = set()
        try:
            req = urllib.request.urlopen(BANS_JSON_URL, timeout=2.0)
            data = json.loads(req.read().decode("utf-8", errors="replace"))
            if isinstance(data, list):
                banned.update(str(u).lower() for u in data if u)
            elif isinstance(data, dict):
                banned.update(str(u).lower() for u in data.keys() if u)
        except Exception:
            pass
        _bans_cache["users"] = banned
        _bans_cache["fetched"] = now_t
    return username.lower() in _bans_cache["users"]


async def pipe_ws_to_pool(ws, writer, ip=None):
    """Browser -> pool: text frames become newline-terminated TCP lines."""
    global messages_relayed, shares_rejected
    try:
        async for message in ws:
            if not isinstance(message, str):
                await ws.close(code=1003, reason="binary frames not accepted")
                return
            if len(message) > MAX_FRAME_BYTES:
                await ws.close(code=1009, reason="frame too large")
                return
            if ip and message.startswith("JOB,"):
                parts = message.split(",", 2)
                if len(parts) >= 2 and parts[1]:
                    uname = parts[1]
                    if _is_user_banned(uname):
                        shares_rejected += 1
                        breason = "User banned (Bridge)"
                        share_reject_reasons[breason] = \
                            share_reject_reasons.get(breason, 0) + 1
                        recent_rejects.insert(0, {
                            "time": now(), "username": uname, "ip": ip,
                            "software": "WSS Bridge", "reason": breason,
                        })
                        if len(recent_rejects) > 50:
                            recent_rejects.pop()
                        try:
                            await ws.send("BAD,User banned")
                            await ws.close(code=1008, reason="User banned")
                        except Exception:
                            pass
                        return
                    users_per_ip[ip] = uname
                    if id(ws) in conn_info:
                        conn_info[id(ws)]["username"] = uname
            elif ip and "," in message:
                parts = message.split(",", 5)
                if len(parts) >= 3 and parts[2]:
                    try:
                        hr = float(parts[1])
                        hashrate_per_ip.setdefault(ip, {})[id(ws)] = hr
                        if id(ws) in conn_info:
                            conn_info[id(ws)]["hashrate"] = hr
                    except ValueError:
                        pass
                    software_per_ip[ip] = parts[2]
                    if id(ws) in conn_info:
                        conn_info[id(ws)]["software"] = parts[2]
                        if len(parts) >= 5 and parts[4]:
                            conn_info[id(ws)]["chipid"] = parts[4]
            writer.write(message.encode() + b"\n")
            await writer.drain()
            messages_relayed += 1
    except Exception:
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def pipe_pool_to_ws(reader, ws, ip=None):
    """Pool -> browser: newline-terminated TCP lines become text frames."""
    global messages_relayed, shares_accepted, shares_rejected, share_reject_reasons
    try:
        while True:
            line = await asyncio.wait_for(reader.readline(), timeout=IDLE_TIMEOUT)
            if not line:
                break
            text = line.rstrip(b"\n").decode(errors="replace")
            await ws.send(text)
            messages_relayed += 1
            if text == "GOOD":
                shares_accepted += 1
                if id(ws) in conn_info:
                    conn_info[id(ws)]["accepted"] += 1
                if ip:
                    s = shares_per_ip.setdefault(ip, {"accepted": 0, "rejected": 0})
                    s["accepted"] += 1
            elif text.startswith("BAD"):
                shares_rejected += 1
                if id(ws) in conn_info:
                    conn_info[id(ws)]["rejected"] += 1
                if ip:
                    s = shares_per_ip.setdefault(ip, {"accepted": 0, "rejected": 0})
                    s["rejected"] += 1
                reason = f"{text[4:].strip() or 'unspecified'} (Node)"
                if reason not in share_reject_reasons and \
                        len(share_reject_reasons) >= 32:
                    reason = "other"
                share_reject_reasons[reason] = \
                    share_reject_reasons.get(reason, 0) + 1
                if id(ws) in conn_info:
                    c = conn_info[id(ws)]
                    rr = c["reject_reasons"]
                    rr[reason] = rr.get(reason, 0) + 1
                    recent_rejects.insert(0, {
                        "time": now(),
                        "username": c["username"],
                        "ip": c["ip"],
                        "software": c["software"],
                        "reason": reason,
                    })
                    if len(recent_rejects) > 50:
                        recent_rejects.pop()
    except Exception:
        pass
    finally:
        try:
            await ws.close()
        except Exception:
            pass


def _client_ip(ws, peer_ip):
    """Real client IP behind Cloudflare + Caddy.

    The bridge listens on localhost, so the socket peer is always Caddy
    (127.0.0.1). Priority: CF-Connecting-IP — authoritative, overwritten
    by Cloudflare at the edge and forwarded untouched by Caddy — then the
    first X-Forwarded-For entry, then the raw socket peer.
    """
    headers = None
    request = getattr(ws, "request", None)          # websockets >= 14
    if request is not None:
        headers = getattr(request, "headers", None)
    if headers is None:
        headers = getattr(ws, "request_headers", None)  # legacy API
    try:
        cip = headers.get("CF-Connecting-IP")
        if cip:
            return cip.strip()
        xff = headers.get("X-Forwarded-For")
        if xff:
            return xff.split(",")[0].strip()
    except Exception:
        pass
    return peer_ip


async def connect_pool():
    """Open a TCP connection to the best pool, self-healing on failure.

    Order: current (POOL_OVERRIDE unless in cooldown, or cached getPool) ->
    fresh getPool answer (bypassing POOL_OVERRIDE) -> KNOWN_POOLS fallbacks.
    Returns (name, reader, writer) or raises with all errors collected.
    """
    global _override_down_until
    errors = []

    async def attempt(name, host, port):
        return (name, *(await asyncio.wait_for(
            asyncio.open_connection(host, port, limit=2048),
            timeout=POOL_CONNECT_TIMEOUT)))

    # 1st: current answer (POOL_OVERRIDE unless in cooldown, or cached/fresh getPool)
    tried_override = False
    try:
        name, host, port = await get_pool()
        tried_override = (POOL_OVERRIDE is not None and (name, host, port) == POOL_OVERRIDE)
        return await attempt(name, host, port)
    except Exception as exc:
        if tried_override:
            _override_down_until = time.time() + OVERRIDE_RETRY_COOLDOWN
            print(f"{now()} | pinned pool {POOL_OVERRIDE[0]} unreachable ({exc}) "
                  f"- falling back to getPool for {OVERRIDE_RETRY_COOLDOWN}s")
        errors.append(f"getPool: {exc}")

    # 2nd: invalidate the cache and ask /getPool directly (bypassing POOL_OVERRIDE)
    _pool_cache["pool"] = None
    try:
        name, host, port = await get_pool(allow_override=False)
        return await attempt(name, host, port)
    except Exception as exc:
        errors.append(f"getPool retry: {exc}")

    # 3rd: known-good fallbacks
    for name, (host, port) in KNOWN_POOLS.items():
        if name in POOL_BLOCKLIST:
            continue
        try:
            res = await attempt(name, host, port)
            _pool_cache["pool"] = (name, host, port)
            _pool_cache["fetched"] = time.time()
            return res
        except Exception as exc:
            errors.append(f"{name}: {exc}")

    raise RuntimeError("; ".join(str(e) for e in errors))


async def handle_ws(ws, path=None):
    global active_sessions, total_connections, peak_sessions
    peer = ws.remote_address or ("unknown", 0)
    ip = _client_ip(ws, peer[0])
    # Check + increment are synchronous (no await between) -> atomic in asyncio
    if connections_per_ip.get(ip, 0) >= MAX_CONNECTIONS_PER_IP:
        await ws.close(code=1013, reason="too many connections")
        return
    connections_per_ip[ip] = connections_per_ip.get(ip, 0) + 1
    conn_info[id(ws)] = {
        "ip": ip, "username": "—", "software": "WSS Bridge",
        "hashrate": 0.0, "accepted": 0, "rejected": 0, "chipid": "",
        "reject_reasons": {},
    }
    active_sessions += 1
    total_connections += 1
    if active_sessions > peak_sessions:
        peak_sessions = active_sessions
    session_start = time.time()
    try:
        try:
            pool_name, reader, writer = await connect_pool()
        except Exception as exc:
            print(f"{now()} | {ip} rejected: no pool available ({exc})")
            await ws.close(code=1014, reason="pool unreachable")
            return

        peername = writer.get_extra_info("peername") or ("?", "?")
        print(f"{now()} | {ip} <-> {pool_name} ({peername[0]}:{peername[1]}) "
              f"[{active_sessions} active]")
        await asyncio.gather(
            pipe_ws_to_pool(ws, writer, ip),
            pipe_pool_to_ws(reader, ws, ip),
            return_exceptions=True)
        print(f"{now()} | {ip} session ended after "
              f"{int(time.time() - session_start)}s [{active_sessions} active]")
    finally:
        active_sessions -= 1
        conn_info.pop(id(ws), None)
        if ip in hashrate_per_ip:
            hashrate_per_ip[ip].pop(id(ws), None)
        remaining = connections_per_ip[ip] - 1
        if remaining > 0:
            connections_per_ip[ip] = remaining
        else:
            connections_per_ip.pop(ip, None)
            users_per_ip.pop(ip, None)
            shares_per_ip.pop(ip, None)
            software_per_ip.pop(ip, None)
            hashrate_per_ip.pop(ip, None)


async def _read_resp(reader):
    line = await reader.readline()
    if not line:
        raise EOFError("redis closed connection")
    prefix = line[:1]
    payload = line[1:-2]
    if prefix == b"+":
        return payload.decode("utf-8", errors="replace")
    if prefix == b"-":
        raise RuntimeError(payload.decode("utf-8", errors="replace"))
    if prefix == b":":
        return int(payload)
    if prefix == b"$":
        n = int(payload)
        if n == -1:
            return None
        data = await reader.readexactly(n + 2)
        return data[:-2].decode("utf-8", errors="replace")
    if prefix == b"*":
        n = int(payload)
        if n == -1:
            return None
        return [await _read_resp(reader) for _ in range(n)]
    raise RuntimeError(f"unexpected RESP prefix: {prefix!r}")


async def _resp_cmd(reader, writer, *args):
    parts = [f"*{len(args)}\r\n".encode()]
    for a in args:
        b = str(a).encode("utf-8")
        parts.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
    writer.write(b"".join(parts))
    await writer.drain()
    return await _read_resp(reader)


async def _poll_miniminer_once():
    reader, writer = await asyncio.wait_for(
        asyncio.open_connection(REDIS_HOST, REDIS_PORT), timeout=2.0)
    try:
        await _resp_cmd(reader, writer, "SELECT", REDIS_DB)
        dbsize = await _resp_cmd(reader, writer, "DBSIZE")
        raw_workers = await _resp_cmd(reader, writer, "HGETALL", "mini_proxy:workers") or []
        raw_rewards = await _resp_cmd(reader, writer, "HGETALL", "mini_proxy:rewards") or []

        rewards = {}
        for i in range(0, len(raw_rewards) - 1, 2):
            try:
                rewards[raw_rewards[i]] = float(raw_rewards[i + 1])
            except Exception:
                pass

        users = []
        total_hashrate = 0.0
        total_accepted = 0
        total_rejected = 0

        for i in range(0, len(raw_workers) - 1, 2):
            uname = raw_workers[i]
            raw = raw_workers[i + 1]
            try:
                d = json.loads(raw)
            except Exception:
                continue
            if not isinstance(d, dict):
                continue
            hr = float(d.get("h") or d.get("hashrate") or 0)
            acc = int(d.get("a") or d.get("accepted") or 0)
            rej = int(d.get("r") or d.get("rejected") or 0)
            total_hashrate += hr
            total_accepted += acc
            total_rejected += rej
            users.append({
                "username": d.get("u") or uname,
                "ip": d.get("ip") or "—",
                "hashrate": hr,
                "accepted": acc,
                "rejected": rej,
                "difficulty": d.get("d") or 0,
                "software": d.get("sft") or d.get("software") or "—",
                "reward": rewards.get(uname, 0.0),
            })

        return {
            "ok": True,
            "db": REDIS_DB,
            "keys": dbsize,
            "active_miners": len(users),
            "total_hashrate": total_hashrate,
            "total_accepted": total_accepted,
            "total_rejected": total_rejected,
            "users": users,
            "updated": now(),
        }
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


async def miniminer_poller():
    global _miniminer_cache
    while True:
        try:
            _miniminer_cache = await _poll_miniminer_once()
        except Exception as e:
            _miniminer_cache = {"ok": False, "error": str(e), "updated": now()}
        await asyncio.sleep(MINIMINER_POLL_INTERVAL)


async def session_reporter():
    """One-line summary per interval — a handful of int reads, negligible."""
    while True:
        await asyncio.sleep(60)
        total_shares = shares_accepted + shares_rejected
        rate = (100 * shares_accepted // total_shares) if total_shares else 0
        print(f"{now()} | {active_sessions} active (peak {peak_sessions}), "
              f"{total_connections} total, "
              f"shares {shares_accepted}/{total_shares} ({rate}%), "
              f"{messages_relayed} msgs")


async def main():
    async with websockets.serve(
            handle_ws, LISTEN_HOST, LISTEN_PORT,
            ping_interval=20, ping_timeout=20,
            max_size=MAX_FRAME_BYTES, max_queue=4,
            process_request=process_request):
        print(f"{now()} | bridge listening on {LISTEN_HOST}:{LISTEN_PORT}")
        asyncio.create_task(session_reporter())
        asyncio.create_task(miniminer_poller())
        await asyncio.Future()  # run forever


if __name__ == "__main__":
    asyncio.run(main())
