"""
Kiem tra song lien tuc cho toan bo 100 cong/slot proxy NordVPN:
- Probe truc tiep TLS + HTTP CONNECT toi login.microsoftonline.com:443.
- Phat hien slot/port nao chet va thay the ngay bang node NordVPN da kiem tra song.
"""

from __future__ import annotations

import base64
from concurrent.futures import ThreadPoolExecutor
import logging
import socket
import ssl
import time
from typing import Any, Dict, List, Set

logger = logging.getLogger("DockerProxyHealth")


def probe_nord_node(host: str, port: int, username: str = "", password: str = "", timeout: float = 4.0) -> bool:
    """Kiem tra truc tiep port NordVPN SSL co ket noi thong va xac thuc duoc hay khong."""
    if not host or not port:
        return False
    sock = None
    conn = None
    try:
        sock = socket.create_connection((host, int(port)), timeout=timeout)
        sock.settimeout(timeout)
        ctx = ssl.create_default_context()
        conn = ctx.wrap_socket(sock, server_hostname=host)
        headers = [
            "CONNECT login.microsoftonline.com:443 HTTP/1.1",
            "Host: login.microsoftonline.com:443",
        ]
        if username and password:
            b64 = base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
            headers.append(f"Proxy-Authorization: Basic {b64}")
        headers.append("Proxy-Connection: close")
        conn.sendall(("\r\n".join(headers) + "\r\n\r\n").encode("latin-1"))

        buf = b""
        while b"\n" not in buf and len(buf) < 1024:
            chunk = conn.recv(256)
            if not chunk:
                break
            buf += chunk
        first_line = buf.split(b"\n", 1)[0]
        if username and password:
            return b"200" in first_line
        return (b"200" in first_line) or (b"407" in first_line)
    except Exception:
        return False
    finally:
        for s in (conn, sock):
            if s is not None:
                try:
                    s.close()
                except Exception:
                    pass


def collect_verified_replacements(pool: Any, need: int, probe_fn=None) -> List[Dict[str, Any]]:
    """Lay va probe song truoc cac node ung vien trong catalog de dam bao thay vao la song ngay."""
    if need <= 0:
        return []
    checker = probe_fn or probe_nord_node
    u, p = pool.get_credentials()
    verified: List[Dict[str, Any]] = []
    tried_ips: Set[str] = set()

    for _ in range(3):
        remain = need - len(verified)
        if remain <= 0:
            break
        candidates: List[Dict[str, Any]] = []
        with pool._lock:
            total = len(pool._catalog)
            if total == 0:
                break
            active = pool._active_ips()
            active_h = pool._active_hosts()
            target_batch = min(total, max(remain * 2, remain + 16))
            for _ in range(total):
                idx = pool._catalog_cursor % total
                pool._catalog_cursor = (idx + 1) % total
                cand = pool._catalog[idx]
                ip = cand["station_ip"]
                host = cand["proxy_hostname"].strip().lower()
                if ip in tried_ips or ip in active or host in active_h:
                    continue
                if ip in pool._recently_used_set or host in pool._recently_used_hosts:
                    continue
                tried_ips.add(ip)
                candidates.append(cand)
                if len(candidates) >= target_batch:
                    break
        if not candidates:
            break

        with ThreadPoolExecutor(max_workers=min(20, len(candidates))) as ex:
            results = list(
                ex.map(
                    lambda n: checker(n["proxy_hostname"], int(n.get("proxy_port", 89) or 89), u, p, 4.0),
                    candidates,
                )
            )
        with pool._lock:
            for cand, ok in zip(candidates, results):
                if ok:
                    verified.append(cand)
                else:
                    pool._record_used_ip(cand["station_ip"], cand["proxy_hostname"])
    return verified


def heal_slots_once(pool: Any, force_all: bool = False, probe_fn=None) -> int:
    """Kiem tra toan bo 100 port dang chay; port nao chet lap tuc thay the bang node song."""
    if not pool._heal_lock.acquire(blocking=False):
        return 0
    checker = probe_fn or probe_nord_node
    try:
        now = time.time()
        with pool._lock:
            if not force_all and (now - pool._last_health_check_at) < pool.health_check_interval:
                has_unhealthy = any(
                    s["status"] == "empty" or not s.get("proxy_hostname") or not s.get("alive")
                    for s in pool.slots
                )
                if not has_unhealthy:
                    return 0
            snapshot = [
                (
                    s["slot_id"],
                    str(s.get("proxy_hostname", "") or ""),
                    int(s.get("proxy_port", 89) or 89),
                )
                for s in pool.slots
            ]

        u, p = pool.get_credentials()
        to_probe = [item for item in snapshot if item[1]]
        probe_ok_map: Dict[int, bool] = {}
        if to_probe:
            with ThreadPoolExecutor(max_workers=min(25, len(to_probe))) as ex:
                outcomes = list(ex.map(lambda it: checker(it[1], it[2], u, p, 4.0), to_probe))
            for it, ok in zip(to_probe, outcomes):
                probe_ok_map[it[0]] = ok

        dead_slot_ids: List[int] = []
        with pool._lock:
            pool._last_health_check_at = time.time()
            for sid, host, _port in snapshot:
                slot = pool.slots[sid]
                if str(slot.get("proxy_hostname", "") or "") != host:
                    continue
                if not host or not probe_ok_map.get(sid, False):
                    slot["alive"] = False
                    dead_slot_ids.append(sid)
                else:
                    slot["alive"] = True
                    slot["last_checked_at"] = pool._last_health_check_at

        if not dead_slot_ids:
            return 0

        replacements = collect_verified_replacements(pool, len(dead_slot_ids), probe_fn=checker)
        replaced = 0
        with pool._lock:
            rep_idx = 0
            for sid in dead_slot_ids:
                slot = pool.slots[sid]
                old_ip = str(slot.get("station_ip", "") or "").strip()
                old_host = str(slot.get("proxy_hostname", "") or "").strip().lower()
                if old_ip or old_host:
                    pool._record_used_ip(old_ip, old_host)
                slot["proxy_hostname"] = ""
                slot["station_ip"] = ""
                slot["leased_by"] = ""
                slot["leased_at"] = 0.0
                slot["alive"] = False
                slot["status"] = "empty"

                assigned = False
                while rep_idx < len(replacements):
                    cand = replacements[rep_idx]
                    rep_idx += 1
                    if pool._assign_node(slot, cand, verified=True):
                        assigned = True
                        break
                if not assigned:
                    fallback = pool._pop_fresh_node_locked(exclude_ip=old_ip, exclude_host=old_host)
                    if fallback is not None and pool._assign_node(slot, fallback, verified=False):
                        assigned = True
                if assigned:
                    replaced += 1
                    pool.dead_replaced_count += 1
                    pool.total_rotations += 1
        if replaced:
            logger.info("Da thay the %d/%d port chet bang node NordVPN song.", replaced, len(dead_slot_ids))
        return replaced
    finally:
        pool._heal_lock.release()
