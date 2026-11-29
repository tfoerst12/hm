"""
Client giao tiep voi cum nhieu server docker_proxy va kiem tra proxy song truoc khi check:
- Lay lan luot proxy chua dung theo thu tu vong tron (round-robin) qua cac server proxy.
- Kiem tra truc tiep proxy con song (CONNECT login.microsoftonline.com:443 == 200) truoc khi giao cho worker check.
- Neu proxy chet hoac da dung xong -> tra ve docker_proxy kem rotate=true de doi IP moi ngay lap tuc.
"""

from __future__ import annotations

import base64
from collections import deque
from concurrent.futures import ThreadPoolExecutor
import json
import logging
import os
import socket
import ssl
import threading
import time
from typing import Any, Deque, Dict, List, Optional
import urllib.parse
import urllib.request

logger = logging.getLogger("DockerProxyClient")


def probe_proxy_alive(proxy_url: str | None, timeout: float = 5.0) -> bool:
    """Kiem tra nhanh proxy co ket noi thong toi login.microsoftonline.com:443 va qua duoc xac thuc (200) hay khong."""
    text = str(proxy_url or "").strip()
    if not text:
        return False
    parsed = urllib.parse.urlparse(text if "://" in text else f"http://{text}")
    scheme = (parsed.scheme or "http").lower()
    host = parsed.hostname
    port = parsed.port
    if not host or not port:
        return False

    if scheme.startswith("socks"):
        try:
            import requests
            r = requests.head(
                "https://login.microsoftonline.com",
                proxies={"http": text, "https": text},
                timeout=timeout,
                allow_redirects=False,
            )
            return r.status_code < 500
        except Exception:
            return False

    sock: Optional[socket.socket] = None
    conn: Optional[socket.socket] = None
    try:
        sock = socket.create_connection((host, int(port)), timeout=timeout)
        sock.settimeout(timeout)
        if scheme == "https":
            ctx = ssl.create_default_context()
            conn = ctx.wrap_socket(sock, server_hostname=host)
        else:
            conn = sock

        headers = [
            "CONNECT login.microsoftonline.com:443 HTTP/1.1",
            "Host: login.microsoftonline.com:443",
        ]
        if parsed.username is not None:
            user = urllib.parse.unquote(parsed.username or "")
            pwd = urllib.parse.unquote(parsed.password or "")
            b64 = base64.b64encode(f"{user}:{pwd}".encode("utf-8")).decode("ascii")
            headers.append(f"Proxy-Authorization: Basic {b64}")
        headers.append("Proxy-Connection: keep-alive")
        req = ("\r\n".join(headers) + "\r\n\r\n").encode("latin-1")
        conn.sendall(req)

        buf = b""
        while b"\n" not in buf and len(buf) < 1024:
            chunk = conn.recv(256)
            if not chunk:
                break
            buf += chunk
        first_line = buf.split(b"\n", 1)[0]
        return b"200" in first_line
    except Exception:
        return False
    finally:
        for s in (conn, sock):
            if s is not None:
                try:
                    s.close()
                except Exception:
                    pass


_DEAD_CACHE_TTL = 15.0
_ALIVE_CACHE_TTL = 20.0
_PREFETCH_TTL = 20.0
_PREFETCH_BATCH_SIZE = 1


def load_proxy_servers_from_disk(data_dir: str = "", config_dir: str = "") -> List[str]:
    urls: List[str] = []
    env_url = os.environ.get("DOCKER_PROXY_URL", "").strip()
    if env_url:
        for u in env_url.split(","):
            clean = u.strip().rstrip("/")
            if clean and clean not in urls:
                urls.append(clean)
    for d in (data_dir, config_dir):
        if not d:
            continue
        p = os.path.join(d, "proxy_servers.json")
        if os.path.exists(p):
            try:
                with open(p, "r", encoding="utf-8") as f:
                    data = json.load(f)
                    if isinstance(data, list):
                        for u in data:
                            clean = str(u or "").strip().rstrip("/")
                            if clean and clean not in urls:
                                urls.append(clean)
            except Exception:
                pass
    return urls


class DockerProxyClient:
    """Quan ly cap phat (prefetch theo lo) va tra/kiem tra proxy song nhanh qua cum docker_proxy."""

    def __init__(self, server_urls: List[str], worker_id: str = "worker_check") -> None:
        self.server_urls: List[str] = [
            str(u or "").strip().rstrip("/") for u in server_urls if str(u or "").strip()
        ]
        self.worker_id = worker_id or "worker_check"
        self._lock = threading.Lock()
        self._server_cursor = 0
        self._prefetched: Deque[Dict[str, Any]] = deque()
        self._alive_cache: Dict[str, float] = {}
        self._dead_cache: Dict[str, float] = {}
        self._release_executor = ThreadPoolExecutor(max_workers=4, thread_name_prefix="ProxyRelease")

    def has_servers(self) -> bool:
        return bool(self.server_urls)

    def _post_json(self, url: str, payload: Dict[str, Any], timeout: float = 10.0) -> Optional[Dict[str, Any]]:
        try:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            req = urllib.request.Request(
                url,
                data=body,
                headers={"Content-Type": "application/json", "Connection": "close"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except Exception as exc:
            logger.debug("Loi goi docker_proxy %s: %s", url, exc)
            return None

    def mark_proxy_bad(self, proxy_url: str | None) -> None:
        """Loai bo ngay proxy vua gap loi curl/TLS/407 khoi cache song va prefetch."""
        purl = str(proxy_url or "").strip()
        if not purl:
            return
        with self._lock:
            self._alive_cache.pop(purl, None)
            self._dead_cache[purl] = time.monotonic()
            if self._prefetched:
                self._prefetched = deque(
                    item for item in self._prefetched if item.get("proxy_url") != purl
                )

    def _lease_raw_batch(self, count: int = _PREFETCH_BATCH_SIZE) -> List[Dict[str, Any]]:
        if not self.server_urls:
            return []
        ordered = list(self.server_urls)
        need = max(1, int(count or 1))
        now = time.monotonic()

        for srv_url in ordered:
            data = self._post_json(
                f"{srv_url}/lease_proxies",
                {"count": need, "worker_id": self.worker_id},
                timeout=10.0,
            )
            if not data or not isinstance(data.get("proxies"), list) or not data["proxies"]:
                continue
            u = str(data.get("nord_username", "") or "").strip()
            p = str(data.get("nord_password", "") or "").strip()
            batch: List[Dict[str, Any]] = []
            for slot in data["proxies"]:
                proxy_url = str(slot.get("proxy_url", "") or "").strip()
                if not proxy_url:
                    host = str(slot.get("proxy_hostname", "") or "").strip()
                    port = int(slot.get("proxy_port", 89) or 89)
                    if host and u and p:
                        proxy_url = f"https://{u}:{p}@{host}:{port}"
                if not proxy_url:
                    continue
                batch.append({
                    "server_url": srv_url,
                    "slot_id": slot.get("slot_id"),
                    "proxy_url": proxy_url,
                    "station_ip": slot.get("station_ip", ""),
                    "fetched_at": now,
                })
            if batch:
                return batch
        return []

    def _lease_raw_once(self) -> Optional[Dict[str, Any]]:
        now = time.monotonic()
        with self._lock:
            while self._prefetched:
                item = self._prefetched.popleft()
                if (now - float(item.get("fetched_at", 0.0))) < _PREFETCH_TTL:
                    dead_ts = self._dead_cache.get(item["proxy_url"], 0.0)
                    if dead_ts and (now - dead_ts) < _DEAD_CACHE_TTL:
                        continue
                    return item
        batch = self._lease_raw_batch(count=_PREFETCH_BATCH_SIZE)
        if not batch:
            return None
        first = batch[0]
        if len(batch) > 1:
            with self._lock:
                self._prefetched.extend(batch[1:])
        return first

    def lease_direct_proxy(self, max_verify_attempts: int = 4, probe_timeout: float = 2.0) -> Optional[Dict[str, Any]]:
        """Xin proxy tu cum docker_proxy va kiem tra con song (co cache ngan han tranh cham)."""
        attempts = max(1, int(max_verify_attempts or 4))
        for _ in range(attempts):
            lease = self._lease_raw_once()
            if not lease:
                time.sleep(0.35)
                lease = self._lease_raw_once()
                if not lease:
                    return None
            purl = lease["proxy_url"]
            now = time.monotonic()
            with self._lock:
                dead_ts = self._dead_cache.get(purl, 0.0)
                if dead_ts and (now - dead_ts) >= _DEAD_CACHE_TTL:
                    self._dead_cache.pop(purl, None)
                    dead_ts = 0.0
                alive_ts = self._alive_cache.get(purl, 0.0)
            if dead_ts and (now - dead_ts) < _DEAD_CACHE_TTL:
                self.release_direct_lease(lease, rotate=False)
                continue
            if alive_ts and (now - alive_ts) < _ALIVE_CACHE_TTL:
                return lease
            if probe_proxy_alive(purl, timeout=probe_timeout):
                with self._lock:
                    self._alive_cache[purl] = time.monotonic()
                return lease
            with self._lock:
                self._dead_cache[purl] = time.monotonic()
                self._alive_cache.pop(purl, None)
            logger.debug("Proxy %s chet khi kiem tra, tra lai de doi IP khac", lease.get("station_ip") or lease["slot_id"])
            self.release_direct_lease(lease, rotate=False)
        return None

    def release_direct_lease(self, lease: Optional[Dict[str, Any]], rotate: bool = True, bad: bool = False) -> None:
        """Tra lai slot proxy bat dong bo; bao bad=True khi node loi/407/timeout de docker_proxy thay ngay."""
        if not lease or lease.get("slot_id") is None or not lease.get("server_url"):
            return
        url = f"{lease['server_url']}/release_proxy"
        payload = {"slot_ids": [lease["slot_id"]], "rotate": bool(rotate), "bad": bool(bad)}
        try:
            self._release_executor.submit(self._post_json, url, payload, 8.0)
        except Exception:
            self._post_json(url, payload, timeout=8.0)
