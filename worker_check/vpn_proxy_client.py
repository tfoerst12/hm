"""
Client giao tiep voi cum nhieu server docker_proxy va kiem tra proxy song truoc khi check:
- Lay lan luot proxy chua dung theo thu tu vong tron (round-robin) qua cac server proxy.
- Kiem tra truc tiep proxy con song (CONNECT login.microsoftonline.com:443 == 200) truoc khi giao cho worker check.
- Neu proxy chet hoac da dung xong -> tra ve docker_proxy kem rotate=true de doi IP moi ngay lap tuc.
"""

from __future__ import annotations

import base64
import json
import logging
import os
import socket
import ssl
import threading
from typing import Any, Dict, List, Optional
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
    """Quan ly cap phat va tra/doi IP xoay vong qua nhieu docker_proxy server."""

    def __init__(self, server_urls: List[str], worker_id: str = "worker_check") -> None:
        self.server_urls: List[str] = [
            str(u or "").strip().rstrip("/") for u in server_urls if str(u or "").strip()
        ]
        self.worker_id = worker_id or "worker_check"
        self._lock = threading.Lock()
        self._server_cursor = 0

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

    def _lease_raw_once(self) -> Optional[Dict[str, Any]]:
        if not self.server_urls:
            return None
        # Uu tien server chinh o vi tri dau danh sach de giu chia deu theo cum (vd 5 worker/server),
        # chi failover sang cac server con lai neu server chinh loi hoac het slot.
        ordered = list(self.server_urls)

        for srv_url in ordered:
            data = self._post_json(
                f"{srv_url}/lease_proxies",
                {"count": 1, "worker_id": self.worker_id},
                timeout=10.0,
            )
            if not data or not isinstance(data.get("proxies"), list) or not data["proxies"]:
                continue
            slot = data["proxies"][0]
            proxy_url = str(slot.get("proxy_url", "") or "").strip()
            if not proxy_url:
                u = str(data.get("nord_username", "") or "").strip()
                p = str(data.get("nord_password", "") or "").strip()
                host = str(slot.get("proxy_hostname", "") or "").strip()
                port = int(slot.get("proxy_port", 89) or 89)
                if host and u and p:
                    proxy_url = f"https://{u}:{p}@{host}:{port}"
            if not proxy_url:
                continue
            return {
                "server_url": srv_url,
                "slot_id": slot.get("slot_id"),
                "proxy_url": proxy_url,
                "station_ip": slot.get("station_ip", ""),
            }
        return None

    def lease_direct_proxy(self, max_verify_attempts: int = 8, probe_timeout: float = 5.0) -> Optional[Dict[str, Any]]:
        """Xin proxy tu cum docker_proxy va bat buoc kiem tra con song moi giao cho worker check."""
        attempts = max(1, int(max_verify_attempts or 8))
        for _ in range(attempts):
            lease = self._lease_raw_once()
            if not lease:
                return None
            if probe_proxy_alive(lease["proxy_url"], timeout=probe_timeout):
                return lease
            # Proxy chet hoac 407 -> tra ve ngay de docker_proxy doi sang IP khac
            logger.debug("Proxy %s chet khi kiem tra, tra lai de doi IP khac", lease.get("station_ip") or lease["slot_id"])
            self.release_direct_lease(lease, rotate=True)
        return None

    def release_direct_lease(self, lease: Optional[Dict[str, Any]], rotate: bool = True) -> None:
        """Tra lai slot proxy da su dung cho docker_proxy de doi sang IP moi."""
        if not lease or lease.get("slot_id") is None or not lease.get("server_url"):
            return
        self._post_json(
            f"{lease['server_url']}/release_proxy",
            {"slot_ids": [lease["slot_id"]], "rotate": bool(rotate)},
            timeout=8.0,
        )
