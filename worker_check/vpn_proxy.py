"""
Module VPNToProxy tich hop cho worker_check:
- Su dung cau hinh chuan cua VPNToProxy (vpn_config.json).
- Tao dung 5 cong proxy local (8001..8005) tuong ung voi 5 luong check.
- Tu dong lay pool IP tu NordVPN (neu co credentials) hoac Proxy HTTP cong cong (auto),
  va xoay vong doi IP lien tuc moi 12 giay hoac ngay khi gap loi de 1 IP khong check qua nhieu acc.
"""

from __future__ import annotations
import asyncio
import base64
import json
import logging
import os
import re
import ssl
import threading
import time
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

logger = logging.getLogger("VPNToProxy")

NORD_API_BASE = "https://api.nordvpn.com/v1"
GEONODE_HTTP_API = "https://proxylist.geonode.com/api/proxy-list?limit=150&page=1&protocols=http&country={country}&sort_by=lastChecked&sort_type=desc"
PROXYSCRAPE_HTTP_API = "https://api.proxyscrape.com/v2/?request=displayproxies&protocol=http&timeout=5000&country={country}&ssl=all&anonymity=all"


def load_vpn_config(config_path: str) -> Dict[str, Any]:
    default_cfg = {
        "provider": "auto",
        "listen_host": "127.0.0.1",
        "nord_username": "",
        "nord_password": "",
        "nord_base_port": 8001,
        "nord_proxy_count": 5,
        "nord_default_country": "US",
        "free_default_country": "US",
        "rotate_interval_seconds": 12,
        "allow_direct_fallback": True,
    }
    if os.path.exists(config_path):
        try:
            with open(config_path, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    default_cfg.update(data)
        except Exception as exc:
            logger.warning("Loi doc %s: %s", config_path, exc)
    # Cho phep ghi de qua env neu muon, nhung khong bat buoc
    if os.environ.get("NORD_USERNAME"):
        default_cfg["nord_username"] = os.environ["NORD_USERNAME"].strip()
    if os.environ.get("NORD_PASSWORD"):
        default_cfg["nord_password"] = os.environ["NORD_PASSWORD"].strip()
    return default_cfg


def _parse_proxy_line(line: str) -> Optional[Dict[str, Any]]:
    raw = re.sub(r"^https?://", "", str(line or "").strip())
    if not raw:
        return None
    if "@" in raw:
        auth, host_p = raw.split("@", 1)
        u, p = (auth.split(":", 1) + [""])[:2]
        hp = host_p.split(":")
        if len(hp) == 2 and hp[1].isdigit():
            return {"host": hp[0], "port": int(hp[1]), "user": u, "pass": p, "ip": hp[0]}
    parts = raw.split(":")
    if len(parts) == 4 and parts[1].isdigit():
        return {"host": parts[0], "port": int(parts[1]), "user": parts[2], "pass": parts[3], "ip": parts[0]}
    if len(parts) == 2 and parts[1].isdigit():
        return {"host": parts[0], "port": int(parts[1]), "user": "", "pass": "", "ip": parts[0]}
    return None


def fetch_nord_servers(count: int = 25, country_code: str = "") -> List[Dict[str, Any]]:
    """Lay danh sach server NordVPN proxy (moi server mot IP khac nhau)."""
    url = f"{NORD_API_BASE}/servers/recommendations?limit={max(count * 2, 30)}"
    if country_code:
        try:
            req_c = urllib.request.Request(f"{NORD_API_BASE}/servers/countries", headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req_c, timeout=8) as r:
                for c in json.loads(r.read().decode("utf-8")):
                    if c.get("code", "").upper() == country_code.strip().upper():
                        url += f"&filters[country_id]={c['id']}"
                        break
        except Exception:
            pass
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=12) as resp:
            raw_servers = json.loads(resp.read().decode("utf-8"))
    except Exception as exc:
        logger.warning("Loi ket noi NordVPN API: %s", exc)
        return []

    out: List[Dict[str, Any]] = []
    seen_ips = set()
    for s in raw_servers:
        ip = s.get("station", "")
        if not ip or ip in seen_ips:
            continue
        hostname = s.get("hostname", "")
        proxy_host = ""
        for tech in s.get("technologies", []):
            if tech.get("identifier") in ("proxy_ssl", "proxy_ssl_cybersec", "proxy"):
                for m in tech.get("metadata", []):
                    if m.get("name") == "proxy_hostname":
                        proxy_host = m.get("value", "")
                        break
                if proxy_host:
                    break
        if not proxy_host and "." in hostname:
            left, right = hostname.split(".", 1)
            proxy_host = f"{left}.proxy.{right}"
        if proxy_host:
            seen_ips.add(ip)
            out.append({"host": proxy_host, "port": 89, "ip": ip})
            if len(out) >= count:
                break
    return out


def fetch_free_http_proxies(limit: int = 60, country_code: str = "US") -> List[Dict[str, Any]]:
    """Lay nguon HTTP proxy mien phi chi theo ma quoc gia (mac dinh US) tu Geonode + ProxyScrape."""
    target_cc = (country_code or "US").strip().upper()
    nodes: List[Dict[str, Any]] = []
    seen = set()
    geonode_url = GEONODE_HTTP_API.format(country=target_cc)
    proxyscrape_url = PROXYSCRAPE_HTTP_API.format(country=target_cc)
    for api_url, parser_type in ((geonode_url, "json"), (proxyscrape_url, "text")):
        try:
            req = urllib.request.Request(api_url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=8) as resp:
                raw = resp.read().decode("utf-8", errors="ignore")
                if parser_type == "json":
                    for it in json.loads(raw).get("data", []):
                        item_cc = str(it.get("country") or "").strip().upper()
                        if target_cc and item_cc != target_cc:
                            continue
                        h, p = it.get("ip"), it.get("port")
                        if h and p and f"{h}:{p}" not in seen:
                            seen.add(f"{h}:{p}")
                            nodes.append({"host": str(h), "port": int(p), "user": "", "pass": "", "ip": str(h), "country": item_cc or target_cc})
                else:
                    for ln in raw.splitlines():
                        ln = ln.strip()
                        if ":" in ln and ln not in seen:
                            h, p = ln.split(":", 1)
                            if p.isdigit():
                                seen.add(ln)
                                nodes.append({"host": h, "port": int(p), "user": "", "pass": "", "ip": h, "country": target_cc})
        except Exception:
            pass
        if len(nodes) >= limit:
            break
    return nodes[:limit]


class ProxyCore:
    """Bo chuyen tiep HTTP CONNECT / HTTP toi VPN upstream hoac direct fallback."""

    def __init__(
        self,
        listen_host: str,
        listen_port: int,
        allow_direct_fallback: bool = True,
        on_failure=None,
    ):
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.allow_direct_fallback = allow_direct_fallback
        self.on_failure = on_failure
        self.upstream_host: Optional[str] = None
        self.upstream_port: Optional[int] = None
        self.up_user: str = ""
        self.up_pass: str = ""
        self.server: Optional[asyncio.Server] = None
        self._running = False

    def update_upstream(self, host: Optional[str], port: Optional[int], user: str = "", password: str = "") -> None:
        self.upstream_host = host
        self.upstream_port = port
        self.up_user = user
        self.up_pass = password

    async def start(self) -> None:
        self._running = True
        self.server = await asyncio.start_server(
            self._handle_client, self.listen_host, self.listen_port, reuse_address=True
        )

    async def stop(self) -> None:
        self._running = False
        if self.server:
            self.server.close()
            try:
                await self.server.wait_closed()
            except Exception:
                pass

    async def _connect_upstream(self, dest_host: str, dest_port: int) -> Tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        if self.upstream_host and self.upstream_port:
            use_ssl = (self.upstream_port in (89, 443)) or ("nordvpn.com" in self.upstream_host)
            ssl_ctx = ssl.create_default_context() if use_ssl else None
            r, w = await asyncio.wait_for(
                asyncio.open_connection(
                    self.upstream_host,
                    self.upstream_port,
                    ssl=ssl_ctx,
                    server_hostname=self.upstream_host if use_ssl else None,
                ),
                timeout=6.0,
            )
            auth_h = ""
            if self.up_user and self.up_pass:
                b64 = base64.b64encode(f"{self.up_user}:{self.up_pass}".encode()).decode()
                auth_h = f"Proxy-Authorization: Basic {b64}\r\n"
            req = (
                f"CONNECT {dest_host}:{dest_port} HTTP/1.1\r\n"
                f"Host: {dest_host}:{dest_port}\r\n{auth_h}"
                f"User-Agent: Mozilla/5.0\r\nProxy-Connection: Keep-Alive\r\n\r\n"
            )
            w.write(req.encode())
            await w.drain()
            resp_line = await asyncio.wait_for(r.readline(), timeout=6.0)
            if b"200" not in resp_line:
                w.close()
                raise ConnectionError(f"Upstream rejected: {resp_line.decode(errors='ignore').strip()}")
            while True:
                line = await r.readline()
                if not line or line in (b"\r\n", b"\n"):
                    break
            return r, w
        return await asyncio.wait_for(asyncio.open_connection(dest_host, dest_port), timeout=8.0)

    async def _handle_client(self, cr: asyncio.StreamReader, cw: asyncio.StreamWriter) -> None:
        ur = uw = None
        established = False
        try:
            first = await asyncio.wait_for(cr.readline(), timeout=10.0)
            parts = first.decode("utf-8", errors="ignore").strip().split()
            if len(parts) < 2:
                return
            method, target = parts[0].upper(), parts[1]
            while True:
                ln = await cr.readline()
                if not ln or ln in (b"\r\n", b"\n"):
                    break

            if target == "/__rotate_ip":
                if self.on_failure:
                    self.on_failure(self.listen_port)
                cw.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                await cw.drain()
                return

            if method == "CONNECT":
                dh, dp_s = target.split(":", 1) if ":" in target else (target, "443")
                dp = int(dp_s)
            else:
                dh, dp = target.split(":", 1)[0], 80

            try:
                ur, uw = await self._connect_upstream(dh, dp)
            except Exception:
                if self.on_failure:
                    self.on_failure(self.listen_port)
                if self.allow_direct_fallback:
                    ur, uw = await asyncio.wait_for(asyncio.open_connection(dh, dp), timeout=8.0)
                else:
                    raise

            if method == "CONNECT":
                cw.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                await cw.drain()
                established = True

            t1 = asyncio.create_task(self._pipe(cr, uw))
            t2 = asyncio.create_task(self._pipe(ur, cw))
            _, pending = await asyncio.wait([t1, t2], return_when=asyncio.FIRST_COMPLETED)
            for p in pending:
                p.cancel()
        except Exception:
            if not established:
                try:
                    cw.write(b"HTTP/1.1 502 Bad Gateway\r\nConnection: close\r\n\r\n")
                    await cw.drain()
                except Exception:
                    pass
        finally:
            for w in (cw, uw):
                if w:
                    try:
                        w.close()
                    except Exception:
                        pass

    async def _pipe(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while self._running:
                data = await reader.read(65536)
                if not data:
                    break
                writer.write(data)
                await writer.drain()
        except Exception:
            pass


class VPNToProxyManager:
    """
    Quan ly dung N cong proxy (mac dinh 5 cong theo 5 luong) su dung cau hinh VPNToProxy.
    Tu dong xoay IP lien tuc moi N giay de moi IP chi check it tai khoan, tranh bi limit.
    """

    def __init__(
        self,
        config_path: str,
        proxy_count: int = 5,
        upstream_proxies: Optional[List[str]] = None,
    ):
        self.cfg = load_vpn_config(config_path)
        self.base_port = int(self.cfg.get("nord_base_port", 8001))
        self.proxy_count = max(1, int(proxy_count or self.cfg.get("nord_proxy_count", 5)))
        self.listen_host = str(self.cfg.get("listen_host", "127.0.0.1"))
        self.nord_user = str(self.cfg.get("nord_username", "")).strip()
        self.nord_pass = str(self.cfg.get("nord_password", "")).strip()
        self.nord_country = str(self.cfg.get("nord_default_country", "US") or "US").strip().upper()
        self.free_country = str(self.cfg.get("free_default_country", "US") or "US").strip().upper()
        self.rotate_interval = max(5, int(self.cfg.get("rotate_interval_seconds", 12)))
        self.allow_direct_fallback = bool(self.cfg.get("allow_direct_fallback", True))

        self.custom_upstreams: List[Dict[str, Any]] = []
        for ln in (upstream_proxies or []):
            parsed = _parse_proxy_line(ln)
            if parsed:
                self.custom_upstreams.append(parsed)

        self.pool: List[Dict[str, Any]] = []
        self._pool_idx = 0
        self._lock = threading.Lock()
        self._cores: List[ProxyCore] = []
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()

        self.proxies: List[str] = [
            f"http://127.0.0.1:{self.base_port + i}" for i in range(self.proxy_count)
        ]

    def _refresh_pool(self) -> None:
        if self.nord_user and self.nord_pass:
            nodes = fetch_nord_servers(count=max(25, self.proxy_count * 4), country_code=self.nord_country)
            for n in nodes:
                n["user"] = self.nord_user
                n["pass"] = self.nord_pass
            if nodes:
                self.pool = nodes
                return
        if self.custom_upstreams:
            self.pool = list(self.custom_upstreams)
            return
        nodes = fetch_free_http_proxies(limit=60, country_code=self.free_country)
        if nodes:
            self.pool = nodes

    def _next_upstream(self) -> Optional[Dict[str, Any]]:
        with self._lock:
            if not self.pool:
                return None
            node = self.pool[self._pool_idx % len(self.pool)]
            self._pool_idx += 1
            return node

    def _rotate_port(self, port: int) -> None:
        if not self.pool or (self._pool_idx >= len(self.pool)):
            self._pool_idx = 0
            self._refresh_pool()
        node = self._next_upstream()
        for c in self._cores:
            if c.listen_port == port:
                if node:
                    c.update_upstream(node["host"], node["port"], node.get("user", ""), node.get("pass", ""))
                    logger.info("Da doi IP moi cho cong %d -> %s", port, node.get("ip") or node["host"])
                else:
                    c.update_upstream(None, None)
                break

    def rotate_all(self) -> None:
        if not self.pool or (self._pool_idx >= len(self.pool)):
            self._pool_idx = 0
            self._refresh_pool()
        assigned_ips = []
        for c in self._cores:
            node = self._next_upstream()
            if node:
                c.update_upstream(node["host"], node["port"], node.get("user", ""), node.get("pass", ""))
                assigned_ips.append(node.get("ip") or node["host"])
            else:
                c.update_upstream(None, None)
        if assigned_ips:
            logger.info("Da xoay IP moi cho %d proxy (%d..%d): %s",
                        len(self._cores), self.base_port, self.base_port + self.proxy_count - 1,
                        ", ".join(assigned_ips[:5]))

    def start(self) -> List[str]:
        if self._thread and self._thread.is_alive():
            return list(self.proxies)
        self._stop_event.clear()
        self._refresh_pool()
        ready = threading.Event()

        def _run() -> None:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            self._loop = loop

            async def _init():
                for i in range(self.proxy_count):
                    core = ProxyCore(
                        listen_host=self.listen_host,
                        listen_port=self.base_port + i,
                        allow_direct_fallback=self.allow_direct_fallback,
                        on_failure=self._rotate_port,
                    )
                    await core.start()
                    self._cores.append(core)
                self.rotate_all()

            loop.run_until_complete(_init())
            ready.set()
            try:
                loop.run_forever()
            finally:
                for c in self._cores:
                    try:
                        loop.run_until_complete(c.stop())
                    except Exception:
                        pass
                loop.close()

        self._thread = threading.Thread(target=_run, daemon=True, name="VPNToProxyThread")
        self._thread.start()
        ready.wait(timeout=10.0)

        # Luong doi IP lien tuc moi rotate_interval giay
        threading.Thread(target=self._rotation_loop, daemon=True, name="VPNToProxyRotator").start()
        logger.info("Da khoi dong %d cong proxy VPNToProxy (%d..%d), chu ky doi IP %ds",
                    self.proxy_count, self.base_port, self.base_port + self.proxy_count - 1, self.rotate_interval)
        return list(self.proxies)

    def _rotation_loop(self) -> None:
        while not self._stop_event.is_set():
            self._stop_event.wait(self.rotate_interval)
            if self._stop_event.is_set():
                break
            try:
                self.rotate_all()
            except Exception as exc:
                logger.debug("Loi rotation_loop: %s", exc)

    def stop(self) -> None:
        self._stop_event.set()
        if self._loop and self._loop.is_running():
            self._loop.call_soon_threadsafe(self._loop.stop)
        if self._thread:
            self._thread.join(timeout=3.0)
        self._cores.clear()
