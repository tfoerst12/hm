"""
Bo quan ly VPNToProxy cho worker_check:
- Nap cau hinh chuan tu vpn_config.json (tuong thich VPNToProxy/config.json).
- Tao dung N cong proxy local (mac dinh 5 cong: 8001..8005) chay ProxyCore + ProxyHealthMonitor.
- Chi lay node NordVPN US (hoac quoc gia trong config) va tu dong xoay IP dinh ky / khi gap loi.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import threading
import time
from typing import Any, Dict, List, Optional

from vpn_core import ProxyCore
from vpn_nord import NordService, ProxyHealthMonitor, check_proxy_alive

logger = logging.getLogger("VPNToProxy")


def load_vpn_config(config_path: str) -> Dict[str, Any]:
    """Doc cau hinh VPNToProxy tu file JSON ket hop bien moi truong."""
    cfg: Dict[str, Any] = {
        "provider": "nord",
        "listen_host": "127.0.0.1",
        "nord_username": "",
        "nord_password": "",
        "nord_base_port": 8001,
        "nord_proxy_count": 3,
        "nord_default_country": "US",
        "auth_enabled": False,
        "auth_username": "",
        "auth_password": "",
        "rotate_interval_seconds": 12,
        "allow_direct_fallback": False,
    }
    if os.path.exists(config_path):
        try:
            with open(config_path, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    cfg.update(data)
        except Exception as exc:
            logger.warning("Loi doc %s: %s", config_path, exc)

    if os.environ.get("NORD_USERNAME"):
        cfg["nord_username"] = os.environ["NORD_USERNAME"].strip()
    if os.environ.get("NORD_PASSWORD"):
        cfg["nord_password"] = os.environ["NORD_PASSWORD"].strip()
    if os.environ.get("NORD_COUNTRY"):
        cfg["nord_default_country"] = os.environ["NORD_COUNTRY"].strip().upper()
    return cfg


class VPNToProxyManager:
    """Quan ly vong doi 5 cong proxy NordVPN voi ProxyCore + ProxyHealthMonitor."""

    def __init__(
        self,
        config_path: str,
        proxy_count: Optional[int] = None,
        nord_username: str = "",
        nord_password: str = "",
    ) -> None:
        self.config_path = config_path
        self.cfg = load_vpn_config(config_path)
        if nord_username.strip():
            self.cfg["nord_username"] = nord_username.strip()
        if nord_password.strip():
            self.cfg["nord_password"] = nord_password.strip()

        self.listen_host = str(self.cfg.get("listen_host", "127.0.0.1") or "127.0.0.1")
        self.base_port = int(self.cfg.get("nord_base_port", 8001) or 8001)
        self.proxy_count = int(proxy_count or self.cfg.get("nord_proxy_count", 3) or 3)
        self.country = str(self.cfg.get("nord_default_country", "US") or "US").strip().upper()
        self.rotate_interval = max(0, int(self.cfg.get("rotate_interval_seconds", 12) or 12))
        self.allow_direct_fallback = bool(self.cfg.get("allow_direct_fallback", False))

        auth_enabled = bool(self.cfg.get("auth_enabled", False))
        self.auth_user = str(self.cfg.get("auth_username", "") or "").strip() if auth_enabled else ""
        self.auth_pass = str(self.cfg.get("auth_password", "") or "").strip() if auth_enabled else ""

        self.nord_service = NordService()
        self.proxies: Dict[int, ProxyCore] = {}
        self.proxy_meta: Dict[int, Dict[str, Any]] = {}
        self.health_monitor = ProxyHealthMonitor(
            proxies=self.proxies,
            proxy_meta=self.proxy_meta,
            recover_callback=self._recover_port,
            interval=45.0,
        )

        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._thread: Optional[threading.Thread] = None
        self._ready_event = threading.Event()
        self._stop_flag = threading.Event()
        self._node_pool: List[Dict[str, Any]] = []
        self._pool_index = 0
        self._pool_lock: Optional[asyncio.Lock] = None
        self._port_locks: Dict[int, asyncio.Lock] = {}
        self._failed_ips: Dict[str, float] = {}
        self.last_error = ""

    def get_proxy_lines(self) -> List[str]:
        """Tra ve danh sach URL proxy local theo thu tu cong."""
        creds = f"{self.auth_user}:{self.auth_pass}@" if self.auth_user else ""
        return [
            f"http://{creds}{self.listen_host}:{port}"
            for port in sorted(self.proxies.keys())
        ]

    def _is_ip_blacklisted(self, station_ip: str) -> bool:
        ts = self._failed_ips.get(station_ip, 0.0)
        if ts and (time.time() - ts) < 300.0:
            return True
        self._failed_ips.pop(station_ip, None)
        return False

    def _fetch_fresh_pool_sync(self) -> List[Dict[str, Any]]:
        need = max(self.proxy_count * 6, 30)
        servers = self.nord_service.fetch_proxy_servers(count=need, country_code=self.country)
        if not servers:
            return []
        active_ips = {
            m.get("station", "")
            for m in self.proxy_meta.values()
            if m.get("station")
        }
        filtered = [
            s for s in servers
            if s.get("station_ip")
            and not self._is_ip_blacklisted(s["station_ip"])
            and s["station_ip"] not in active_ips
        ]
        return filtered or [s for s in servers if not self._is_ip_blacklisted(s.get("station_ip", ""))] or servers

    async def _next_node(self) -> Optional[Dict[str, Any]]:
        if self._pool_lock is None:
            self._pool_lock = asyncio.Lock()
        async with self._pool_lock:
            while self._pool_index < len(self._node_pool):
                cand = self._node_pool[self._pool_index]
                self._pool_index += 1
                if not self._is_ip_blacklisted(cand.get("station_ip", "")):
                    return cand

            fresh = await asyncio.to_thread(self._fetch_fresh_pool_sync)
            if not fresh:
                return None
            self._node_pool = fresh
            self._pool_index = 1
            return self._node_pool[0]

    def _apply_node_to_port(self, port: int, node: Dict[str, Any]) -> None:
        core = self.proxies.get(port)
        if not core:
            return
        nord_user = str(self.cfg.get("nord_username", "") or "").strip()
        nord_pass = str(self.cfg.get("nord_password", "") or "").strip()
        core.update_upstream(
            host=node["proxy_hostname"],
            port=int(node.get("proxy_port", 89) or 89),
            user=nord_user,
            password=nord_pass,
            use_tls=True,
        )
        self.proxy_meta[port] = {
            "provider": "NordVPN",
            "host": node["proxy_hostname"],
            "station": node.get("station_ip", ""),
            "country": node.get("country", self.country),
            "city": node.get("city", ""),
            "name": node.get("name", ""),
            "auth_user": self.auth_user,
            "status": "ONLINE",
        }

    async def _probe_node_direct(self, node: Dict[str, Any], timeout: float = 5.0) -> tuple[bool, str]:
        """Kiem tra truc tiep node NordVPN SSL bang HTTP CONNECT truoc khi gan vao port."""
        import base64
        import ssl

        host = str(node.get("proxy_hostname", "") or "")
        port = int(node.get("proxy_port", 89) or 89)
        nord_user = str(self.cfg.get("nord_username", "") or "").strip()
        nord_pass = str(self.cfg.get("nord_password", "") or "").strip()
        if not host or not nord_user or not nord_pass:
            return False, "Thieu thong tin node hoac credentials"

        writer: Optional[asyncio.StreamWriter] = None
        try:
            ctx = ssl.create_default_context()
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port, ssl=ctx, server_hostname=host),
                timeout=timeout,
            )
            creds = base64.b64encode(f"{nord_user}:{nord_pass}".encode()).decode()
            req = (
                f"CONNECT login.microsoftonline.com:443 HTTP/1.1\r\n"
                f"Host: login.microsoftonline.com:443\r\n"
                f"Proxy-Authorization: Basic {creds}\r\n"
                f"Proxy-Connection: keep-alive\r\n\r\n"
            ).encode("latin-1")
            writer.write(req)
            await asyncio.wait_for(writer.drain(), timeout=timeout)
            line = await asyncio.wait_for(reader.readline(), timeout=timeout)
            if b"200" in line:
                return True, "OK"
            text = line.decode("latin-1", errors="replace").strip()
            return False, text
        except Exception as exc:
            return False, str(exc)
        finally:
            if writer:
                try:
                    writer.close()
                except Exception:
                    pass

    async def _recover_port(self, port: int, err: str = "") -> bool:
        """Thay node NordVPN moi da duoc kiem tra song truc tiep cho cong bi loi."""
        lock = self._port_locks.setdefault(port, asyncio.Lock())
        if lock.locked():
            async with lock:
                meta = self.proxy_meta.get(port, {})
                return bool(meta.get("host"))

        async with lock:
            old_station = self.proxy_meta.get(port, {}).get("station", "")
            if old_station:
                self._failed_ips[old_station] = time.time()

            for attempt in range(4):
                node = await self._next_node()
                if not node:
                    return False
                ok, msg = await self._probe_node_direct(node, timeout=5.0)
                if ok:
                    self._apply_node_to_port(port, node)
                    logger.info("Port %d da doi sang node %s (%s)", port, node["proxy_hostname"], node.get("station_ip", ""))
                    return True
                if "407" in msg:
                    self.last_error = msg
                    await asyncio.sleep(0.6 * (attempt + 1))
                self._failed_ips[node.get("station_ip", "")] = time.time()
            return False

    async def _on_rotate_request(self, port: int) -> Optional[str]:
        ok = await self._recover_port(port, "HelpUs manual rotate")
        if ok:
            return self.proxy_meta.get(port, {}).get("station")
        return None

    async def _rotate_all_once(self) -> int:
        fresh = await asyncio.to_thread(self._fetch_fresh_pool_sync)
        if not fresh:
            return 0
        self._node_pool = fresh
        self._pool_index = 0
        rotated = 0
        for port in sorted(self.proxies.keys()):
            for _ in range(2):
                node = await self._next_node()
                if not node:
                    break
                ok, _ = await self._probe_node_direct(node, timeout=5.0)
                if ok:
                    self._apply_node_to_port(port, node)
                    rotated += 1
                    break
        return rotated

    async def _bootstrap_and_run(self) -> None:
        try:
            nord_user = str(self.cfg.get("nord_username", "") or "").strip()
            nord_pass = str(self.cfg.get("nord_password", "") or "").strip()
            if not nord_user or not nord_pass:
                self.last_error = "Chua cau hinh nord_username / nord_password"
                return

            pool = await asyncio.to_thread(self._fetch_fresh_pool_sync)
            if not pool:
                self.last_error = f"Khong lay duoc danh sach server NordVPN ({self.country})"
                return

            self._node_pool = pool
            self._pool_index = 0

            for idx in range(self.proxy_count):
                port = self.base_port + idx
                core = ProxyCore(
                    listen_host=self.listen_host,
                    listen_port=port,
                    auth_user=self.auth_user,
                    auth_pass=self.auth_pass,
                    allow_direct_fallback=self.allow_direct_fallback,
                    on_upstream_failure=self._recover_port,
                    on_rotate_request=self._on_rotate_request,
                )
                await core.start()
                self.proxies[port] = core
                self._port_locks[port] = asyncio.Lock()
                node = await self._next_node()
                if node:
                    self._apply_node_to_port(port, node)

            # Kiem tra cong dau tien voi jitter + backoff de tranh 407 tam thoi khi nhieu worker cung khoi dong
            import random
            await asyncio.sleep(random.uniform(0.3, 1.8))
            first_port = self.base_port
            verified_ok = False
            last_msg = ""
            for probe_idx in range(3):
                alive, _, msg = await check_proxy_alive(
                    host=self.listen_host,
                    port=first_port,
                    auth_user=self.auth_user,
                    auth_pass=self.auth_pass,
                    timeout=8.0,
                )
                if alive:
                    verified_ok = True
                    break
                last_msg = msg
                if "407" in msg:
                    await asyncio.sleep(2.0 * (probe_idx + 1))
                node = await self._next_node()
                if not node:
                    break
                self._apply_node_to_port(first_port, node)

            if not verified_ok and "407" in last_msg:
                host_used = self.proxy_meta.get(first_port, {}).get("host", "")
                self.last_error = (
                    f"NordVPN tu choi tai khoan (407) tai {host_used} "
                    f"(user_len={len(nord_user)}, pass_len={len(nord_pass)}). "
                    f"Co the tai khoan bi gioi han luot ket noi dong thoi hoac bi tam khoa."
                )
                return
            if not verified_ok:
                await self._recover_port(first_port, last_msg)

            self.health_monitor.start()
            logger.info(
                "VPNToProxy san sang: %d cong (%d..%d) - NordVPN %s",
                len(self.proxies),
                self.base_port,
                self.base_port + self.proxy_count - 1,
                self.country,
            )
        except Exception as exc:
            self.last_error = str(exc)
            logger.exception("Loi khoi tao VPNToProxy: %s", exc)
        finally:
            self._ready_event.set()

        while not self._stop_flag.is_set():
            if self.rotate_interval <= 0:
                await asyncio.sleep(0.5)
                continue
            elapsed = 0.0
            while elapsed < self.rotate_interval and not self._stop_flag.is_set():
                await asyncio.sleep(0.5)
                elapsed += 0.5
            if self._stop_flag.is_set():
                break
            try:
                await self._rotate_all_once()
            except Exception as exc:
                logger.debug("Loi xoay vong IP dinh ky: %s", exc)

    def _thread_main(self) -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        self._loop = loop
        try:
            loop.run_until_complete(self._bootstrap_and_run())
        finally:
            async def _cleanup() -> None:
                await self.health_monitor.stop()
                for core in list(self.proxies.values()):
                    await core.stop()
                self.proxies.clear()
                current_t = asyncio.current_task()
                pending = [t for t in asyncio.all_tasks() if t is not current_t and not t.done()]
                for t in pending:
                    t.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)

            try:
                loop.run_until_complete(_cleanup())
            except Exception:
                pass
            loop.close()
            self._loop = None

    def start(self, wait_timeout: float = 20.0) -> List[str]:
        """Khoi dong 5 cong NordVPN local va tra ve danh sach proxy URL."""
        self.last_error = ""
        self._stop_flag.clear()
        self._ready_event.clear()
        self._thread = threading.Thread(target=self._thread_main, daemon=True)
        self._thread.start()
        self._ready_event.wait(timeout=wait_timeout)
        if self.last_error:
            self.stop()
            return []
        return self.get_proxy_lines()

    def stop(self) -> None:
        self._stop_flag.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=3.0)
        self._thread = None
