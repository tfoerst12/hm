"""
NordService & ProxyHealthMonitor lay chuan tu VPNToProxy:
- Truy van API NordVPN lay danh sach node proxy SSL (port 89) theo quoc gia (mac dinh US).
- Giam sat suc khoe cac cong proxy local va tu dong goi callback phuc hoi khi node die.
"""

from __future__ import annotations

import asyncio
import json
import logging
import ssl
import time
import urllib.request
from typing import Any, Callable, Coroutine, Dict, List, Optional, Tuple

logger = logging.getLogger("VPNToProxy.Nord")


class NordService:
    BASE_URL = "https://api.nordvpn.com/v1"
    COUNTRY_FALLBACK = {
        "US": 228, "UK": 227, "GB": 227, "SG": 195, "JP": 108,
        "DE": 81, "FR": 74, "VN": 234, "CA": 38, "AU": 13,
        "NL": 153, "HK": 96, "KR": 114, "TW": 208, "IN": 100,
        "TH": 212, "ID": 102, "MY": 130, "PH": 173, "BR": 30,
    }

    def __init__(self) -> None:
        self._countries_cache: List[Dict[str, Any]] = []

    def get_countries(self) -> List[Dict[str, Any]]:
        """Lay danh sach quoc gia ho tro tu NordVPN API (co cache)."""
        if self._countries_cache:
            return self._countries_cache

        url = f"{self.BASE_URL}/servers/countries"
        req = urllib.request.Request(
            url,
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/124.0.0.0"},
        )
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                self._countries_cache = [
                    {"id": c["id"], "name": c["name"], "code": c["code"]}
                    for c in data
                ]
                return self._countries_cache
        except Exception:
            return []

    def get_country_id_by_code(self, country_code: str) -> Optional[int]:
        """Tim ID quoc gia tu ma code (vd: US -> 228)."""
        code = (country_code or "").upper().strip()
        if not code or code == "ALL":
            return None
        if code in self.COUNTRY_FALLBACK:
            return self.COUNTRY_FALLBACK[code]
        countries = self.get_countries()
        for c in countries:
            if c.get("code", "").upper() == code:
                return c.get("id")
        return None

    def fetch_proxy_servers(
        self,
        count: int = 10,
        country_code: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """Lay danh sach server NordVPN co dich vu HTTPS SSL Proxy."""
        limit = max(count * 3, 25)
        url = f"{self.BASE_URL}/servers/recommendations?limit={limit}"

        if country_code:
            c_id = self.get_country_id_by_code(country_code)
            if c_id:
                url += f"&filters[country_id]={c_id}"

        req = urllib.request.Request(
            url,
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/124.0.0.0"},
        )
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                servers = json.loads(resp.read().decode("utf-8"))
        except Exception as exc:
            logger.warning("Khong the lay danh sach server tu NordVPN API: %s", exc)
            return []

        results: List[Dict[str, Any]] = []
        for s in servers:
            hostname = s.get("hostname", "")
            station = s.get("station", "")
            load = s.get("load", 0)
            name = s.get("name", "")
            locs = s.get("locations", [])
            country_name = locs[0].get("country", {}).get("name", "Unknown") if locs else "Unknown"
            city_name = locs[0].get("country", {}).get("city", {}).get("name", "Unknown") if locs else "Unknown"

            proxy_hostname = ""
            proxy_port = 89
            for tech in s.get("technologies", []):
                if tech.get("identifier") in ("proxy_ssl", "proxy_ssl_cybersec", "proxy"):
                    for meta in tech.get("metadata", []):
                        if meta.get("name") == "proxy_hostname":
                            proxy_hostname = meta.get("value", "")
                        elif meta.get("name") == "proxy_port":
                            try:
                                proxy_port = int(meta.get("value", 89))
                            except Exception:
                                pass
                    if proxy_hostname:
                        break

            if not proxy_hostname and hostname and "." in hostname:
                parts = hostname.split(".", 1)
                proxy_hostname = f"{parts[0]}.proxy.{parts[1]}"

            if proxy_hostname:
                results.append({
                    "country": country_name,
                    "city": city_name,
                    "name": name,
                    "hostname": hostname,
                    "proxy_hostname": proxy_hostname,
                    "proxy_port": proxy_port,
                    "station_ip": station,
                    "load": load,
                })
                if len(results) >= count:
                    break

        return results


async def check_proxy_alive(
    host: str = "127.0.0.1",
    port: int = 8001,
    auth_user: str = "",
    auth_pass: str = "",
    timeout: float = 5.0,
) -> Tuple[bool, int, str]:
    """Kiem tra cong proxy local bang HTTP CONNECT toi 1.1.1.1:443."""
    import base64

    t0 = time.monotonic()
    writer: Optional[asyncio.StreamWriter] = None
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port),
            timeout=timeout,
        )
        headers = [
            "CONNECT 1.1.1.1:443 HTTP/1.1",
            "Host: 1.1.1.1:443",
        ]
        if auth_user:
            creds = base64.b64encode(f"{auth_user}:{auth_pass}".encode()).decode()
            headers.append(f"Proxy-Authorization: Basic {creds}")
        headers.append("Connection: keep-alive")
        req = "\r\n".join(headers) + "\r\n\r\n"

        writer.write(req.encode("latin-1"))
        await asyncio.wait_for(writer.drain(), timeout=timeout)

        resp_line = await asyncio.wait_for(reader.readline(), timeout=timeout)
        latency_ms = int((time.monotonic() - t0) * 1000)

        if b"200" in resp_line:
            return True, latency_ms, "Ket noi on dinh"
        extra = b""
        try:
            extra = await asyncio.wait_for(reader.read(512), timeout=1.0)
        except Exception:
            pass
        text = (resp_line + b" " + extra).decode("latin-1", errors="replace").strip()
        return False, latency_ms, f"Upstream tu choi: {text}"
    except asyncio.TimeoutError:
        return False, int((time.monotonic() - t0) * 1000), "Timeout"
    except Exception as exc:
        return False, int((time.monotonic() - t0) * 1000), str(exc)
    finally:
        if writer:
            try:
                writer.close()
            except Exception:
                pass


class ProxyHealthMonitor:
    """Bo giam sat suc khoe cac cong proxy va tu dong thay node moi khi gap loi."""

    def __init__(
        self,
        proxies: Dict[int, Any],
        proxy_meta: Dict[int, Dict[str, Any]],
        recover_callback: Optional[Callable[[int, str], Coroutine[Any, Any, bool]]] = None,
        interval: float = 20.0,
    ) -> None:
        self.proxies = proxies
        self.proxy_meta = proxy_meta
        self.recover_callback = recover_callback
        self.interval = interval
        self._running = False
        self.is_enabled = True
        self._task: Optional[asyncio.Task] = None
        self.port_stats: Dict[int, Dict[str, Any]] = {}
        self.total_healed_count = 0
        self.last_global_check = 0.0

    def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._monitor_loop())

    async def stop(self) -> None:
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    def clear(self) -> None:
        self.port_stats.clear()

    async def check_single_proxy(self, port: int) -> Dict[str, Any]:
        if port not in self.proxies:
            return {"port": port, "status": "NOT_FOUND", "latency_ms": 0, "message": "Port khong ton tai"}

        meta = self.proxy_meta.get(port, {})
        proxy_obj = self.proxies.get(port)
        auth_user = meta.get("auth_user", "")
        auth_pass = getattr(proxy_obj, "auth_pass", "") if proxy_obj else ""

        alive, latency, message = await check_proxy_alive(
            host="127.0.0.1",
            port=port,
            auth_user=auth_user,
            auth_pass=auth_pass,
            timeout=5.0,
        )

        stat = self.port_stats.setdefault(port, {
            "status": "ONLINE",
            "latency_ms": 0,
            "last_checked": 0.0,
            "consecutive_failures": 0,
            "auto_healed_count": 0,
            "last_error": "",
        })
        stat["last_checked"] = time.time()
        stat["latency_ms"] = latency

        if alive:
            stat["status"] = "ONLINE"
            stat["consecutive_failures"] = 0
            stat["last_error"] = ""
            if port in self.proxy_meta:
                self.proxy_meta[port]["status"] = "ONLINE"
                self.proxy_meta[port]["latency_ms"] = latency
            return {"port": port, "status": "ONLINE", "latency_ms": latency, "message": message}

        stat["consecutive_failures"] += 1
        stat["status"] = "DEAD"
        stat["last_error"] = message
        if port in self.proxy_meta:
            self.proxy_meta[port]["status"] = "DEAD"

        healed = False
        if self.recover_callback and "407" not in message:
            stat["status"] = "RECOVERING"
            if port in self.proxy_meta:
                self.proxy_meta[port]["status"] = "RECOVERING"
            try:
                healed = await self.recover_callback(port, message)
            except Exception as rec_err:
                stat["last_error"] = f"Loi khi phuc hoi: {rec_err}"

            if healed:
                await asyncio.sleep(0.5)
                re_alive, re_latency, _ = await check_proxy_alive(
                    host="127.0.0.1",
                    port=port,
                    auth_user=auth_user,
                    auth_pass=auth_pass,
                    timeout=5.0,
                )
                if re_alive:
                    stat["status"] = "ONLINE"
                    stat["consecutive_failures"] = 0
                    stat["auto_healed_count"] += 1
                    stat["latency_ms"] = re_latency
                    stat["last_error"] = ""
                    self.total_healed_count += 1
                    if port in self.proxy_meta:
                        self.proxy_meta[port]["status"] = "ONLINE"
                        self.proxy_meta[port]["latency_ms"] = re_latency
                    return {
                        "port": port,
                        "status": "ONLINE",
                        "latency_ms": re_latency,
                        "message": "Da tu dong thay node moi",
                        "auto_healed": True,
                    }

        return {"port": port, "status": stat["status"], "latency_ms": 0, "message": message, "auto_healed": healed}

    async def check_all(self) -> Dict[str, Any]:
        ports = list(self.proxies.keys())
        if not ports:
            self.last_global_check = time.time()
            return {"checked": 0, "results": []}
        results = await asyncio.gather(*(self.check_single_proxy(p) for p in ports), return_exceptions=True)
        clean_results = [r if isinstance(r, dict) else {"status": "ERROR", "message": str(r)} for r in results]
        self.last_global_check = time.time()
        return {"checked": len(clean_results), "results": clean_results, "timestamp": self.last_global_check}

    async def _monitor_loop(self) -> None:
        while self._running:
            try:
                await asyncio.sleep(self.interval)
                if self.is_enabled and self.proxies:
                    await self.check_all()
            except asyncio.CancelledError:
                break
            except Exception:
                await asyncio.sleep(3)
