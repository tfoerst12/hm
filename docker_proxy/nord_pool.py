"""
Quan ly kho 100 proxy NordVPN US cho moi server docker_proxy:
- Khoi tao dung 100 slot proxy (mac dinh 100 slot).
- Cap phat lan luot theo con tro xoay vong (round-robin) cho cac worker_check.
- Slot nao da su dung hoac tra lai se lap tuc duoc doi sang IP moi khac hoan toan cac IP da dung gan day.
"""

from __future__ import annotations

from collections import deque
import json
import logging
import os
import threading
import time
from typing import Any, Deque, Dict, List, Optional, Set
import urllib.request

logger = logging.getLogger("DockerProxyPool")

NORD_API_BASE = "https://api.nordvpn.com/v1"
COUNTRY_FALLBACK = {
    "US": 228, "UK": 227, "GB": 227, "SG": 195, "JP": 108,
    "DE": 81, "FR": 74, "VN": 234, "CA": 38, "AU": 13,
    "NL": 153, "HK": 96, "KR": 114, "TW": 208, "IN": 100,
}


def load_proxy_config(config_path: str) -> Dict[str, Any]:
    cfg: Dict[str, Any] = {
        "provider": "nord",
        "listen_host": "0.0.0.0",
        "nord_username": "",
        "nord_password": "",
        "nord_base_port": 8001,
        "nord_proxy_count": 100,
        "nord_default_country": "US",
        "lease_ttl_seconds": 120,
        "expose_local_ports": False,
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
    if os.environ.get("NORD_PROXY_COUNT"):
        try:
            cfg["nord_proxy_count"] = max(1, int(os.environ["NORD_PROXY_COUNT"]))
        except Exception:
            pass
    if os.environ.get("EXPOSE_LOCAL_PORTS") in ("1", "true", "TRUE", "yes"):
        cfg["expose_local_ports"] = True
    return cfg


def parse_nord_server_record(s: Dict[str, Any], default_country: str = "US") -> Optional[Dict[str, Any]]:
    hostname = str(s.get("hostname", "") or "").strip()
    station = str(s.get("station", "") or "").strip()
    if not hostname or not station:
        return None

    proxy_hostname = ""
    proxy_port = 89
    for tech in s.get("technologies", []):
        if tech.get("identifier") in ("proxy_ssl", "proxy_ssl_cybersec", "proxy"):
            for meta in tech.get("metadata", []):
                if meta.get("name") == "proxy_hostname":
                    proxy_hostname = str(meta.get("value", "") or "").strip()
                elif meta.get("name") == "proxy_port":
                    try:
                        proxy_port = int(meta.get("value", 89))
                    except Exception:
                        pass
            if proxy_hostname:
                break

    if not proxy_hostname:
        return None

    locs = s.get("locations", [])
    country_name = locs[0].get("country", {}).get("name", default_country) if locs else default_country
    city_name = locs[0].get("country", {}).get("city", {}).get("name", "") if locs else ""

    return {
        "proxy_hostname": proxy_hostname,
        "proxy_port": proxy_port,
        "station_ip": station,
        "country": country_name,
        "city": city_name,
        "hostname": hostname,
    }


class NordProxyPool:
    """Quan ly 100 slot proxy NordVPN US, cap phat lan luot va doi IP moi khi tra lai."""

    def __init__(self, config_path: str, data_dir: str) -> None:
        self.config_path = config_path
        self.data_dir = data_dir
        os.makedirs(self.data_dir, exist_ok=True)
        self.nord_file = os.path.join(self.data_dir, "nord.json")

        self.cfg = load_proxy_config(config_path)
        self._load_persisted_nord()

        self.slot_count = max(1, int(self.cfg.get("nord_proxy_count", 100) or 100))
        self.base_port = int(self.cfg.get("nord_base_port", 8001) or 8001)
        self.country = str(self.cfg.get("nord_default_country", "US") or "US").strip().upper()
        self.lease_ttl = max(30.0, float(self.cfg.get("lease_ttl_seconds", 120) or 120))

        self._lock = threading.RLock()
        self._fetch_lock = threading.Lock()
        self._replenish_event = threading.Event()
        self._stop_event = threading.Event()

        self.slots: List[Dict[str, Any]] = [
            {
                "slot_id": i,
                "local_port": self.base_port + i,
                "status": "empty",
                "proxy_hostname": "",
                "proxy_port": 89,
                "station_ip": "",
                "country": self.country,
                "city": "",
                "leased_by": "",
                "leased_at": 0.0,
                "use_count": 0,
            }
            for i in range(self.slot_count)
        ]
        self._lease_cursor = 0
        self._reserve_queue: Deque[Dict[str, Any]] = deque()
        self._recently_used_order: Deque[tuple[str, str]] = deque(maxlen=2000)
        self._recently_used_set: Set[str] = set()
        self._recently_used_hosts: Set[str] = set()
        self._catalog_offset = 0

        self.total_leases = 0
        self.total_rotations = 0
        self.last_error = ""
        self._on_slot_updated_cb = None

        self._bg_thread = threading.Thread(target=self._replenisher_loop, daemon=True, name="NordPoolReplenisher")
        self._bg_thread.start()

    def set_slot_updated_callback(self, cb) -> None:
        self._on_slot_updated_cb = cb

    def _load_persisted_nord(self) -> None:
        if not os.path.exists(self.nord_file):
            return
        try:
            with open(self.nord_file, "r", encoding="utf-8") as f:
                d = json.load(f)
                if isinstance(d, dict):
                    if d.get("nord_username"):
                        self.cfg["nord_username"] = str(d["nord_username"]).strip()
                    if d.get("nord_password"):
                        self.cfg["nord_password"] = str(d["nord_password"]).strip()
        except Exception:
            pass

    def set_nord_credentials(self, username: str, password: str) -> None:
        u = str(username or "").strip()
        p = str(password or "").strip()
        with self._lock:
            self.cfg["nord_username"] = u
            self.cfg["nord_password"] = p
            self.last_error = ""
            try:
                with open(self.nord_file, "w", encoding="utf-8") as f:
                    json.dump({"nord_username": u, "nord_password": p}, f, indent=2, ensure_ascii=False)
            except Exception as exc:
                logger.warning("Loi luu nord.json: %s", exc)
        logger.info("Da cap nhat tai khoan NordVPN cho docker_proxy (user_len=%d)", len(u))
        self._replenish_event.set()

    def get_credentials(self) -> tuple[str, str]:
        with self._lock:
            return (
                str(self.cfg.get("nord_username", "") or "").strip(),
                str(self.cfg.get("nord_password", "") or "").strip(),
            )

    def _record_used_ip(self, station_ip: str, proxy_hostname: str = "") -> None:
        ip = str(station_ip or "").strip()
        host = str(proxy_hostname or "").strip().lower()
        if not ip and not host:
            return
        if ip in self._recently_used_set and (not host or host in self._recently_used_hosts):
            return
        if len(self._recently_used_order) >= self._recently_used_order.maxlen:
            old_ip, old_host = self._recently_used_order.popleft()
            self._recently_used_set.discard(old_ip)
            self._recently_used_hosts.discard(old_host)
        self._recently_used_order.append((ip, host))
        if ip:
            self._recently_used_set.add(ip)
        if host:
            self._recently_used_hosts.add(host)

    def _active_ips(self, exclude_slot_id: Optional[int] = None) -> Set[str]:
        return {
            s["station_ip"]
            for s in self.slots
            if s.get("station_ip") and s["slot_id"] != exclude_slot_id
        }

    def _active_hosts(self, exclude_slot_id: Optional[int] = None) -> Set[str]:
        return {
            str(s.get("proxy_hostname", "")).strip().lower()
            for s in self.slots
            if s.get("proxy_hostname") and s["slot_id"] != exclude_slot_id
        }

    def _fetch_nord_nodes(
        self,
        target_count: int = 160,
        skip_ips: Optional[Set[str]] = None,
        skip_hosts: Optional[Set[str]] = None,
    ) -> List[Dict[str, Any]]:
        """Phan trang API NordVPN US de lay du node moi, tuyet doi khong trung IP/host."""
        c_id = COUNTRY_FALLBACK.get(self.country, 228)
        skip_i = skip_ips or set()
        skip_h = skip_hosts or set()
        parsed: List[Dict[str, Any]] = []
        seen_local_ips: Set[str] = set()
        seen_local_hosts: Set[str] = set()

        for page_try in range(8):
            url = f"{NORD_API_BASE}/servers?limit=200&offset={self._catalog_offset}&filters[country_id]={c_id}"
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/124.0.0.0"})
                with urllib.request.urlopen(req, timeout=15) as resp:
                    raw = json.loads(resp.read().decode("utf-8"))
                if not isinstance(raw, list) or not raw:
                    self._catalog_offset = 0
                    break
                for item in raw:
                    node = parse_nord_server_record(item, self.country)
                    if not node:
                        continue
                    ip = node["station_ip"]
                    host = node["proxy_hostname"].strip().lower()
                    if ip in seen_local_ips or host in seen_local_hosts:
                        continue
                    if ip in skip_i or host in skip_h:
                        continue
                    seen_local_ips.add(ip)
                    seen_local_hosts.add(host)
                    parsed.append(node)
                self._catalog_offset = (self._catalog_offset + 200) if len(raw) >= 150 else 0
                if len(parsed) >= target_count or self._catalog_offset == 0:
                    break
            except Exception as exc:
                self.last_error = f"Loi lay NordVPN API: {exc}"
                logger.warning("Loi goi NordVPN API %s: %s", url, exc)
                break
        return parsed

    def _fill_reserve_and_slots(self) -> None:
        with self._fetch_lock:
            with self._lock:
                empty_count = sum(1 for s in self.slots if s["status"] == "empty" or not s.get("proxy_hostname"))
                need_reserve = max(0, 60 - len(self._reserve_queue))
                need_total = empty_count + need_reserve
                if need_total <= 0:
                    return
                skip_ips = self._active_ips() | {n["station_ip"] for n in self._reserve_queue} | self._recently_used_set
                skip_hosts = (
                    self._active_hosts()
                    | {n["proxy_hostname"].strip().lower() for n in self._reserve_queue}
                    | self._recently_used_hosts
                )

            fetched = self._fetch_nord_nodes(
                target_count=max(need_total, 150),
                skip_ips=skip_ips,
                skip_hosts=skip_hosts,
            )
            if not fetched:
                # Neu da xoay het toan bo kho IP My -> xoa lich su da dung nhung VAN CAM trung IP dang active/reserve
                with self._lock:
                    has_history = bool(self._recently_used_set)
                    if has_history:
                        self._recently_used_order.clear()
                        self._recently_used_set.clear()
                        self._recently_used_hosts.clear()
                        self._catalog_offset = 0
                        skip_ips = self._active_ips() | {n["station_ip"] for n in self._reserve_queue}
                        skip_hosts = self._active_hosts() | {n["proxy_hostname"].strip().lower() for n in self._reserve_queue}
                if has_history:
                    fetched = self._fetch_nord_nodes(
                        target_count=max(need_total, 150),
                        skip_ips=skip_ips,
                        skip_hosts=skip_hosts,
                    )
            if not fetched:
                return

            with self._lock:
                active = self._active_ips()
                active_h = self._active_hosts()
                reserve_ips = {n["station_ip"] for n in self._reserve_queue}
                reserve_hosts = {n["proxy_hostname"].strip().lower() for n in self._reserve_queue}

                fresh_candidates = [
                    n for n in fetched
                    if n["station_ip"] not in active
                    and n["proxy_hostname"].strip().lower() not in active_h
                    and n["station_ip"] not in reserve_ips
                    and n["proxy_hostname"].strip().lower() not in reserve_hosts
                    and n["station_ip"] not in self._recently_used_set
                    and n["proxy_hostname"].strip().lower() not in self._recently_used_hosts
                ]

                idx = 0
                for slot in self.slots:
                    if (slot["status"] == "empty" or not slot.get("proxy_hostname")) and idx < len(fresh_candidates):
                        while idx < len(fresh_candidates):
                            node = fresh_candidates[idx]
                            idx += 1
                            if self._assign_node(slot, node):
                                break

                active_after = self._active_ips()
                active_h_after = self._active_hosts()
                for node in fresh_candidates[idx:]:
                    if len(self._reserve_queue) >= 120:
                        break
                    ip = node["station_ip"]
                    host = node["proxy_hostname"].strip().lower()
                    if ip in active_after or host in active_h_after or ip in reserve_ips or host in reserve_hosts:
                        continue
                    self._reserve_queue.append(node)
                    reserve_ips.add(ip)
                    reserve_hosts.add(host)
                self.last_error = ""

    def _assign_node(self, slot: Dict[str, Any], node: Dict[str, Any]) -> bool:
        ip = str(node.get("station_ip", "") or "").strip()
        host = str(node.get("proxy_hostname", "") or "").strip()
        if not ip or not host:
            return False
        sid = slot["slot_id"]
        if ip in self._active_ips(exclude_slot_id=sid) or host.lower() in self._active_hosts(exclude_slot_id=sid):
            return False
        slot["proxy_hostname"] = host
        slot["proxy_port"] = int(node.get("proxy_port", 89) or 89)
        slot["station_ip"] = ip
        slot["country"] = node.get("country", self.country)
        slot["city"] = node.get("city", "")
        slot["status"] = "ready"
        slot["leased_by"] = ""
        slot["leased_at"] = 0.0
        if self._on_slot_updated_cb:
            try:
                self._on_slot_updated_cb(sid, slot)
            except Exception:
                pass
        return True

    def _pop_fresh_node_locked(self, exclude_ip: str = "", exclude_host: str = "") -> Optional[Dict[str, Any]]:
        active = self._active_ips()
        active_h = self._active_hosts()
        attempts = len(self._reserve_queue)
        for _ in range(attempts):
            cand = self._reserve_queue.popleft()
            ip = str(cand.get("station_ip", "") or "").strip()
            host = str(cand.get("proxy_hostname", "") or "").strip().lower()
            if not ip or not host or ip == exclude_ip or host == exclude_host:
                continue
            if ip in active or host in active_h:
                continue
            if ip in self._recently_used_set or host in self._recently_used_hosts:
                continue
            return cand
        return None

    def _rotate_slot_locked(self, slot: Dict[str, Any]) -> bool:
        old_ip = str(slot.get("station_ip", "") or "").strip()
        old_host = str(slot.get("proxy_hostname", "") or "").strip().lower()
        if old_ip or old_host:
            self._record_used_ip(old_ip, old_host)

        # Xoa ngay IP cu tren slot de tuyet doi khong bao gio dung lap lai IP cu
        slot["proxy_hostname"] = ""
        slot["station_ip"] = ""
        slot["leased_by"] = ""
        slot["leased_at"] = 0.0
        slot["status"] = "rotating"

        node = self._pop_fresh_node_locked(exclude_ip=old_ip, exclude_host=old_host)
        if node is None:
            self._lock.release()
            try:
                self._fill_reserve_and_slots()
            finally:
                self._lock.acquire()
            node = self._pop_fresh_node_locked(exclude_ip=old_ip, exclude_host=old_host)

        if node is not None and self._assign_node(slot, node):
            self.total_rotations += 1
            self._replenish_event.set()
            return True

        # Neu tam thoi chua co IP moi khong trung -> de trang thai empty cho vong nap ke tiep
        slot["status"] = "empty"
        return False

    def _reclaim_expired_locked(self) -> int:
        now = time.time()
        reclaimed = 0
        for slot in self.slots:
            if slot["status"] == "leased" and slot["leased_at"] > 0 and (now - slot["leased_at"]) > self.lease_ttl:
                self._rotate_slot_locked(slot)
                reclaimed += 1
        return reclaimed

    def lease_proxies(self, count: int = 3, worker_id: str = "") -> List[Dict[str, Any]]:
        """Cap lan luot `count` proxy chua dung theo thu tu vong tron 0..99."""
        need = max(1, min(int(count or 1), self.slot_count))
        with self._lock:
            if all(s["status"] == "empty" for s in self.slots):
                self._lock.release()
                try:
                    self._fill_reserve_and_slots()
                finally:
                    self._lock.acquire()

            self._reclaim_expired_locked()
            leased: List[Dict[str, Any]] = []
            now = time.time()
            n = len(self.slots)
            checked = 0
            idx = self._lease_cursor

            while len(leased) < need and checked < n:
                slot = self.slots[idx]
                checked += 1
                idx = (idx + 1) % n
                if slot["status"] == "ready" and slot.get("proxy_hostname"):
                    slot["status"] = "leased"
                    slot["leased_by"] = str(worker_id or "")
                    slot["leased_at"] = now
                    slot["use_count"] += 1
                    self._lease_cursor = idx
                    self.total_leases += 1
                    leased.append({
                        "slot_id": slot["slot_id"],
                        "local_port": slot["local_port"],
                        "proxy_hostname": slot["proxy_hostname"],
                        "proxy_port": slot["proxy_port"],
                        "station_ip": slot["station_ip"],
                        "country": slot["country"],
                        "city": slot["city"],
                    })

            self._replenish_event.set()
            return leased

    def release_proxies(self, slot_ids: List[int], rotate: bool = True) -> Dict[str, Any]:
        """Danh dau slot da dung va doi sang IP NordVPN moi de khong lap lai IP cu."""
        rotated_slots: List[Dict[str, Any]] = []
        with self._lock:
            for raw_id in slot_ids:
                try:
                    sid = int(raw_id)
                except Exception:
                    continue
                if sid < 0 or sid >= len(self.slots):
                    continue
                slot = self.slots[sid]
                if rotate:
                    self._rotate_slot_locked(slot)
                else:
                    slot["status"] = "ready" if slot.get("proxy_hostname") else "empty"
                    slot["leased_by"] = ""
                    slot["leased_at"] = 0.0
                rotated_slots.append({
                    "slot_id": sid,
                    "station_ip": slot.get("station_ip", ""),
                    "proxy_hostname": slot.get("proxy_hostname", ""),
                    "status": slot["status"],
                })
        return {"rotated": len(rotated_slots), "slots": rotated_slots}

    def get_status(self) -> Dict[str, Any]:
        with self._lock:
            ready = sum(1 for s in self.slots if s["status"] == "ready")
            leased = sum(1 for s in self.slots if s["status"] == "leased")
            rotating = sum(1 for s in self.slots if s["status"] == "rotating")
            u, p = self.get_credentials()
            active_ips_list = [s["station_ip"] for s in self.slots if s.get("station_ip")]
            return {
                "status": "online",
                "state": "ready" if ready > 0 or leased > 0 else "initializing",
                "total_slots": self.slot_count,
                "ready_slots": ready,
                "leased_slots": leased,
                "rotating_slots": rotating,
                "unique_active_ips": len(set(active_ips_list)),
                "duplicate_active_ips": len(active_ips_list) - len(set(active_ips_list)),
                "reserve_count": len(self._reserve_queue),
                "used_history_count": len(self._recently_used_set),
                "total_leases": self.total_leases,
                "total_rotations": self.total_rotations,
                "lease_cursor": self._lease_cursor,
                "port_range": f"{self.base_port}-{self.base_port + self.slot_count - 1}",
                "has_credentials": bool(u and p),
                "last_error": self.last_error,
            }

    def get_all_slots(self) -> List[Dict[str, Any]]:
        with self._lock:
            return [dict(s) for s in self.slots]

    def _replenisher_loop(self) -> None:
        # Khoi tao ngay 100 slot proxy khi container vua bat dau chay
        try:
            self._fill_reserve_and_slots()
        except Exception:
            pass
        while not self._stop_event.is_set():
            self._replenish_event.wait(timeout=15.0)
            self._replenish_event.clear()
            if self._stop_event.is_set():
                break
            try:
                with self._lock:
                    self._reclaim_expired_locked()
                self._fill_reserve_and_slots()
            except Exception as exc:
                logger.debug("Loi nap them pool proxy: %s", exc)

    def stop(self) -> None:
        self._stop_event.set()
        self._replenish_event.set()
