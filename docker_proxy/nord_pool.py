"""
Quan ly kho 100 proxy NordVPN US cho moi server docker_proxy:
- Khoi tao dung 100 slot proxy (mac dinh 100 slot).
- Cap phat lan luot theo con tro xoay vong (round-robin) cho cac worker_check.
- Slot nao da su dung hoac tra lai se lap tuc duoc doi sang IP moi khac hoan toan cac IP da dung gan day.
"""

from __future__ import annotations

from collections import deque
from concurrent.futures import ThreadPoolExecutor
import json
import logging
import os
import random
import threading
import time
from typing import Any, Deque, Dict, List, Optional, Set, Tuple
import urllib.error
import urllib.request

try:
    from proxy_probe import probe_nord_proxy_node
except ImportError:
    from docker_proxy.proxy_probe import probe_nord_proxy_node

logger = logging.getLogger("DockerProxyPool")

NORD_API_BASE = "https://api.nordvpn.com/v1"
CATALOG_REFRESH_INTERVAL_SECONDS = 1800.0
BATCH_ROTATE_INTERVAL_SECONDS = 600.0
API_429_COOLDOWN_INITIAL = 120.0
API_429_COOLDOWN_MAX = 900.0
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
        "nord_proxy_count": 50,
        "batch_rotate_seconds": 600,
        "nord_default_country": "US",
        "lease_ttl_seconds": 120,
        "expose_local_ports": True,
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
    if os.environ.get("NORD_BATCH_ROTATE_SECONDS"):
        try:
            cfg["batch_rotate_seconds"] = max(10, int(os.environ["NORD_BATCH_ROTATE_SECONDS"]))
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
    """Quan ly co dinh 50 cong proxy NordVPN US; giu nguyen trong 10 phut (600s) roi moi doi sang 50 IP moi."""

    def __init__(self, config_path: str, data_dir: str) -> None:
        self.config_path = config_path
        self.data_dir = data_dir
        os.makedirs(self.data_dir, exist_ok=True)
        self.nord_file = os.path.join(self.data_dir, "nord.json")
        self.catalog_file = os.path.join(self.data_dir, "nord_catalog.json")

        self.cfg = load_proxy_config(config_path)
        self._load_persisted_nord()

        self.slot_count = max(1, int(self.cfg.get("nord_proxy_count", 50) or 50))
        self.batch_rotate_seconds = max(10.0, float(self.cfg.get("batch_rotate_seconds", BATCH_ROTATE_INTERVAL_SECONDS) or BATCH_ROTATE_INTERVAL_SECONDS))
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
                "active_leases": 0,
                "use_count": 0,
            }
            for i in range(self.slot_count)
        ]
        self._lease_cursor = 0
        self._batch_created_at = 0.0
        self._batch_filling = False
        self._catalog: List[Dict[str, Any]] = []
        self._catalog_cursor = 0
        self._catalog_fetched_at = 0.0
        self._api_cooldown_until = 0.0
        self._api_retry_delay = API_429_COOLDOWN_INITIAL
        self._recently_used_order: Deque[tuple[str, str]] = deque(maxlen=2000)
        self._recently_used_set: Set[str] = set()
        self._recently_used_hosts: Set[str] = set()

        self.total_leases = 0
        self.total_rotations = 0
        self.last_error = ""
        self._probed_with_creds = bool(self.cfg.get("nord_username") and self.cfg.get("nord_password"))
        self._on_slot_updated_cb = None

        self._load_persisted_catalog()
        with self._lock:
            self._maybe_rotate_batch_by_time_locked()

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
            old_u = str(self.cfg.get("nord_username", "") or "").strip()
            old_p = str(self.cfg.get("nord_password", "") or "").strip()
            changed = (u != old_u or p != old_p)
            need_reprobe = bool(u and p) and (changed or not self._probed_with_creds)
            self.cfg["nord_username"] = u
            self.cfg["nord_password"] = p
            self.last_error = ""
            if need_reprobe:
                for slot in self.slots:
                    slot["status"] = "empty"
                    slot["proxy_hostname"] = ""
                    slot["station_ip"] = ""
                    slot["leased_by"] = ""
                    slot["leased_at"] = 0.0
                    slot["active_leases"] = 0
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

    def _load_persisted_catalog(self) -> None:
        if not os.path.exists(self.catalog_file):
            return
        try:
            with open(self.catalog_file, "r", encoding="utf-8") as f:
                data = json.load(f)
            if not isinstance(data, dict):
                return
            if str(data.get("country", "") or "").upper() != self.country:
                return
            nodes = data.get("nodes", [])
            if isinstance(nodes, list) and nodes:
                clean = self._dedupe_catalog(nodes)
                if clean:
                    random.shuffle(clean)
                    with self._lock:
                        self._catalog = clean
                        self._catalog_fetched_at = float(data.get("fetched_at", 0.0) or 0.0)
                    logger.info("Da nap cache catalog %d proxy NordVPN tu dia.", len(clean))
        except Exception as exc:
            logger.debug("Loi doc %s: %s", self.catalog_file, exc)

    def _save_persisted_catalog(self, nodes: List[Dict[str, Any]], fetched_at: float) -> None:
        try:
            with open(self.catalog_file, "w", encoding="utf-8") as f:
                json.dump(
                    {"country": self.country, "fetched_at": fetched_at, "nodes": nodes},
                    f,
                    ensure_ascii=False,
                )
        except Exception as exc:
            logger.debug("Loi luu %s: %s", self.catalog_file, exc)

    @staticmethod
    def _dedupe_catalog(nodes: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        seen_ips: Set[str] = set()
        seen_hosts: Set[str] = set()
        out: List[Dict[str, Any]] = []
        for item in nodes:
            if not isinstance(item, dict):
                continue
            ip = str(item.get("station_ip", "") or "").strip()
            host = str(item.get("proxy_hostname", "") or "").strip()
            h_low = host.lower()
            if not ip or not h_low or ip in seen_ips or h_low in seen_hosts:
                continue
            seen_ips.add(ip)
            seen_hosts.add(h_low)
            out.append({
                "proxy_hostname": host,
                "proxy_port": int(item.get("proxy_port", 89) or 89),
                "station_ip": ip,
                "country": str(item.get("country", "") or ""),
                "city": str(item.get("city", "") or ""),
            })
        return out

    def _refresh_catalog_from_api(self, force: bool = False) -> bool:
        """Tai toan bo danh sach proxy SSL trong 1 request va cache 30 phut, co backoff khi bi 429."""
        with self._fetch_lock:
            now = time.time()
            with self._lock:
                has_catalog = bool(self._catalog)
                catalog_age = now - self._catalog_fetched_at
                cooldown_until = self._api_cooldown_until
            if not force and has_catalog and catalog_age < CATALOG_REFRESH_INTERVAL_SECONDS:
                return True
            if now < cooldown_until:
                return has_catalog

            c_id = COUNTRY_FALLBACK.get(self.country, 228)
            url = (
                f"{NORD_API_BASE}/servers?limit=5000&filters[country_id]={c_id}"
                "&filters[servers_technologies][identifier]=proxy_ssl"
            )
            try:
                req = urllib.request.Request(
                    url,
                    headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/124.0.0.0"},
                )
                with urllib.request.urlopen(req, timeout=25) as resp:
                    raw = json.loads(resp.read().decode("utf-8"))
                parsed_raw = []
                if isinstance(raw, list):
                    for item in raw:
                        rec = parse_nord_server_record(item, self.country)
                        if rec:
                            parsed_raw.append(rec)
                clean = self._dedupe_catalog(parsed_raw)
                if not clean:
                    raise RuntimeError("NordVPN API tra ve danh sach proxy rong")

                random.shuffle(clean)
                fetched_at = time.time()
                with self._lock:
                    self._catalog = clean
                    self._catalog_cursor = 0
                    self._catalog_fetched_at = fetched_at
                    self._api_cooldown_until = 0.0
                    self._api_retry_delay = API_429_COOLDOWN_INITIAL
                    self.last_error = ""
                self._save_persisted_catalog(clean, fetched_at)
                logger.info("Da tai va cache %d proxy NordVPN %s trong 1 request.", len(clean), self.country)
                return True
            except urllib.error.HTTPError as exc:
                retry_after = 0.0
                try:
                    ra_val = exc.headers.get("Retry-After") if exc.headers else None
                    if ra_val:
                        retry_after = float(ra_val)
                except Exception:
                    retry_after = 0.0
                with self._lock:
                    wait_s = max(self._api_retry_delay, retry_after) if exc.code == 429 else min(self._api_retry_delay, 180.0)
                    self._api_cooldown_until = time.time() + wait_s
                    self._api_retry_delay = min(API_429_COOLDOWN_MAX, self._api_retry_delay * 2.0)
                    if not self._catalog:
                        self.last_error = f"Loi lay NordVPN API: HTTP Error {exc.code}: {exc.reason}"
                    else:
                        self.last_error = ""
                logger.warning("NordVPN API HTTP %s -> tam hoan %.0fs (cache hien co: %d node).", exc.code, wait_s, len(self._catalog))
                return bool(self._catalog)
            except Exception as exc:
                with self._lock:
                    wait_s = min(self._api_retry_delay, 180.0)
                    self._api_cooldown_until = time.time() + wait_s
                    self._api_retry_delay = min(API_429_COOLDOWN_MAX, self._api_retry_delay * 2.0)
                    if not self._catalog:
                        self.last_error = f"Loi lay NordVPN API: {exc}"
                logger.warning("Loi goi NordVPN API: %s -> tam hoan %.0fs.", exc, wait_s)
                return bool(self._catalog)

    def _probe_node(
        self,
        host: str,
        port: int,
        username: str = "",
        password: str = "",
        timeout: float = 3.5,
    ) -> Tuple[bool, str]:
        return probe_nord_proxy_node(host, port, username=username, password=password, timeout=timeout)

    def _assign_empty_slots_locked(self) -> int:
        if self._batch_filling or not self._catalog:
            return 0
        empty_slots = [s for s in self.slots if s["status"] == "empty" or not s.get("proxy_hostname")]
        if not empty_slots:
            return 0

        self._batch_filling = True
        filled = 0
        tried_hosts: Set[str] = set()
        auth_407_count = 0
        probed_total = 0

        try:
            u, p = self.get_credentials()
            max_rounds = 2
            for round_idx in range(max_rounds):
                need_slots = [s for s in self.slots if s["status"] == "empty" or not s.get("proxy_hostname")]
                if not need_slots:
                    break
                want_count = min(len(self._catalog), max(len(need_slots) + 15, int(len(need_slots) * 1.6)))
                candidates: List[Dict[str, Any]] = []
                for _c in range(want_count):
                    node = self._pop_fresh_node_locked()
                    if node is None:
                        break
                    h = str(node.get("proxy_hostname", "")).strip().lower()
                    if not h or h in tried_hosts:
                        continue
                    tried_hosts.add(h)
                    candidates.append(node)
                if not candidates:
                    break

                probe_timeout = 2.0 if round_idx == 0 else 2.3
                # Nha lock trong luc probe mang song song de khong chan /status hoac /lease_proxies
                self._lock.release()
                try:
                    def _check_one(cand: Dict[str, Any]) -> Tuple[Dict[str, Any], bool, str, float]:
                        t0 = time.monotonic()
                        ok, reason = self._probe_node(
                            str(cand.get("proxy_hostname", "")),
                            int(cand.get("proxy_port", 89) or 89),
                            username=u,
                            password=p,
                            timeout=probe_timeout,
                        )
                        return cand, ok, reason, time.monotonic() - t0

                    workers = max(1, min(20, len(candidates)))
                    with ThreadPoolExecutor(max_workers=workers) as ex:
                        results = list(ex.map(_check_one, candidates))
                finally:
                    self._lock.acquire()

                verified_pairs: List[Tuple[float, Dict[str, Any]]] = []
                for cand, ok, reason, elapsed in results:
                    probed_total += 1
                    if ok:
                        verified_pairs.append((elapsed, cand))
                    else:
                        if reason == "auth_407":
                            auth_407_count += 1
                        self._record_used_ip(cand.get("station_ip", ""), cand.get("proxy_hostname", ""))

                verified_pairs.sort(key=lambda x: x[0])
                verified: List[Dict[str, Any]] = [c for _lat, c in verified_pairs]
                if filled == 0 and verified:
                    self._probed_with_creds = bool(u and p)

                for slot in self.slots:
                    if not verified:
                        break
                    if slot["status"] == "empty" or not slot.get("proxy_hostname"):
                        node = verified.pop(0)
                        if self._assign_node(slot, node):
                            filled += 1

                if auth_407_count > 0 and auth_407_count >= max(1, probed_total // 2):
                    break

            if u and p and probed_total > 0 and auth_407_count == probed_total:
                self.last_error = "NordVPN tra ve HTTP 407 (sai hoac het han credentials)"
                logger.warning("Tat ca %d node NordVPN tra ve 407 Proxy Auth Failed!", probed_total)
            elif filled > 0:
                self._probed_with_creds = bool(u and p)
                self.last_error = ""
            return filled
        finally:
            self._batch_filling = False

    def _fill_reserve_and_slots(self) -> None:
        self._refresh_catalog_from_api(force=False)
        with self._lock:
            self._maybe_rotate_batch_by_time_locked()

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
        slot["active_leases"] = 0
        if self._on_slot_updated_cb:
            try:
                self._on_slot_updated_cb(sid, slot)
            except Exception:
                pass
        return True

    def _pop_fresh_node_locked(self, exclude_ip: str = "", exclude_host: str = "") -> Optional[Dict[str, Any]]:
        total = len(self._catalog)
        if total == 0:
            return None
        active = self._active_ips()
        active_h = self._active_hosts()

        for skip_recent in (True, False):
            for _ in range(total):
                idx = self._catalog_cursor % total
                self._catalog_cursor = (idx + 1) % total
                cand = self._catalog[idx]
                ip = cand["station_ip"]
                host = cand["proxy_hostname"].strip().lower()
                if ip == exclude_ip or host == exclude_host:
                    continue
                if ip in active or host in active_h:
                    continue
                if skip_recent and (ip in self._recently_used_set or host in self._recently_used_hosts):
                    continue
                return cand
            # Chi xoa lich su khi da di qua tron kho catalog trong RAM, tuyet doi khong xoa khi loi API
            if skip_recent and self._recently_used_set and total > (len(active) + 10):
                self._recently_used_order.clear()
                self._recently_used_set.clear()
                self._recently_used_hosts.clear()
            else:
                break
        return None

    def _rotate_full_batch_locked(self, count_rotation: bool = True) -> int:
        """Doi toan bo 300 slot sang 300 IP moi hoan toan tu catalog cache sau moi chu ky 3 phut."""
        if not self._catalog:
            self._lock.release()
            try:
                self._refresh_catalog_from_api(force=False)
            finally:
                self._lock.acquire()
        if not self._catalog:
            return 0

        for slot in self.slots:
            old_ip = str(slot.get("station_ip", "") or "").strip()
            old_host = str(slot.get("proxy_hostname", "") or "").strip().lower()
            if old_ip or old_host:
                self._record_used_ip(old_ip, old_host)
            slot["proxy_hostname"] = ""
            slot["station_ip"] = ""
            slot["leased_by"] = ""
            slot["leased_at"] = 0.0
            slot["active_leases"] = 0
            slot["status"] = "empty"

        filled = self._assign_empty_slots_locked()
        if filled > 0:
            self._batch_created_at = time.time()
            self._lease_cursor = 0
            if count_rotation:
                self.total_rotations += filled
            self._replenish_event.set()
            logger.info("Da doi lo moi %d/%d IP NordVPN (chu ky %.0fs).", filled, self.slot_count, self.batch_rotate_seconds)
        return filled

    def _maybe_rotate_batch_by_time_locked(self) -> int:
        """Khoi tao 300 slot luc ban dau va chi doi sang 300 IP moi khi da du 3 phut (180s)."""
        now = time.time()
        empty_count = sum(1 for s in self.slots if s["status"] == "empty" or not s.get("proxy_hostname"))
        if empty_count == self.slot_count:
            if not self._catalog:
                return 0
            filled = self._assign_empty_slots_locked()
            if filled > 0:
                self._batch_created_at = now
                self._lease_cursor = 0
                logger.info("Da khoi tao co dinh %d/%d proxy NordVPN (doi moi sau %.0fs).", filled, self.slot_count, self.batch_rotate_seconds)
            return filled

        if self._batch_created_at <= 0.0:
            self._batch_created_at = now
        if (now - self._batch_created_at) >= self.batch_rotate_seconds:
            return self._rotate_full_batch_locked(count_rotation=True)

        if empty_count > 0:
            return self._assign_empty_slots_locked()
        return 0

    def _reclaim_expired_locked(self) -> int:
        now = time.time()
        reclaimed = 0
        for slot in self.slots:
            if slot["status"] == "leased" and slot["leased_at"] > 0 and (now - slot["leased_at"]) > self.lease_ttl:
                slot["status"] = "ready" if slot.get("proxy_hostname") else "empty"
                slot["leased_by"] = ""
                slot["leased_at"] = 0.0
                slot["active_leases"] = 0
                reclaimed += 1
        return reclaimed

    @staticmethod
    def _build_lease_payload(slot: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "slot_id": slot["slot_id"],
            "local_port": slot["local_port"],
            "proxy_hostname": slot["proxy_hostname"],
            "proxy_port": slot["proxy_port"],
            "station_ip": slot["station_ip"],
            "country": slot["country"],
            "city": slot["city"],
        }

    def lease_proxies(self, count: int = 3, worker_id: str = "") -> List[Dict[str, Any]]:
        """Cap lan luot `count` proxy trong lo 50 IP; uu tien slot ranh va it tai nhat."""
        need = max(1, min(int(count or 1), self.slot_count))
        for _wait in range(3):
            with self._lock:
                self._reclaim_expired_locked()
                self._maybe_rotate_batch_by_time_locked()
                has_any = any(s.get("proxy_hostname") for s in self.slots)
                if has_any or not self._batch_filling:
                    break
            time.sleep(0.5)

        with self._lock:
            leased: List[Dict[str, Any]] = []
            picked_ids: Set[int] = set()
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
                    slot["active_leases"] = int(slot.get("active_leases", 0) or 0) + 1
                    slot["use_count"] += 1
                    self._lease_cursor = idx
                    self.total_leases += 1
                    picked_ids.add(slot["slot_id"])
                    leased.append(self._build_lease_payload(slot))

            if len(leased) < need:
                shared_candidates = [
                    s for s in self.slots
                    if s.get("proxy_hostname") and s["slot_id"] not in picked_ids
                ]
                shared_candidates.sort(
                    key=lambda s: (
                        int(s.get("active_leases", 0) or 0),
                        int(s.get("use_count", 0) or 0),
                        float(s.get("leased_at", 0.0) or 0.0),
                        int(s["slot_id"]),
                    )
                )
                for slot in shared_candidates:
                    if len(leased) >= need:
                        break
                    slot["status"] = "leased"
                    slot["leased_by"] = str(worker_id or "")
                    slot["leased_at"] = now
                    slot["active_leases"] = int(slot.get("active_leases", 0) or 0) + 1
                    slot["use_count"] += 1
                    self.total_leases += 1
                    picked_ids.add(slot["slot_id"])
                    leased.append(self._build_lease_payload(slot))

            return leased

    def release_proxies(self, slot_ids: List[int], rotate: bool = True, bad: bool = False) -> Dict[str, Any]:
        """Tra slot ve ready; neu bad=True thi loai bo ngay node loi khoi slot va thay node song khac."""
        replaced = 0
        released_slots: List[Dict[str, Any]] = []
        with self._lock:
            for raw_id in slot_ids:
                try:
                    sid = int(raw_id)
                except Exception:
                    continue
                if sid < 0 or sid >= len(self.slots):
                    continue
                slot = self.slots[sid]
                if bad:
                    old_ip = str(slot.get("station_ip", "") or "").strip()
                    old_host = str(slot.get("proxy_hostname", "") or "").strip().lower()
                    if old_ip or old_host:
                        self._record_used_ip(old_ip, old_host)
                    slot["proxy_hostname"] = ""
                    slot["station_ip"] = ""
                    slot["status"] = "empty"
                    slot["leased_by"] = ""
                    slot["leased_at"] = 0.0
                    slot["active_leases"] = 0
                    replaced += 1
                    self.total_rotations += 1
                else:
                    remaining = max(0, int(slot.get("active_leases", 0) or 0) - 1)
                    slot["active_leases"] = remaining
                    if remaining == 0:
                        slot["status"] = "ready" if slot.get("proxy_hostname") else "empty"
                        slot["leased_by"] = ""
                        slot["leased_at"] = 0.0
                released_slots.append({
                    "slot_id": sid,
                    "station_ip": slot.get("station_ip", ""),
                    "proxy_hostname": slot.get("proxy_hostname", ""),
                    "status": slot["status"],
                })
            batch_rotated = self._maybe_rotate_batch_by_time_locked()
        if replaced > 0:
            self._replenish_event.set()
        return {"rotated": replaced or batch_rotated, "retired": len(released_slots), "slots": released_slots}

    def get_status(self) -> Dict[str, Any]:
        with self._lock:
            ready = sum(1 for s in self.slots if s["status"] == "ready")
            leased = sum(1 for s in self.slots if s["status"] == "leased")
            rotating = sum(1 for s in self.slots if s["status"] == "rotating")
            u, p = self.get_credentials()
            active_ips_list = [s["station_ip"] for s in self.slots if s.get("station_ip")]
            batch_age = round(max(0.0, time.time() - self._batch_created_at), 1) if self._batch_created_at > 0 else 0.0
            return {
                "status": "online",
                "state": "ready" if ready > 0 or leased > 0 else "initializing",
                "total_slots": self.slot_count,
                "ready_slots": ready,
                "leased_slots": leased,
                "rotating_slots": rotating,
                "batch_rotate_seconds": int(self.batch_rotate_seconds),
                "batch_age_seconds": batch_age,
                "unique_active_ips": len(set(active_ips_list)),
                "duplicate_active_ips": len(active_ips_list) - len(set(active_ips_list)),
                "reserve_count": max(0, len(self._catalog) - len(active_ips_list)),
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
        # Khoi tao ngay 50 port khi container bat dau chay, giu nguyen va chi doi sau moi 10 phut
        try:
            self._fill_reserve_and_slots()
        except Exception:
            pass
        while not self._stop_event.is_set():
            self._replenish_event.wait(timeout=10.0)
            self._replenish_event.clear()
            if self._stop_event.is_set():
                break
            try:
                with self._lock:
                    self._reclaim_expired_locked()
                self._fill_reserve_and_slots()
            except Exception as exc:
                logger.debug("Loi cap nhat pool proxy: %s", exc)

    def stop(self) -> None:
        self._stop_event.set()
        self._replenish_event.set()
