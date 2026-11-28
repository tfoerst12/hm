"""
Quan ly proxy do nguoi dung tu nhap ben ngoai vao docker_proxy:
- Ho tro 2 loai:
  1. Tinh (static): moi worker duoc chia deu diem bat dau va chay lan luot theo vong tron qua tat ca proxy tinh.
  2. Xoay (rotating): chia deu cac proxy xoay cho cac worker (vi du 10 worker / 2 proxy -> 5 worker / proxy) de dung luon.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from typing import Any, Dict, List

logger = logging.getLogger("ManualProxyPool")


def normalize_manual_proxy(raw: str) -> str:
    text = str(raw or "").strip()
    if not text:
        return ""
    if "://" in text:
        scheme, rest = text.split("://", 1)
        scheme = scheme.strip().lower() or "http"
        body = rest.strip()
    else:
        scheme = "http"
        body = text

    if "@" not in body:
        parts = [p.strip() for p in body.split(":") if p.strip()]
        if len(parts) == 4:
            body = f"{parts[2]}:{parts[3]}@{parts[0]}:{parts[1]}"
        elif len(parts) == 2:
            body = f"{parts[0]}:{parts[1]}"
    return f"{scheme}://{body}"


class ManualProxyPool:
    """Quan ly danh sach proxy nhap tay voi 2 che do static (vong) va rotating (dung luon)."""

    def __init__(self, data_dir: str, proxy_type: str = "static", proxies: List[str] | None = None) -> None:
        self.data_dir = data_dir
        os.makedirs(self.data_dir, exist_ok=True)
        self.config_file = os.path.join(self.data_dir, "manual_proxy_config.json")
        self._lock = threading.RLock()

        self.mode = "vpn"
        self.proxy_type = "rotating" if str(proxy_type or "").lower() == "rotating" else "static"
        self.proxies: List[str] = []
        self._worker_base_idx: Dict[str, int] = {}
        self._worker_next_cursor: Dict[str, int] = {}
        self._next_worker_ordinal = 0
        self.total_leases = 0
        self.total_rotations = 0
        self._load_persisted()
        if proxies:
            self.set_proxies(self.proxy_type, proxies, mode=self.mode, persist=False)

    def _load_persisted(self) -> None:
        if not os.path.exists(self.config_file):
            return
        try:
            with open(self.config_file, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                self.mode = "manual" if str(data.get("mode", "vpn")).lower() == "manual" else "vpn"
                self.proxy_type = "rotating" if str(data.get("proxy_type", "static")).lower() == "rotating" else "static"
                raw_list = data.get("manual_proxies", [])
                if isinstance(raw_list, list):
                    self._apply_unique_list(raw_list)
        except Exception as exc:
            logger.warning("Loi doc %s: %s", self.config_file, exc)

    def _save_persisted(self) -> None:
        try:
            with open(self.config_file, "w", encoding="utf-8") as f:
                json.dump(
                    {
                        "mode": self.mode,
                        "proxy_type": self.proxy_type,
                        "manual_proxies": list(self.proxies),
                    },
                    f,
                    indent=2,
                    ensure_ascii=False,
                )
        except Exception as exc:
            logger.warning("Loi luu %s: %s", self.config_file, exc)

    def _apply_unique_list(self, raw_list: List[str]) -> None:
        seen = set()
        clean: List[str] = []
        for item in raw_list:
            norm = normalize_manual_proxy(item)
            if norm and norm not in seen:
                seen.add(norm)
                clean.append(norm)
        self.proxies = clean
        self._worker_base_idx.clear()
        self._worker_next_cursor.clear()
        self._next_worker_ordinal = 0

    def set_config(
        self,
        *,
        mode: str,
        proxy_type: str = "static",
        manual_proxies: List[str] | None = None,
    ) -> None:
        with self._lock:
            self.mode = "manual" if str(mode or "vpn").lower() == "manual" else "vpn"
            self.proxy_type = "rotating" if str(proxy_type or "static").lower() == "rotating" else "static"
            if manual_proxies is not None:
                self._apply_unique_list(manual_proxies)
            self._save_persisted()

    def set_proxies(self, proxy_type: str, proxies: List[str], mode: str = "manual", persist: bool = True) -> None:
        with self._lock:
            self.mode = "manual" if str(mode or "manual").lower() == "manual" else "vpn"
            self.proxy_type = "rotating" if str(proxy_type or "static").lower() == "rotating" else "static"
            self._apply_unique_list(proxies)
            if persist:
                self._save_persisted()

    def _ensure_worker_ordinal(self, worker_id: str) -> int:
        wid = str(worker_id or "").strip() or f"anon-{self._next_worker_ordinal}"
        if wid not in self._worker_base_idx:
            self._worker_base_idx[wid] = self._next_worker_ordinal
            self._next_worker_ordinal += 1
        return self._worker_base_idx[wid]

    def lease_proxies(self, count: int = 1, worker_id: str = "") -> List[Dict[str, Any]]:
        """
        Cap proxy chia deu theo tung worker:
        - Tinh (static): moi worker xuat phat tai (ordinal % len) roi xoay vong lan luot tung buoc.
        - Xoay (rotating): moi worker nhan co dinh proxy tai (ordinal % len) va dung truc tiep luon.
        """
        need = max(1, int(count or 1))
        with self._lock:
            n = len(self.proxies)
            if n == 0:
                return []

            ordinal = self._ensure_worker_ordinal(worker_id)
            wid = str(worker_id or "").strip() or f"anon-{ordinal}"
            base_idx = ordinal % n

            out: List[Dict[str, Any]] = []
            if self.proxy_type == "rotating":
                for i in range(need):
                    idx = (base_idx + i) % n
                    purl = self.proxies[idx]
                    self.total_leases += 1
                    out.append({
                        "slot_id": idx,
                        "proxy_url": purl,
                        "station_ip": purl,
                        "proxy_type": "rotating",
                    })
                return out

            # Proxy tinh: chay lan luot theo vong qua danh sach
            cur = self._worker_next_cursor.get(wid, base_idx)
            for _ in range(need):
                idx = cur % n
                purl = self.proxies[idx]
                cur = (idx + 1) % n
                self.total_leases += 1
                out.append({
                    "slot_id": idx,
                    "proxy_url": purl,
                    "station_ip": purl,
                    "proxy_type": "static",
                })
            self._worker_next_cursor[wid] = cur
            return out

    def release_proxies(self, slot_ids: List[int], rotate: bool = True) -> Dict[str, Any]:
        with self._lock:
            if rotate and self.proxy_type == "static":
                self.total_rotations += len(slot_ids or [])
            return {"rotated": len(slot_ids or []) if self.proxy_type == "static" else 0, "slots": []}

    def get_status(self) -> Dict[str, Any]:
        with self._lock:
            n = len(self.proxies)
            return {
                "status": "online",
                "state": "ready" if n > 0 else "empty",
                "mode": "manual",
                "manual_proxy_type": self.proxy_type,
                "total_slots": n,
                "ready_slots": n,
                "leased_slots": len(self._worker_base_idx),
                "rotating_slots": 0,
                "unique_active_ips": n,
                "duplicate_active_ips": 0,
                "total_leases": self.total_leases,
                "total_rotations": self.total_rotations,
                "has_credentials": n > 0,
                "last_error": "" if n > 0 else "Chua nhap proxy ngoai",
            }
