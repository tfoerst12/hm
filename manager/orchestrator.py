"""
Client sieu nhe tren Windows:
- Chi giao tiep voi Docker Manager (danh thuc, gui data, nhan ket qua ve, nhan status).
- Giu outbox cuc bo de khong mat du lieu khi may tinh mat mang hoac Docker Manager dang ngu.
- Luu ket qua da phan loai xuong o dia Windows roi moi gui ACK de Docker Manager xoa.
"""

from __future__ import annotations
import json
import logging
import os
import threading
import time
from typing import Any, Callable, Dict, List, Optional

import requests

from config import load_docker_managers
from job_ledger import JobLedger, extract_account_key

logger = logging.getLogger("WindowsBridge")


class ManagerOrchestrator:
    """Cau noi nhe tu Windows App toi Docker Manager."""

    def __init__(
        self,
        worker_urls: List[str],
        service_urls: List[str],
        output_dir: str,
        data_dir: str,
        proxies: Optional[List[str]] = None,
        batch_size: int = 500,
        thread_count: int = 10,
        timeout_seconds: int = 15,
        use_proxy: bool = True,
        docker_manager_urls: Optional[List[str]] = None,
        nord_username: str = "",
        nord_password: str = "",
    ):
        self.ledger = JobLedger(data_dir=data_dir, output_dir=output_dir)
        self.data_dir = data_dir
        self.outbox_file = os.path.join(self.data_dir, "pending_submit_outbox.txt")
        self.proxies = proxies or []
        self.batch_size = max(1, int(batch_size))
        self.thread_count = max(1, int(thread_count))
        self.timeout_seconds = max(5, int(timeout_seconds))
        self.use_proxy = bool(use_proxy)
        self.nord_username = str(nord_username or "").strip()
        self.nord_password = str(nord_password or "").strip()

        self._lock = threading.RLock()
        self.docker_manager_urls: List[str] = []
        self.set_docker_managers(docker_manager_urls or load_docker_managers())
        self.worker_urls = list(worker_urls)
        self.service_urls = list(service_urls)

        self.on_all_done_callback: Optional[Callable[[Dict[str, int]], None]] = None
        self._was_working = False
        self._last_summary: Dict[str, Any] = {
            "status": "offline",
            "stats": {"total": 0, "pending": 0, "dispatched": 0, "done": 0},
            "has_active_work": False,
            "total_workers": 0,
            "online_workers": 0,
            "total_services": 0,
            "online_services": 0,
            "workers": [],
            "services": [],
        }

    @staticmethod
    def _norm(u: str) -> str:
        s = str(u or "").strip().rstrip("/")
        if not s:
            return ""
        if not s.startswith("http://") and not s.startswith("https://"):
            s = "https://" + s
        return s

    def set_docker_managers(self, urls: List[str]) -> None:
        with self._lock:
            self.docker_manager_urls = [self._norm(u) for u in urls if self._norm(u)]

    def set_workers(self, urls: List[str]) -> None:
        with self._lock:
            self.worker_urls = [self._norm(u) for u in urls if self._norm(u)]

    def set_service_urls(self, urls: List[str]) -> None:
        with self._lock:
            self.service_urls = [self._norm(u) for u in urls if self._norm(u)]

    def sync_nord_to_docker_manager(self) -> bool:
        with self._lock:
            urls = list(self.docker_manager_urls)
            payload = {"nord_username": self.nord_username, "nord_password": self.nord_password}
        for url in urls:
            try:
                resp = requests.post(f"{url}/config/nord", json=payload, timeout=15.0)
                if resp.status_code == 200:
                    return True
            except Exception as exc:
                logger.warning("Loi dong bo NordVPN len Docker Manager %s: %s", url, exc)
        return False

    def sync_urls_to_docker_manager(
        self,
        w_urls: List[str],
        s_urls: List[str],
        p_items: Optional[List[Any]] = None,
    ) -> bool:
        self.set_workers(w_urls)
        self.set_service_urls(s_urls)
        payload: Dict[str, Any] = {"workers": w_urls, "worker_services": s_urls}
        if p_items is not None:
            p_urls = [
                (it.get("url", "").strip() if isinstance(it, dict) else str(it).strip())
                for it in p_items
            ]
            payload["proxy_servers"] = [u for u in p_urls if u]
            payload["proxy_server_configs"] = [
                it if isinstance(it, dict) else {
                    "url": str(it).strip(),
                    "mode": "vpn",
                    "proxy_type": "static",
                    "manual_proxies": [],
                    "nord_username": "",
                    "nord_password": "",
                }
                for it in p_items
                if (it.get("url", "").strip() if isinstance(it, dict) else str(it).strip())
            ]
        for url in self.docker_manager_urls:
            try:
                resp = requests.post(
                    f"{url}/config/urls",
                    json=payload,
                    timeout=15.0,
                )
                if resp.status_code == 200:
                    return True
            except Exception as exc:
                logger.warning("Loi dong bo URL len Docker Manager %s: %s", url, exc)
        return False

    def set_output_dir(self, new_dir: str) -> None:
        self.ledger.set_output_dir(new_dir)

    def _load_outbox(self) -> List[str]:
        if not os.path.exists(self.outbox_file):
            return []
        try:
            with open(self.outbox_file, "r", encoding="utf-8", errors="replace") as f:
                return [ln.strip() for ln in f if ln.strip()]
        except Exception:
            return []

    def _save_outbox(self, lines: List[str]) -> None:
        os.makedirs(self.data_dir, exist_ok=True)
        with open(self.outbox_file, "w", encoding="utf-8") as f:
            if lines:
                f.write("\n".join(lines) + "\n")

    def enqueue_accounts(self, accounts: List[str]) -> int:
        clean = [str(a).strip() for a in accounts if str(a).strip()]
        if not clean:
            return 0
        self.ledger.enqueue_valid_accounts(clean)
        with self._lock:
            existing = self._load_outbox()
            merged = list(dict.fromkeys(existing + clean))
            self._save_outbox(merged)
            self._was_working = True
        self.flush_outbox_to_docker_manager()
        return len(clean)

    def flush_outbox_to_docker_manager(self, *, force_requeue: bool = False) -> int:
        with self._lock:
            pending = self._load_outbox()
            urls = list(self.docker_manager_urls)
        if not pending or not urls:
            return 0

        payload = {
            "accounts": pending,
            "proxies": [],
            "use_proxy": self.use_proxy,
            "thread_count": self.thread_count,
            "batch_size": self.batch_size,
            "nord_username": self.nord_username,
            "nord_password": self.nord_password,
            "force_requeue": bool(force_requeue),
        }
        for url in urls:
            try:
                resp = requests.post(f"{url}/submit_accounts", json=payload, timeout=25.0)
                if resp.status_code == 200:
                    with self._lock:
                        self._save_outbox([])
                    logger.info("Da gui %d tai khoan len Docker Manager %s", len(pending), url)
                    return len(pending)
            except Exception as exc:
                logger.warning("Loi gui data len Docker Manager %s: %s", url, exc)
        return 0

    def resend_unreturned_accounts(self) -> int:
        """Gui lai toan bo tai khoan da gui ma chua nhan duoc ket qua ve (cuc bo + tren Docker Manager)."""
        local_pending = self._load_outbox()
        unreturned = self.ledger.get_unreturned_accounts()
        merged: List[str] = []
        seen: set[str] = set()
        for acc in local_pending + unreturned:
            clean = str(acc or "").strip()
            key = extract_account_key(clean) or clean.lower()
            if not clean or key in seen:
                continue
            seen.add(key)
            merged.append(clean)

        if merged:
            with self._lock:
                self._save_outbox(merged)
                self._was_working = True
            self.flush_outbox_to_docker_manager(force_requeue=True)

        remote_requeued = 0
        with self._lock:
            urls = list(self.docker_manager_urls)
        for url in urls:
            try:
                resp = requests.post(f"{url}/requeue_unreturned", json={}, timeout=20.0)
                if resp.status_code == 200:
                    data = resp.json()
                    remote_requeued = max(remote_requeued, int(data.get("queued", 0) or 0))
                    if remote_requeued > 0:
                        with self._lock:
                            self._was_working = True
                    break
            except Exception as exc:
                logger.warning("Loi requeue tren Docker Manager %s: %s", url, exc)

        return max(len(merged), remote_requeued)

    def has_active_work(self) -> bool:
        if self._load_outbox():
            return True
        if self.ledger.has_active_work():
            return True
        if self._last_summary.get("has_active_work"):
            return True
        st = self._last_summary.get("stats", {})
        return int(st.get("outbox_to_client", 0)) > 0

    def wake_all_workers(self, timeout: float = 20.0) -> int:
        """Chi danh thuc Docker Manager (1 request duy nhat)."""
        return 1 if self.refresh_all_statuses(timeout=timeout) else 0

    def wake_services(self, timeout: float = 15.0) -> int:
        return 1

    def dispatch_evenly(self) -> int:
        return self.flush_outbox_to_docker_manager()

    def refresh_all_statuses(self, timeout: float = 15.0) -> bool:
        with self._lock:
            urls = list(self.docker_manager_urls)
        for url in urls:
            for attempt in range(3):
                try:
                    resp = requests.get(f"{url}/status", timeout=timeout)
                    if resp.status_code == 200:
                        data = resp.json()
                        with self._lock:
                            self._last_summary = data
                        return True
                except Exception:
                    pass
                if attempt < 2:
                    time.sleep(10.0)
        with self._lock:
            self._last_summary["status"] = "offline"
        return False

    def pull_and_ack_all(self) -> int:
        total_saved = 0
        with self._lock:
            urls = list(self.docker_manager_urls)

        for url in urls:
            try:
                resp = requests.get(f"{url}/pull_results", timeout=20.0)
                if resp.status_code != 200:
                    continue
                items = resp.json().get("items", [])
                if not items:
                    continue

                non_ok_items = [x for x in items if x.get("result_type") == "non_ok"]
                cls_items = [x for x in items if x.get("result_type") != "non_ok"]

                ack_ids: List[str] = []
                if non_ok_items:
                    ack_ids.extend(self.ledger.save_non_ok_results(non_ok_items))
                if cls_items:
                    ack_ids.extend(self.ledger.save_classified_results(cls_items))

                if ack_ids:
                    requests.post(f"{url}/ack_results", json={"ids": ack_ids}, timeout=15.0)
                    total_saved += len(ack_ids)
            except Exception as exc:
                logger.debug("Loi pull_results tu Docker Manager %s: %s", url, exc)
        return total_saved

    def run_cycle(self) -> None:
        if not self.has_active_work():
            if self._was_working:
                self._was_working = False
                if self.on_all_done_callback:
                    try:
                        self.on_all_done_callback(self._last_summary.get("stats", {}))
                    except Exception:
                        pass
            return

        self._was_working = True
        self.refresh_all_statuses(timeout=15.0)
        self.flush_outbox_to_docker_manager()
        self.pull_and_ack_all()

    def get_summary(self) -> Dict[str, Any]:
        with self._lock:
            return dict(self._last_summary)
