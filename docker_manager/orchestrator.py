"""
Bo dieu phoi chay tren Docker Manager:
- Chia deu du lieu cho tat ca worker_check dang ranh.
- Danh thuc worker_check va worker_service khi dang co viec; het viec thi nghi.
- Neu worker khong danh thuc duoc (het luu luong Render), lap tuc chuyen viec sang con khac.
- Keo ket qua non-OK tu worker_check va OK da phan loai tu worker_service -> luu vao outbox_to_client.
"""

from __future__ import annotations
from concurrent.futures import ThreadPoolExecutor
import logging
import os
import threading
import time
from typing import Any, Dict, List, Optional

import requests

from ledger import DockerManagerLedger

logger = logging.getLogger("DockerManagerOrchestrator")

# Thoi gian danh thuc toi thieu truoc khi xac nhan node het luu luong (khong phan hoi)
WAKE_QUOTA_TIMEOUT_SECONDS = 30.0


def _is_render_quota_exhausted(resp: Optional[requests.Response]) -> bool:
    if resp is None:
        return False
    if resp.status_code in (402, 502, 503, 504):
        return True
    if resp.headers.get("x-render-routing", "").lower() == "no-server":
        return True
    return False


class WorkerNodeState:
    def __init__(self, url: str):
        self.url = url.rstrip("/")
        self.is_online = False
        self.state = "idle"
        self.active_threads = 0
        self.total_accounts = 0
        self.uptime_seconds = 0.0
        self.outbox_counts: Dict[str, int] = {}
        self.dispatched_at = 0.0
        self.last_progress_at = 0.0
        self.last_progress_sig: Any = None
        self.consecutive_failures = 0
        self.quota_exhausted = False
        self.cooldown_until = 0.0
        self.last_seen = 0.0
        self.proxy_mode = "vpn"
        self.proxy_type = "static"
        self.manual_proxies: List[str] = []
        self.nord_username = ""
        self.nord_password = ""


class DockerManagerOrchestrator:
    def __init__(
        self,
        worker_urls: List[str],
        service_urls: List[str],
        data_dir: str,
        proxy_urls: Optional[List[str]] = None,
    ):
        self.ledger = DockerManagerLedger(data_dir=data_dir)
        self.proxies: List[str] = []
        self.batch_size = 500
        self.thread_count = 10
        self.timeout_seconds = 15
        self.use_proxy = True
        self.nord_username: str = os.environ.get("NORD_USERNAME", "").strip()
        self.nord_password: str = os.environ.get("NORD_PASSWORD", "").strip()

        self._lock = threading.RLock()
        self._local = threading.local()
        self.workers: Dict[str, WorkerNodeState] = {}
        self.service_nodes: Dict[str, WorkerNodeState] = {}
        self.service_urls: List[str] = []
        self.proxy_nodes: Dict[str, WorkerNodeState] = {}
        self.proxy_urls: List[str] = []
        self.public_url: str = (
            os.environ.get("RENDER_EXTERNAL_URL", "").strip().rstrip("/")
            or os.environ.get("DOCKER_MANAGER_URL", "").strip().rstrip("/")
        )

        self.set_workers(worker_urls)
        self.set_service_urls(service_urls)
        self.set_proxy_urls(proxy_urls or [])

    def set_public_url(self, url: str) -> None:
        clean = self._norm(url)
        if clean and not self.public_url:
            self.public_url = clean

    def _get_session(self) -> requests.Session:
        sess = getattr(self._local, "session", None)
        if sess is None:
            sess = requests.Session()
            self._local.session = sess
        return sess

    @staticmethod
    def _norm(u: str) -> str:
        s = str(u or "").strip().rstrip("/")
        if not s:
            return ""
        if not s.startswith("http://") and not s.startswith("https://"):
            s = "https://" + s
        return s

    def set_workers(self, urls: List[str]) -> None:
        clean = [self._norm(u) for u in urls if self._norm(u)]
        with self._lock:
            for u in clean:
                if u not in self.workers:
                    self.workers[u] = WorkerNodeState(u)
            for u in list(self.workers.keys()):
                if u not in clean:
                    self.ledger.reclaim_from_worker(u)
                    del self.workers[u]

    def set_service_urls(self, urls: List[str]) -> None:
        clean = [self._norm(u) for u in urls if self._norm(u)]
        with self._lock:
            self.service_urls = clean
            for u in clean:
                if u not in self.service_nodes:
                    self.service_nodes[u] = WorkerNodeState(u)
            for u in list(self.service_nodes.keys()):
                if u not in clean:
                    del self.service_nodes[u]

    def set_proxy_urls(self, items: List[Any]) -> None:
        configs: List[Dict[str, Any]] = []
        seen = set()
        for item in items or []:
            if isinstance(item, dict):
                u = self._norm(item.get("url", ""))
                mode = str(item.get("mode", "vpn") or "vpn").strip().lower()
                p_type = str(item.get("proxy_type", "static") or "static").strip().lower()
                m_proxies = [str(x).strip() for x in (item.get("manual_proxies") or []) if str(x).strip()]
                nu = str(item.get("nord_username", "") or "").strip()
                np = str(item.get("nord_password", "") or "").strip()
            else:
                u = self._norm(str(item))
                mode = "vpn"
                p_type = "static"
                m_proxies = []
                nu = ""
                np = ""
            if u and u not in seen:
                seen.add(u)
                configs.append({
                    "url": u,
                    "mode": "manual" if mode == "manual" else "vpn",
                    "proxy_type": "rotating" if p_type == "rotating" else "static",
                    "manual_proxies": m_proxies,
                    "nord_username": nu,
                    "nord_password": np,
                })

        with self._lock:
            self.proxy_urls = [c["url"] for c in configs]
            for c in configs:
                u = c["url"]
                if u not in self.proxy_nodes:
                    self.proxy_nodes[u] = WorkerNodeState(u)
                pn = self.proxy_nodes[u]
                pn.proxy_mode = c["mode"]
                pn.proxy_type = c["proxy_type"]
                pn.manual_proxies = c["manual_proxies"]
                if c["nord_username"] or c["nord_password"]:
                    pn.nord_username = c["nord_username"]
                    pn.nord_password = c["nord_password"]
            for u in list(self.proxy_nodes.keys()):
                if u not in seen:
                    del self.proxy_nodes[u]

    def sync_nord_to_proxy_servers(self) -> None:
        with self._lock:
            default_u = self.nord_username
            default_p = self.nord_password
            nodes = list(self.proxy_nodes.values())
        for node in nodes:
            u = node.nord_username or default_u
            p = node.nord_password or default_p
            if node.proxy_mode == "vpn" and not (u and p):
                continue
            try:
                requests.post(
                    f"{node.url}/config/proxy",
                    json={
                        "mode": node.proxy_mode,
                        "proxy_type": node.proxy_type,
                        "manual_proxies": node.manual_proxies,
                        "nord_username": u,
                        "nord_password": p,
                    },
                    timeout=10.0,
                )
            except Exception as exc:
                logger.debug("Loi dong bo cau hinh toi proxy %s: %s", node.url, exc)

    def set_nord_credentials(self, username: str, password: str) -> None:
        with self._lock:
            self.nord_username = str(username or "").strip()
            self.nord_password = str(password or "").strip()

    def reset_error_workers(self) -> int:
        """Khoi phuc cac worker dang bi ERROR (do sai NordVPN/treo cu) va thu hoi tai khoan ket."""
        with self._lock:
            nodes = [n for n in self.workers.values() if n.state == "error"]
        recovered = 0
        for node in nodes:
            try:
                requests.post(f"{node.url}/stop", timeout=8.0)
            except Exception:
                pass
            cnt = self.ledger.reclaim_from_worker(node.url)
            node.state = "stopped"
            node.cooldown_until = 0.0
            node.dispatched_at = 0.0
            node.last_progress_at = 0.0
            node.last_progress_sig = None
            recovered += 1
            if cnt:
                logger.info("Reset ERROR worker %s va thu hoi %d tai khoan.", node.url, cnt)
        return recovered

    def submit_from_client(
        self,
        accounts: List[str],
        proxies: Optional[List[str]] = None,
        use_proxy: Optional[bool] = None,
        thread_count: Optional[int] = None,
        batch_size: Optional[int] = None,
        nord_username: Optional[str] = None,
        nord_password: Optional[str] = None,
        force_requeue: bool = False,
    ) -> int:
        if proxies is not None:
            self.proxies = [str(p).strip() for p in proxies if str(p).strip()]
        if use_proxy is not None:
            self.use_proxy = bool(use_proxy)
        if thread_count is not None:
            self.thread_count = max(1, int(thread_count))
        if batch_size is not None:
            self.batch_size = max(1, int(batch_size))
        if nord_username is not None or nord_password is not None:
            self.set_nord_credentials(
                nord_username if nord_username is not None else self.nord_username,
                nord_password if nord_password is not None else self.nord_password,
            )
        return self.ledger.enqueue_accounts(accounts, force_requeue=force_requeue)

    def requeue_unreturned(self) -> int:
        count = self.ledger.requeue_unreturned()
        if count > 0:
            self.refresh_all_statuses(timeout=12.0)
            self.dispatch_evenly()
        return count

    def _ping_node(
        self,
        node: WorkerNodeState,
        timeout: float = 15.0,
        is_service: bool = False,
        node_kind: str = "",
        wake_wait_seconds: float = WAKE_QUOTA_TIMEOUT_SECONDS,
    ) -> bool:
        if node.quota_exhausted and time.time() < node.cooldown_until:
            return False

        kind = node_kind or ("service" if is_service else "check")
        wait_window = max(0.0, float(wake_wait_seconds))
        start_ts = time.monotonic()

        # Danh thuc lien tuc du 30s; chi ket luan het luu luong khi het 30s van khong co phan hoi hop le
        while True:
            remaining = wait_window - (time.monotonic() - start_ts)
            req_timeout = min(timeout, max(5.0, remaining if remaining > 0.0 else 5.0))
            try:
                resp = self._get_session().get(f"{node.url}/status", timeout=req_timeout)
                try:
                    if resp.status_code == 200:
                        data = resp.json()
                        node.is_online = True
                        node.quota_exhausted = False
                        node.cooldown_until = 0.0
                        node.consecutive_failures = 0
                        node.state = str(data.get("state", "idle")).lower()
                        if kind == "proxy":
                            node.active_threads = int(data.get("ready_slots", 0))
                            node.total_accounts = int(data.get("total_rotations", 0))
                            node.outbox_counts = {
                                "ready_slots": int(data.get("ready_slots", 0)),
                                "leased_slots": int(data.get("leased_slots", 0)),
                                "total_slots": int(data.get("total_slots", 100)),
                            }
                            nu = node.nord_username or self.nord_username
                            np = node.nord_password or self.nord_password
                            should_sync = (not data.get("has_credentials")) and (
                                (node.proxy_mode == "manual" and bool(node.manual_proxies))
                                or (node.proxy_mode == "vpn" and bool(nu and np))
                            )
                            if should_sync:
                                try:
                                    requests.post(
                                        f"{node.url}/config/proxy",
                                        json={
                                            "mode": node.proxy_mode,
                                            "proxy_type": node.proxy_type,
                                            "manual_proxies": node.manual_proxies,
                                            "nord_username": nu,
                                            "nord_password": np,
                                        },
                                        timeout=8.0,
                                    )
                                except Exception:
                                    pass
                        elif kind == "service":
                            node.active_threads = int(data.get("active_workers", 0))
                            out = data.get("outbox", {}) if isinstance(data.get("outbox"), dict) else {}
                            node.outbox_counts = out
                            node.total_accounts = int(data.get("queue_size", 0)) + int(out.get("seen_total", 0))
                        else:
                            node.active_threads = int(data.get("active_threads", 0))
                            out = data.get("outbox", {}) if isinstance(data.get("outbox"), dict) else {}
                            node.outbox_counts = out
                            node.total_accounts = int(data.get("total_accounts", 0))
                        node.uptime_seconds = float(data.get("uptime_seconds", 0.0))
                        node.last_seen = time.time()
                        if kind == "check":
                            sig = (
                                node.state,
                                int(out.get("pending_accounts", 0)),
                                int(out.get("outbox_ok", 0)),
                                int(out.get("outbox_non_ok", 0)),
                                node.total_accounts,
                            )
                            if node.last_progress_at == 0.0 or sig != node.last_progress_sig:
                                node.last_progress_sig = sig
                                node.last_progress_at = time.time()
                        return True
                finally:
                    resp.close()
            except Exception:
                pass

            elapsed = time.monotonic() - start_ts
            if elapsed >= wait_window:
                break
            sleep_s = min(5.0, wait_window - elapsed)
            if sleep_s > 0.0:
                time.sleep(sleep_s)

        node.is_online = False
        node.consecutive_failures += 1
        node.quota_exhausted = True
        node.state = "het_luu_luong"
        node.cooldown_until = time.time() + 300.0
        logger.warning(
            "Da danh thuc %s trong %.0fs nhung khong phan hoi -> danh dau het luu luong Render, chuyen viec sang con khac.",
            node.url,
            wait_window,
        )
        return False

    def wake_all_workers(self, timeout: float = 18.0) -> int:
        with self._lock:
            nodes = list(self.workers.values())
        if not nodes:
            return 0
        with ThreadPoolExecutor(max_workers=min(16, len(nodes))) as ex:
            results = list(ex.map(lambda n: self._ping_node(n, timeout=timeout, is_service=False), nodes))
        return sum(1 for r in results if r)

    def wake_services(self, timeout: float = 18.0) -> int:
        with self._lock:
            nodes = list(self.service_nodes.values())
        if not nodes:
            return 0
        with ThreadPoolExecutor(max_workers=min(16, len(nodes))) as ex:
            results = list(ex.map(lambda n: self._ping_node(n, timeout=timeout, is_service=True), nodes))
        return sum(1 for r in results if r)

    def wake_proxy_servers(self, timeout: float = 18.0) -> int:
        with self._lock:
            nodes = list(self.proxy_nodes.values())
        if not nodes:
            return 0
        with ThreadPoolExecutor(max_workers=min(16, len(nodes))) as ex:
            results = list(ex.map(lambda n: self._ping_node(n, timeout=timeout, node_kind="proxy"), nodes))
        return sum(1 for r in results if r)

    def refresh_all_statuses(self, timeout: float = 15.0) -> None:
        for n in list(self.workers.values()) + list(self.service_nodes.values()) + list(self.proxy_nodes.values()):
            n.cooldown_until = 0.0
        with ThreadPoolExecutor(max_workers=3) as ex:
            futures = [
                ex.submit(self.wake_all_workers, timeout),
                ex.submit(self.wake_services, timeout),
                ex.submit(self.wake_proxy_servers, timeout),
            ]
            for f in futures:
                f.result()

    def dispatch_evenly(self) -> int:
        pending = self.ledger.get_pending_accounts()
        if not pending:
            return 0

        now = time.time()
        with self._lock:
            idle_nodes = [
                n for n in self.workers.values()
                if n.is_online
                and not n.quota_exhausted
                and now >= n.cooldown_until
                and n.state in ("idle", "completed", "stopped")
            ]
            svc_urls = [
                s.url for s in self.service_nodes.values() if not s.quota_exhausted
            ] or list(self.service_urls)
            proxy_urls = [
                p.url for p in self.proxy_nodes.values() if not p.quota_exhausted and p.is_online
            ] or list(self.proxy_urls)

        if not idle_nodes:
            return 0

        idle_nodes.sort(key=lambda n: n.total_accounts)
        n_workers = len(idle_nodes)
        max_assign = min(len(pending), self.batch_size * n_workers)
        base_chunk = max_assign // n_workers
        rem = max_assign % n_workers

        slices: List[tuple[WorkerNodeState, List[str]]] = []
        offset = 0
        for idx, node in enumerate(idle_nodes):
            take = base_chunk + (1 if idx < rem else 0)
            if take <= 0:
                continue
            batch = pending[offset:offset + take]
            offset += take
            if batch:
                slices.append((node, batch))

        if not slices:
            return 0

        def _send_one(idx_w: int, pair: tuple[WorkerNodeState, List[str]]) -> int:
            node, batch = pair
            rotated_proxies = (
                proxy_urls[idx_w % len(proxy_urls):] + proxy_urls[:idx_w % len(proxy_urls)]
                if proxy_urls
                else []
            )
            payload = {
                "accounts": batch,
                "proxies": list(self.proxies),
                "use_proxy": self.use_proxy,
                "thread_count": self.thread_count,
                "timeout_seconds": self.timeout_seconds,
                "worker_service_urls": svc_urls,
                "docker_manager_url": self.public_url,
                "proxy_server_urls": rotated_proxies,
                "worker_id": node.url,
                "nord_username": self.nord_username,
                "nord_password": self.nord_password,
            }
            try:
                resp = self._get_session().post(f"{node.url}/start", json=payload, timeout=20.0)
                try:
                    if resp.status_code == 200:
                        node.state = "running"
                        now_ts = time.time()
                        node.dispatched_at = now_ts
                        node.last_progress_at = now_ts
                        node.last_progress_sig = None
                        self.ledger.mark_dispatched(node.url, batch)
                        return len(batch)
                    if not _is_render_quota_exhausted(resp):
                        # Loi tam thoi phia worker (vd 400): giu online, thu hoi nhip ngan 10s thay vi khoa 5 phut
                        node.is_online = True
                        node.quota_exhausted = False
                        node.state = "error"
                        node.cooldown_until = time.time() + 10.0
                        return 0
                finally:
                    resp.close()
            except Exception:
                pass
            # Khong danh dau het luu luong ngay sau 1 loi /start; danh thuc kiem tra du 30s truoc khi ket luan
            if self._ping_node(node, timeout=15.0, node_kind="check"):
                node.cooldown_until = time.time() + 5.0
            return 0

        # Giao dan cach nhe de tranh 10 worker cung dap vao NordVPN trong 1 tich tac gay khoa 407
        def _send_staggered(idx_pair: tuple[int, tuple[WorkerNodeState, List[str]]]) -> int:
            idx_w, pair_w = idx_pair
            if idx_w > 0:
                time.sleep(min(idx_w * 0.5, 4.0))
            return _send_one(idx_w, pair_w)

        with ThreadPoolExecutor(max_workers=min(4, len(slices))) as ex:
            counts = list(ex.map(_send_staggered, enumerate(slices)))
        return sum(counts)

    def pull_and_ack_all(self) -> int:
        total_saved = 0
        with self._lock:
            nodes = [n for n in self.workers.values() if n.is_online]
            svc_nodes = [s for s in self.service_nodes.values() if s.is_online]

        for node in nodes:
            try:
                resp = requests.get(f"{node.url}/pull_results", timeout=15.0)
                if resp.status_code == 200:
                    items = resp.json().get("items", [])
                    if items:
                        ack_ids = self.ledger.record_worker_results(items, "non_ok")
                        if ack_ids:
                            requests.post(f"{node.url}/ack_results", json={"ids": ack_ids}, timeout=10.0)
                            total_saved += len(ack_ids)
                resp.close()
            except Exception:
                pass

        for svc in svc_nodes:
            try:
                resp = requests.get(f"{svc.url}/pull_results", timeout=15.0)
                if resp.status_code == 200:
                    items = resp.json().get("items", [])
                    if items:
                        ack_ids = self.ledger.record_worker_results(items, "classified")
                        if ack_ids:
                            requests.post(f"{svc.url}/ack_results", json={"ids": ack_ids}, timeout=10.0)
                            total_saved += len(ack_ids)
                resp.close()
            except Exception:
                pass

        return total_saved

    def check_reclaim_dead_workers(self) -> int:
        reclaimed_total = 0
        with self._lock:
            nodes = list(self.workers.values())

        for node in nodes:
            if node.is_online and node.state == "error":
                reset_ok = False
                try:
                    r_stop = requests.post(f"{node.url}/stop", timeout=6.0)
                    reset_ok = r_stop.status_code == 200
                    r_stop.close()
                except Exception:
                    pass
                node.state = "stopped"
                node.cooldown_until = 0.0 if reset_ok else (time.time() + 10.0)
                cnt = self.ledger.reclaim_from_worker(node.url)
                if cnt:
                    node.dispatched_at = 0.0
                    node.last_progress_at = 0.0
                    node.last_progress_sig = None
                    reclaimed_total += cnt
                logger.warning("Worker %s bi ERROR -> da gui /stop tu reset (%d tai khoan thu hoi) de thu lai ngay.", node.url, cnt)
                continue

            has_dispatched = any(
                r.get("status") == "dispatched" and r.get("worker") == node.url
                for r in self.ledger.entries.values()
            )
            if not has_dispatched:
                continue

            dead = False
            if node.quota_exhausted or (not node.is_online and node.consecutive_failures >= 1):
                dead = True
            elif node.is_online and node.state == "running":
                ref_ts = node.last_progress_at or node.dispatched_at
                if ref_ts > 0 and (time.time() - ref_ts) > 210.0:
                    dead = True
                    try:
                        requests.post(f"{node.url}/stop", timeout=6.0)
                    except Exception:
                        pass
                    node.state = "stopped"
                    node.cooldown_until = time.time() + 15.0
                    logger.warning("Worker %s bi treo RUNNING qua 210s khong tien trien, gui lenh /stop va thu hoi.", node.url)
            elif node.is_online and node.state in ("idle", "completed", "stopped"):
                out_pending = int(node.outbox_counts.get("pending_accounts", 0))
                out_ok = int(node.outbox_counts.get("outbox_ok", node.outbox_counts.get("outbox_ok_tokens", 0)))
                out_non_ok = int(node.outbox_counts.get("outbox_non_ok", 0))
                svc_busy = any(
                    s.is_online and (s.state == "running" or s.active_threads > 0 or int(s.outbox_counts.get("pending_tokens", 0) or 0) > 0)
                    for s in self.service_nodes.values()
                )
                grace_seconds = 600.0 if (node.state == "completed" and (svc_busy or out_ok > 0)) else 45.0
                if out_pending == 0 and out_ok == 0 and out_non_ok == 0 and node.dispatched_at > 0 and (time.time() - node.dispatched_at) > grace_seconds:
                    dead = True

            if dead:
                cnt = self.ledger.reclaim_from_worker(node.url)
                if cnt:
                    node.dispatched_at = 0.0
                    node.last_progress_at = 0.0
                    node.last_progress_sig = None
                    reclaimed_total += cnt
                    logger.warning("Thu hoi %d tai khoan tu %s do het luu luong/treo/gian doan.", cnt, node.url)
        return reclaimed_total

    def has_pending_service_outbox(self) -> bool:
        with self._lock:
            return any(
                int(s.outbox_counts.get("outbox_classified", 0) or 0) > 0
                for s in self.service_nodes.values()
            )

    def run_cycle(self) -> None:
        if not self.ledger.has_active_work() and not self.has_pending_service_outbox():
            return
        with ThreadPoolExecutor(max_workers=3) as ex:
            futures = [
                ex.submit(self.wake_proxy_servers),
                ex.submit(self.wake_all_workers),
                ex.submit(self.wake_services),
            ]
            for f in futures:
                f.result()
        self.pull_and_ack_all()
        if self.ledger.has_active_work():
            self.check_reclaim_dead_workers()
            self.dispatch_evenly()

    def get_summary(self) -> Dict[str, Any]:
        stats = self.ledger.get_stats()
        with self._lock:
            w_list = list(self.workers.values())
            s_list = list(self.service_nodes.values())
            p_list = list(self.proxy_nodes.values())

        def _fmt(n: WorkerNodeState) -> str:
            if n.quota_exhausted:
                return "HẾT LƯU LƯỢNG"
            return n.state.upper() if n.is_online else "OFFLINE"

        return {
            "status": "online",
            "stats": stats,
            "has_active_work": self.ledger.has_active_work(),
            "total_workers": len(w_list),
            "online_workers": sum(1 for n in w_list if n.is_online),
            "total_services": len(s_list),
            "online_services": sum(1 for s in s_list if s.is_online),
            "total_proxies": len(p_list),
            "online_proxies": sum(1 for p in p_list if p.is_online),
            "workers": [
                {
                    "kind": "Worker Check",
                    "url": n.url,
                    "is_online": n.is_online,
                    "state": _fmt(n),
                    "active_threads": n.active_threads,
                    "total_accounts": n.total_accounts,
                }
                for n in w_list
            ],
            "services": [
                {
                    "kind": "Worker Service",
                    "url": s.url,
                    "is_online": s.is_online,
                    "state": _fmt(s),
                    "active_threads": s.active_threads,
                    "total_accounts": s.total_accounts,
                }
                for s in s_list
            ],
            "proxy_servers": [
                {
                    "kind": "Proxy Server",
                    "url": p.url,
                    "is_online": p.is_online,
                    "state": _fmt(p),
                    "active_threads": p.active_threads,
                    "total_accounts": p.total_accounts,
                }
                for p in p_list
            ],
        }
