"""
Entry point Docker worker_check:
- Tao VPN/xoay proxy NordVPN (50 cong) va check tai khoan Hotmail/Outlook.
- Check duoc tai khoan nao ghi ngay xuong file outbox tren o dia.
- Tu dong danh thuc worker_service va gui tai khoan OK kem token khi co viec;
  khong co viec thi nghi. Gui xong xoa ngay de chong trung lap.
- Tra ve cac tai khoan khong OK cho manager qua /pull_results va xoa ngay khi nhan /ack_results.
"""

from __future__ import annotations
from concurrent.futures import ThreadPoolExecutor
import gc
import json
import logging
import os
import shutil
import signal
import sys
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

import requests

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from core.client_store import ClientStore
from core.hotmail.config import RuntimeConfig, _build_output_paths
from core.hotmail_runner import HotmailRunner
from core.internal_proxy_rotator import InternalProxyRotator
from outbox import WorkerCheckOutbox, extract_email

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [%(levelname)s] [%(name)s]: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("WorkerCheckMain")

CONFIG_DIR = os.path.join(BASE_DIR, "config")
DATA_DIR = os.path.join(BASE_DIR, "data")
RUNNER_OUTPUT_DIR = os.path.join(BASE_DIR, "output")
SERVICE_CONFIG_FILE = os.path.join(CONFIG_DIR, "worker_service.json")

FIXED_PROCESS_COUNT = 5
FIXED_THREADS_PER_PROCESS = 5
FIXED_REPORTED_THREADS = 5

NON_OK_FILES = {
    "wrong_pass": "wrong_pass.txt",
    "not_exist": "not_exist.txt",
    "account_locked": "account_locked.txt",
    "help_us": "help_us.txt",
    "too_many_requests": "too_many_requests.txt",
    "not_access_token": "not_access_token.txt",
    "error": "error.txt",
    "stop": "stop.txt",
}

_SERVICE_INSTANCE: Optional["WorkerCheckService"] = None


def load_worker_service_urls() -> List[str]:
    env_url = os.environ.get("WORKER_SERVICE_URL", "").strip()
    urls: List[str] = []
    if env_url:
        urls.extend([u.strip().rstrip("/") for u in env_url.split(",") if u.strip()])
    if os.path.exists(SERVICE_CONFIG_FILE):
        try:
            with open(SERVICE_CONFIG_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, list):
                    for u in data:
                        clean = str(u or "").strip().rstrip("/")
                        if clean and clean not in urls:
                            urls.append(clean)
        except Exception as exc:
            logger.warning("Loi doc %s: %s", SERVICE_CONFIG_FILE, exc)
    return urls


class WorkerCheckService:
    """Quan ly tien trinh check Hotmail, thu hoach output va day token sang worker_service."""

    def __init__(self):
        self.outbox = WorkerCheckOutbox(DATA_DIR)
        self.stop_event = threading.Event()
        self._lock = threading.RLock()
        self._start_time = time.time()

        self._state = "idle"
        self._last_error = ""
        self._total_accounts = 0
        self._runner: Optional[HotmailRunner] = None
        self._rotator: Optional[InternalProxyRotator] = None
        self._worker_thread: Optional[threading.Thread] = None
        self._harvested_emails: Set[str] = set()
        self.worker_service_urls: List[str] = load_worker_service_urls()
        self._service_rr_idx = 0

        os.makedirs(RUNNER_OUTPUT_DIR, exist_ok=True)
        self._pusher_thread = threading.Thread(target=self._service_pusher_loop, daemon=True)
        self._pusher_thread.start()

        # Neu container vua thuc day sau khi sleep ma con pending_accounts -> chay tiep ngay
        self._resume_pending_if_any()

    def _resume_pending_if_any(self) -> None:
        pending = self.outbox.load_pending_accounts()
        if not pending:
            return
        cfg = self.outbox.load_run_config()
        logger.info("Phat hien %d tai khoan chua check xong truoc khi sleep, tu dong chay tiep...", len(pending))
        try:
            self.start_task(
                accounts=pending,
                proxies=cfg.get("proxies", []),
                use_proxy=bool(cfg.get("use_proxy", True)),
                thread_count=int(cfg.get("thread_count", 5)),
                timeout_seconds=int(cfg.get("timeout_seconds", 15)),
                worker_service_urls=cfg.get("worker_service_urls") or self.worker_service_urls,
            )
        except Exception as exc:
            logger.error("Loi resume pending accounts: %s", exc)

    def _resolve_client_id(self) -> str:
        try:
            return ClientStore().choose_random_client_id()
        except Exception:
            return "61266d35-6ca2-46e9-b436-ba70f4296e52"

    def get_status(self) -> Dict[str, Any]:
        with self._lock:
            active_threads = FIXED_REPORTED_THREADS if self._state == "running" else 0
            counts = self.outbox.counts()
            return {
                "status": "online",
                "state": self._state,
                "is_running": self._state == "running",
                "uptime_seconds": round(time.time() - self._start_time, 2),
                "active_threads": active_threads,
                "total_accounts": self._total_accounts,
                "outbox": counts,
                "last_error": self._last_error,
            }

    def start_task(
        self,
        accounts: List[str],
        proxies: Optional[List[str]] = None,
        use_proxy: bool = True,
        thread_count: int = 5,
        timeout_seconds: int = 15,
        worker_service_urls: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        clean_accounts = [str(a).strip() for a in accounts if str(a).strip()]
        if not clean_accounts:
            raise ValueError("Danh sach tai khoan rong.")

        clean_proxies = [str(p).strip() for p in (proxies or []) if str(p).strip()]
        if worker_service_urls:
            self.worker_service_urls = [
                str(u).strip().rstrip("/") for u in worker_service_urls if str(u).strip()
            ]

        with self._lock:
            total_pending = self.outbox.add_pending_accounts(clean_accounts)
            safe_procs = FIXED_PROCESS_COUNT
            threads_per_proc = FIXED_THREADS_PER_PROCESS
            self.outbox.save_run_config({
                "proxies": clean_proxies,
                "use_proxy": bool(use_proxy),
                "thread_count": FIXED_REPORTED_THREADS,
                "timeout_seconds": max(5, int(timeout_seconds)),
                "worker_service_urls": self.worker_service_urls,
            })

            if self._state == "running":
                return {
                    "success": True,
                    "message": f"Da bo sung them tai khoan vao hang doi (tong pending: {total_pending})",
                    "total_pending": total_pending,
                }

            try:
                self._last_error = ""
                self._harvested_emails.clear()
                self._clear_runner_output_dir()

                pending_all = self.outbox.load_pending_accounts()
                self._total_accounts = len(pending_all)

                accounts_file = os.path.join(DATA_DIR, "current_batch.txt")
                with open(accounts_file, "w", encoding="utf-8") as f:
                    f.write("\n".join(pending_all) + "\n")

                if use_proxy:
                    self._rotator = InternalProxyRotator(
                        start_port=20000,
                        port_count=20,
                        upstream_proxies=clean_proxies,
                    )
                    effective_proxies = self._rotator.start() or list(self._rotator.proxies)
                else:
                    self._rotator = None
                    effective_proxies = []

                proxy_file = os.path.join(DATA_DIR, "current_proxies.txt")
                with open(proxy_file, "w", encoding="utf-8") as f:
                    if effective_proxies:
                        f.write("\n".join(effective_proxies) + "\n")

                runtime_cfg = RuntimeConfig(
                    accounts_file=accounts_file,
                    proxy_file=proxy_file,
                    output_dir=RUNNER_OUTPUT_DIR,
                    output=_build_output_paths(RUNNER_OUTPUT_DIR),
                    client_id=self._resolve_client_id(),
                    use_proxy=bool(use_proxy and effective_proxies),
                    headless=True,
                    worker_rest_seconds=1,
                    timeout_seconds=max(5, int(timeout_seconds)),
                )

                self._runner = HotmailRunner(
                    runtime_config=runtime_cfg,
                    thread_count=safe_procs,
                    log=self._on_runner_log,
                    threads_per_process=threads_per_proc,
                )
                self._state = "running"
                self._worker_thread = threading.Thread(target=self._run_loop, daemon=True)
                self._worker_thread.start()
            except Exception as exc:
                logger.exception("Loi khoi chay start_task: %s", exc)
                self._state = "error"
                self._last_error = str(exc)
                if self._rotator is not None:
                    try:
                        self._rotator.stop()
                    except Exception:
                        pass
                    self._rotator = None
                raise

            return {
                "success": True,
                "message": f"Da khoi chay check {self._total_accounts} tai khoan",
                "total_accounts": self._total_accounts,
            }

    def _on_runner_log(self, msg: str) -> None:
        logger.info("[Runner] %s", msg)

    def _clear_runner_output_dir(self) -> None:
        if os.path.exists(RUNNER_OUTPUT_DIR):
            for item in os.listdir(RUNNER_OUTPUT_DIR):
                p = os.path.join(RUNNER_OUTPUT_DIR, item)
                try:
                    if os.path.isdir(p):
                        shutil.rmtree(p, ignore_errors=True)
                    else:
                        os.remove(p)
                except Exception:
                    pass
        os.makedirs(RUNNER_OUTPUT_DIR, exist_ok=True)

    def _harvest_runner_outputs(self) -> None:
        """Doc ngay ket qua tu runner_output va ghi xuong outbox ben vung."""
        newly_confirmed: Set[str] = set()

        # 1. Thu hoach tokens.jsonl (uu tien cao nhat vi chua token de doc mail)
        tokens_path = os.path.join(RUNNER_OUTPUT_DIR, "tokens.jsonl")
        token_emails: Set[str] = set()
        ok_items: List[Dict[str, Any]] = []
        if os.path.exists(tokens_path):
            try:
                with open(tokens_path, "r", encoding="utf-8", errors="replace") as f:
                    for line in f:
                        s = line.strip()
                        if not s:
                            continue
                        try:
                            obj = json.loads(s)
                        except Exception:
                            continue
                        em = extract_email(obj.get("account", "") or obj.get("email", ""))
                        if not em:
                            continue
                        token_emails.add(em)
                        if em not in self._harvested_emails:
                            ok_items.append(obj)
                            self._harvested_emails.add(em)
                            newly_confirmed.add(em)
            except Exception as exc:
                logger.debug("Loi doc tokens.jsonl: %s", exc)

        # 2. Thu hoach ok.txt (neu co dong OK chua co trong tokens.jsonl)
        ok_path = os.path.join(RUNNER_OUTPUT_DIR, "ok.txt")
        if os.path.exists(ok_path):
            try:
                with open(ok_path, "r", encoding="utf-8", errors="replace") as f:
                    for line in f:
                        s = line.strip()
                        em = extract_email(s)
                        if not em or em in self._harvested_emails or em in token_emails:
                            continue
                        ok_items.append({"account": s, "email": em})
                        self._harvested_emails.add(em)
                        newly_confirmed.add(em)
            except Exception as exc:
                logger.debug("Loi doc ok.txt: %s", exc)

        if ok_items:
            added_ok = self.outbox.append_ok_tokens(ok_items)
            if added_ok:
                logger.info("Da ghi ngay %d tai khoan OK vao outbox_ok_tokens", added_ok)

        # 3. Thu hoach cac file non-OK (wrong_pass, not_exist, locked, ...)
        non_ok_records: List[Dict[str, str]] = []
        for category, fname in NON_OK_FILES.items():
            fpath = os.path.join(RUNNER_OUTPUT_DIR, fname)
            if not os.path.exists(fpath):
                continue
            try:
                with open(fpath, "r", encoding="utf-8", errors="replace") as f:
                    for line in f:
                        s = line.strip()
                        em = extract_email(s)
                        if not em or em in self._harvested_emails:
                            continue
                        non_ok_records.append({"email": em, "category": category, "line": s})
                        self._harvested_emails.add(em)
                        newly_confirmed.add(em)
            except Exception as exc:
                logger.debug("Loi doc %s: %s", fname, exc)

        if non_ok_records:
            added_non = self.outbox.append_non_ok(non_ok_records)
            if added_non:
                logger.info("Da ghi ngay %d tai khoan non-OK vao outbox_non_ok", added_non)

        if newly_confirmed:
            self.outbox.remove_pending_emails(newly_confirmed)

    def _run_loop(self) -> None:
        try:
            if self._runner is not None:
                self._runner.start()
                while self._runner.is_running() and not self.stop_event.is_set():
                    self._harvest_runner_outputs()
                    self._runner._sync_process_records()
                    if all(not p.is_alive() for p in self._runner._processes):
                        break
                    time.sleep(2.0)
                self._runner.wait()

            self._harvest_runner_outputs()
            with self._lock:
                self._state = "completed"
        except Exception as exc:
            logger.exception("Loi trong qua trinh check Hotmail: %s", exc)
            with self._lock:
                self._last_error = str(exc)
                self._state = "error"
        finally:
            if self._rotator is not None:
                try:
                    self._rotator.stop()
                except Exception:
                    pass
                self._rotator = None
            self._runner = None
            gc.collect()
            # Kiem tra neu trong luc chay co them tai khoan moi duoc day vao pending
            if not self.stop_event.is_set() and self.outbox.load_pending_accounts():
                logger.info("Con tai khoan moi trong pending_accounts, tu dong chay tiep...")
                self._resume_pending_if_any()

    def _service_pusher_loop(self) -> None:
        """
        Luong ngam danh thuc worker_service va gui token OK khi co viec.
        Khong co viec thi nghi, gui xong xoa ngay de chong trung lap.
        """
        while not self.stop_event.is_set():
            try:
                batch = self.outbox.peek_ok_tokens(limit=50)
                is_running = self._state == "running"
                if not batch and not is_running:
                    self.stop_event.wait(5.0)
                    continue

                urls = self.worker_service_urls or load_worker_service_urls()
                if not urls:
                    self.stop_event.wait(5.0)
                    continue

                # Danh thuc dong thoi tat ca worker_service va loai bo con het luu luong Render
                online_services = self._wake_worker_service(urls)

                if batch and online_services:
                    sent_ids = self._send_batch_to_worker_service(online_services, batch)
                    if sent_ids:
                        removed = self.outbox.delete_ok_tokens_by_ids(sent_ids)
                        logger.info("Da chia deu %d token sang worker_service va xoa khoi outbox", removed)
                        continue
            except Exception as exc:
                logger.debug("Loi service_pusher_loop: %s", exc)
            self.stop_event.wait(5.0)

    def _wake_worker_service(self, urls: List[str]) -> List[str]:
        """Danh thuc dong thoi worker_service, bo qua con het luu luong (503/402/no-server)."""
        if not urls:
            return []

        def _ping(u: str):
            for attempt in range(3):
                try:
                    resp = requests.get(f"{u}/status", timeout=15.0)
                    if resp.status_code == 200:
                        data = resp.json()
                        load = int(data.get("queue_size", 0)) + int(data.get("active_workers", 0))
                        return (u, load)
                except Exception:
                    pass
                if attempt < 2:
                    self.stop_event.wait(10.0)
            logger.warning("WorkerService %s da thu danh thuc 3 lan khong phan hoi (het luu luong), chuyen viec cho con khac.", u)
            return None

        with ThreadPoolExecutor(max_workers=min(16, len(urls))) as ex:
            results = [r for r in ex.map(_ping, urls) if r is not None]

        results.sort(key=lambda x: x[1])
        return [u for u, _ in results]

    def _send_batch_to_worker_service(self, urls: List[str], batch: List[Dict[str, Any]]) -> Set[str]:
        """Chia deu danh sach token cho tat ca worker_service (round-robin + chia slice deu)."""
        if not urls or not batch:
            return set()

        n_svc = len(urls)
        start_idx = self._service_rr_idx % n_svc
        rotated_urls = urls[start_idx:] + urls[:start_idx]
        self._service_rr_idx = (self._service_rr_idx + min(len(batch), n_svc)) % n_svc

        # Chia deu batch cho toi da n_svc worker_service
        buckets: List[List[Dict[str, Any]]] = [[] for _ in range(min(n_svc, len(batch)))]
        for i, item in enumerate(batch):
            buckets[i % len(buckets)].append(item)

        def _post_slice(target_url: str, items_slice: List[Dict[str, Any]]) -> Set[str]:
            payload = {"tokens": items_slice}
            for ep in (f"{target_url}/submit_tokens", f"{target_url}/check_services", f"{target_url}/tokens"):
                try:
                    resp = requests.post(ep, json=payload, timeout=20.0)
                    if resp.status_code in (200, 201):
                        return {str(r.get("id")) for r in items_slice if r.get("id")}
                except Exception as exc:
                    logger.debug("Loi gui slice toi %s: %s", ep, exc)
            return set()

        sent_ids: Set[str] = set()
        with ThreadPoolExecutor(max_workers=len(buckets)) as ex:
            futures = [ex.submit(_post_slice, rotated_urls[i], buckets[i]) for i in range(len(buckets))]
            for fut in futures:
                sent_ids.update(fut.result())
        return sent_ids

    def stop_task(self) -> None:
        self.stop_event.set()
        if self._runner is not None:
            try:
                self._runner.stop()
            except Exception:
                pass
        self._harvest_runner_outputs()
        if self._rotator is not None:
            try:
                self._rotator.stop()
            except Exception:
                pass
            self._rotator = None
        with self._lock:
            self._state = "stopped"


class WorkerCheckHandler(BaseHTTPRequestHandler):
    def _send_json(self, code: int, data: Dict[str, Any]) -> None:
        raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(raw)

    def _read_json(self) -> Dict[str, Any]:
        try:
            length = int(self.headers.get("Content-Length", 0))
            if length <= 0:
                return {}
            return json.loads(self.rfile.read(length).decode("utf-8"))
        except Exception:
            return {}

    def do_GET(self) -> None:
        svc = _SERVICE_INSTANCE
        path = self.path.split("?")[0].rstrip("/")
        if path in ("", "/health", "/status"):
            self._send_json(HTTPStatus.OK, svc.get_status() if svc else {"status": "booting"})
        elif path == "/pull_results":
            items = svc.outbox.pull_non_ok(limit=500) if svc else []
            self._send_json(HTTPStatus.OK, {"success": True, "items": items})
        else:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

    def do_POST(self) -> None:
        svc = _SERVICE_INSTANCE
        if svc is None:
            self._send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "Server not ready"})
            return
        path = self.path.split("?")[0].rstrip("/")
        body = self._read_json()

        if path == "/start":
            try:
                res = svc.start_task(
                    accounts=body.get("accounts", []),
                    proxies=body.get("proxies", []),
                    use_proxy=bool(body.get("use_proxy", True)),
                    thread_count=int(body.get("thread_count", 5)),
                    timeout_seconds=int(body.get("timeout_seconds", 15)),
                    worker_service_urls=body.get("worker_service_urls"),
                )
                self._send_json(HTTPStatus.OK, res)
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"success": False, "error": str(exc)})
        elif path == "/stop":
            svc.stop_task()
            self._send_json(HTTPStatus.OK, {"success": True, "message": "Da dung check"})
        elif path == "/ack_results":
            ids = {str(x) for x in body.get("ids", []) if x}
            removed = svc.outbox.ack_non_ok_by_ids(ids)
            self._send_json(HTTPStatus.OK, {"success": True, "removed": removed})
        else:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

    def log_message(self, fmt: str, *args: Any) -> None:
        pass


def main() -> None:
    global _SERVICE_INSTANCE
    _SERVICE_INSTANCE = WorkerCheckService()
    port = int(os.environ.get("PORT", 8080))
    httpd = ThreadingHTTPServer(("0.0.0.0", port), WorkerCheckHandler)
    httpd.daemon_threads = True

    def _shutdown(signum, frame):
        logger.info("Nhan tin hieu shutdown (%s), dang thu hoach du lieu cuoi...", signum)
        if _SERVICE_INSTANCE:
            _SERVICE_INSTANCE.stop_task()
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    try:
        signal.signal(signal.SIGTERM, _shutdown)
        signal.signal(signal.SIGINT, _shutdown)
    except Exception:
        pass

    logger.info("WorkerCheck Server da khoi dong tai cong %d", port)
    try:
        httpd.serve_forever()
    finally:
        if _SERVICE_INSTANCE:
            _SERVICE_INSTANCE.stop_task()
        httpd.server_close()


if __name__ == "__main__":
    main()
