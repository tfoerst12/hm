"""
Entry point Docker worker_check:
- Tao VPN/xoay proxy NordVPN (50 cong) va check tai khoan Hotmail/Outlook.
- Check duoc tai khoan nao ghi ngay xuong file outbox tren o dia.
- Tu dong danh thuc worker_service va gui tai khoan OK kem token khi co viec;
  khong co viec thi nghi. Gui xong xoa ngay de chong trung lap.
- Tra ve cac tai khoan khong OK cho manager qua /pull_results va xoa ngay khi nhan /ack_results.
"""

from __future__ import annotations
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
from typing import Any, Dict, List, Optional, Set

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from core.client_store import ClientStore
from core.hotmail.config import RuntimeConfig, _build_output_paths
from core.hotmail_runner import HotmailRunner
from outbox import WorkerCheckOutbox, extract_account_key, extract_email
from realtime_pusher import RealtimeResultPusher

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
PROXY_SERVERS_FILE = os.path.join(CONFIG_DIR, "proxy_servers.json")

FIXED_PROCESS_COUNT = 1
FIXED_THREADS_PER_PROCESS = 10
FIXED_REPORTED_THREADS = 10
STALL_TIMEOUT_SECONDS = 180.0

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


def load_docker_manager_urls() -> List[str]:
    env_url = os.environ.get("DOCKER_MANAGER_URL", "").strip()
    urls: List[str] = []
    if env_url:
        urls.extend([u.strip().rstrip("/") for u in env_url.split(",") if u.strip()])
    return urls


def load_proxy_server_urls() -> List[str]:
    env_url = os.environ.get("DOCKER_PROXY_URL", "").strip()
    urls: List[str] = []
    if env_url:
        urls.extend([u.strip().rstrip("/") for u in env_url.split(",") if u.strip()])
    if os.path.exists(PROXY_SERVERS_FILE):
        try:
            with open(PROXY_SERVERS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, list):
                    for u in data:
                        clean = str(u or "").strip().rstrip("/")
                        if clean and clean not in urls:
                            urls.append(clean)
        except Exception:
            pass
    return urls


class WorkerCheckService:
    """Quan ly tien trinh check Hotmail, thu hoach output va day ket qua realtime."""

    def __init__(self):
        self.outbox = WorkerCheckOutbox(DATA_DIR)
        self.stop_event = threading.Event()
        self._task_stop_event = threading.Event()
        self._lock = threading.RLock()
        self._start_time = time.time()

        self._state = "idle"
        self._last_error = ""
        self._total_accounts = 0
        self._runner: Optional[HotmailRunner] = None
        self._worker_thread: Optional[threading.Thread] = None
        self._harvested_emails: Set[str] = set()
        self._harvest_offsets: Dict[str, int] = {}
        self._ok_lines_by_key: Dict[str, str] = {}
        self._ok_seen_at: Dict[str, float] = {}
        self.worker_service_urls: List[str] = load_worker_service_urls()
        self.docker_manager_urls: List[str] = load_docker_manager_urls()
        self.proxy_server_urls: List[str] = load_proxy_server_urls()

        saved_cfg = self.outbox.load_run_config()
        if isinstance(saved_cfg.get("docker_manager_urls"), list):
            for u in saved_cfg.get("docker_manager_urls", []):
                clean = str(u or "").strip().rstrip("/")
                if clean and clean not in self.docker_manager_urls:
                    self.docker_manager_urls.append(clean)
        if isinstance(saved_cfg.get("proxy_server_urls"), list):
            for u in saved_cfg.get("proxy_server_urls", []):
                clean = str(u or "").strip().rstrip("/")
                if clean and clean not in self.proxy_server_urls:
                    self.proxy_server_urls.append(clean)

        os.makedirs(RUNNER_OUTPUT_DIR, exist_ok=True)
        self.pusher = RealtimeResultPusher(
            outbox=self.outbox,
            stop_event=self.stop_event,
            get_service_urls=lambda: list(self.worker_service_urls or load_worker_service_urls()),
            get_dm_urls=lambda: list(self.docker_manager_urls),
            is_running_fn=lambda: self._state == "running",
        )
        self.pusher.start()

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
                thread_count=int(cfg.get("thread_count", 10)),
                timeout_seconds=int(cfg.get("timeout_seconds", 15)),
                worker_service_urls=cfg.get("worker_service_urls") or self.worker_service_urls,
                docker_manager_urls=cfg.get("docker_manager_urls") or self.docker_manager_urls,
                proxy_server_urls=cfg.get("proxy_server_urls") or self.proxy_server_urls,
                nord_username=str(cfg.get("nord_username", "")),
                nord_password=str(cfg.get("nord_password", "")),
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
        thread_count: int = 10,
        timeout_seconds: int = 15,
        worker_service_urls: Optional[List[str]] = None,
        docker_manager_url: Optional[str] = None,
        docker_manager_urls: Optional[List[str]] = None,
        proxy_server_urls: Optional[List[str]] = None,
        worker_id: str = "",
        nord_username: str = "",
        nord_password: str = "",
    ) -> Dict[str, Any]:
        clean_accounts = [str(a).strip() for a in accounts if str(a).strip()]
        if not clean_accounts:
            raise ValueError("Danh sach tai khoan rong.")

        clean_nord_user = str(nord_username or "").strip()
        clean_nord_pass = str(nord_password or "").strip()
        if not clean_nord_user or not clean_nord_pass:
            saved_cfg = self.outbox.load_run_config()
            if not clean_nord_user:
                clean_nord_user = str(saved_cfg.get("nord_username", "") or "").strip()
            if not clean_nord_pass:
                clean_nord_pass = str(saved_cfg.get("nord_password", "") or "").strip()
        if worker_service_urls:
            self.worker_service_urls = [
                str(u).strip().rstrip("/") for u in worker_service_urls if str(u).strip()
            ]
        if proxy_server_urls is not None:
            self.proxy_server_urls = [
                str(u).strip().rstrip("/") for u in proxy_server_urls if str(u).strip()
            ]
        dm_inputs: List[str] = []
        if docker_manager_url:
            dm_inputs.append(str(docker_manager_url).strip().rstrip("/"))
        if docker_manager_urls:
            dm_inputs.extend([str(u).strip().rstrip("/") for u in docker_manager_urls if str(u).strip()])
        if dm_inputs:
            for u in dm_inputs:
                if u and u not in self.docker_manager_urls:
                    self.docker_manager_urls.append(u)

        with self._lock:
            total_pending = self.outbox.add_pending_accounts(clean_accounts)
            safe_procs = FIXED_PROCESS_COUNT
            threads_per_proc = FIXED_THREADS_PER_PROCESS
            self.outbox.save_run_config({
                "use_proxy": bool(use_proxy),
                "thread_count": FIXED_REPORTED_THREADS,
                "timeout_seconds": max(5, int(timeout_seconds)),
                "worker_service_urls": self.worker_service_urls,
                "docker_manager_urls": self.docker_manager_urls,
                "proxy_server_urls": self.proxy_server_urls,
                "nord_username": clean_nord_user,
                "nord_password": clean_nord_pass,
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

                ps_path = os.path.join(DATA_DIR, "proxy_servers.json")
                with open(ps_path, "w", encoding="utf-8") as f:
                    json.dump(self.proxy_server_urls if use_proxy else [], f, ensure_ascii=False)
                wid_val = str(worker_id or "").strip() or os.environ.get("RENDER_EXTERNAL_URL", "").strip() or os.environ.get("RENDER_SERVICE_NAME", "").strip()
                if wid_val:
                    with open(os.path.join(DATA_DIR, "worker_id.txt"), "w", encoding="utf-8") as f:
                        f.write(wid_val)

                effective_proxies = [
                    str(p).strip() for p in (proxies or []) if str(p).strip()
                ] if use_proxy else []

                proxy_file = os.path.join(DATA_DIR, "current_proxies.txt")
                with open(proxy_file, "w", encoding="utf-8") as f:
                    if effective_proxies:
                        f.write("\n".join(effective_proxies) + "\n")

                has_any_proxy = bool(use_proxy and (self.proxy_server_urls or effective_proxies))

                runtime_cfg = RuntimeConfig(
                    accounts_file=accounts_file,
                    proxy_file=proxy_file,
                    output_dir=RUNNER_OUTPUT_DIR,
                    output=_build_output_paths(RUNNER_OUTPUT_DIR),
                    client_id=self._resolve_client_id(),
                    use_proxy=has_any_proxy,
                    headless=True,
                    worker_rest_seconds=0,
                    timeout_seconds=max(5, int(timeout_seconds)),
                )

                self._runner = HotmailRunner(
                    runtime_config=runtime_cfg,
                    thread_count=safe_procs,
                    log=self._on_runner_log,
                    threads_per_process=threads_per_proc,
                )
                self._task_stop_event.clear()
                self._state = "running"
                self._worker_thread = threading.Thread(target=self._run_loop, daemon=True)
                self._worker_thread.start()
            except Exception as exc:
                logger.exception("Loi khoi chay start_task: %s", exc)
                self._state = "error"
                self._last_error = str(exc)
                # Thu hoi ngay batch vua nhan neu khoi tao that bai de tranh kẹt pending cuc bo
                try:
                    self.outbox.remove_pending_emails({extract_account_key(a) or "" for a in clean_accounts})
                except Exception:
                    pass
                raise

            return {
                "success": True,
                "message": f"Da khoi chay check {self._total_accounts} tai khoan",
                "total_accounts": self._total_accounts,
            }

    def _on_runner_log(self, msg: str) -> None:
        logger.info("[Runner] %s", msg)

    def _clear_runner_output_dir(self) -> None:
        self._harvest_offsets.clear()
        self._ok_lines_by_key.clear()
        self._ok_seen_at.clear()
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

    def _read_appended_lines(self, fpath: str) -> List[str]:
        """Chi doc phan byte moi ghi them tinh tu offset cu, giam tai CPU va I/O cho 512MB RAM."""
        if not os.path.exists(fpath):
            return []
        try:
            size = os.path.getsize(fpath)
        except OSError:
            return []
        offset = self._harvest_offsets.get(fpath, 0)
        if size <= offset:
            return []
        lines: List[str] = []
        try:
            with open(fpath, "rb") as f:
                f.seek(offset)
                chunk = f.read()
            last_nl = chunk.rfind(b"\n")
            if last_nl < 0:
                return []
            complete = chunk[:last_nl + 1]
            self._harvest_offsets[fpath] = offset + len(complete)
            for raw in complete.decode("utf-8", errors="replace").splitlines():
                s = raw.strip()
                if s:
                    lines.append(s)
        except Exception as exc:
            logger.debug("Loi doc incremental %s: %s", fpath, exc)
        return lines

    def _harvest_runner_outputs(self, *, final_flush: bool = False) -> int:
        """Doc tang dan ket qua moi tu runner_output va ghi xuong outbox ben vung (khop theo email:password)."""
        newly_confirmed: Set[str] = set()
        now_ts = time.monotonic()

        # Doc ok.txt truoc de uu tien lay dong day du Country + Payment + Orders
        ok_path = os.path.join(RUNNER_OUTPUT_DIR, "ok.txt")
        for s in self._read_appended_lines(ok_path):
            key = extract_account_key(s)
            if key and len(s) > len(self._ok_lines_by_key.get(key, "")):
                self._ok_lines_by_key[key] = s
                self._ok_seen_at.setdefault(key, now_ts)

        # 1. Thu hoach tokens.jsonl (uu tien cao nhat vi chua token de doc mail)
        tokens_path = os.path.join(RUNNER_OUTPUT_DIR, "tokens.jsonl")
        token_keys: Set[str] = set()
        ok_items: List[Dict[str, Any]] = []
        for s in self._read_appended_lines(tokens_path):
            try:
                obj = json.loads(s)
            except Exception:
                continue
            raw_acc = obj.get("account", "") or obj.get("email", "")
            key = extract_account_key(raw_acc)
            if not key:
                continue
            token_keys.add(key)
            if key not in self._harvested_emails:
                full_ok = self._ok_lines_by_key.get(key, "")
                if full_ok and len(full_ok) > len(str(obj.get("account", ""))):
                    obj["account"] = full_ok
                ok_items.append(obj)
                self._harvested_emails.add(key)
                newly_confirmed.add(key)

        # 2. Thu hoach cac dong ok.txt chua co trong tokens.jsonl (doi nhip ngan 2s de tokens.jsonl kip ghi xong truoc)
        for key, s in self._ok_lines_by_key.items():
            if key in self._harvested_emails or key in token_keys:
                continue
            if not final_flush and (now_ts - self._ok_seen_at.get(key, now_ts)) < 2.0:
                continue
            em = extract_email(s) or key
            ok_items.append({"account": s, "email": em})
            self._harvested_emails.add(key)
            newly_confirmed.add(key)

        added_ok = 0
        if ok_items:
            added_ok = self.outbox.append_ok_tokens(ok_items)
            if added_ok:
                logger.info("Da ghi ngay %d tai khoan OK vao outbox_ok_tokens", added_ok)

        # 3. Thu hoach cac file non-OK (wrong_pass, not_exist, locked, ...)
        non_ok_records: List[Dict[str, str]] = []
        for category, fname in NON_OK_FILES.items():
            fpath = os.path.join(RUNNER_OUTPUT_DIR, fname)
            for s in self._read_appended_lines(fpath):
                key = extract_account_key(s)
                em = extract_email(s)
                if not key or key in self._harvested_emails:
                    continue
                non_ok_records.append({"email": em or key, "category": category, "line": s})
                self._harvested_emails.add(key)
                newly_confirmed.add(key)

        added_non = 0
        if non_ok_records:
            added_non = self.outbox.append_non_ok(non_ok_records)
            if added_non:
                logger.info("Da ghi ngay %d tai khoan non-OK vao outbox_non_ok", added_non)

        if newly_confirmed:
            self.outbox.remove_pending_emails(newly_confirmed)

        if added_ok or added_non:
            # Danh thuc luong day ngay lap tuc de gui du lieu realtime
            self.pusher.notify()
        return added_ok + added_non

    def _run_loop(self) -> None:
        try:
            if self._runner is not None:
                self._runner.start()
                last_progress_ts = time.time()
                last_pending = self.outbox.counts().get("pending_accounts", 0)
                last_count_check = last_progress_ts
                empty_pending_since = 0.0

                while self._runner.is_running() and not self.stop_event.is_set() and not self._task_stop_event.is_set():
                    harvested_now = self._harvest_runner_outputs()
                    if not self._runner._inproc_mode:
                        self._runner._sync_process_records()
                    if not self._runner.has_alive_workers():
                        break

                    now = time.time()
                    if harvested_now > 0:
                        last_progress_ts = now
                    if harvested_now > 0 or (now - last_count_check) >= 2.0:
                        last_count_check = now
                        cur_pending = self.outbox.counts().get("pending_accounts", 0)
                        if cur_pending != last_pending:
                            last_pending = cur_pending
                            last_progress_ts = now
                        if cur_pending == 0:
                            if empty_pending_since == 0.0:
                                empty_pending_since = now
                            elif (now - empty_pending_since) >= 10.0:
                                logger.warning("Pending da het nhung runner chua thoat, tu dong dung runner.")
                                self._runner.request_stop()
                                break
                        else:
                            empty_pending_since = 0.0
                            if (now - last_progress_ts) >= STALL_TIMEOUT_SECONDS:
                                logger.warning("Runner bi treo qua %.0fs khong co tien trien, tu dong dung de thu hoi.", STALL_TIMEOUT_SECONDS)
                                self._runner.request_stop()
                                break

                    time.sleep(0.8)
                self._runner.wait()

            self._harvest_runner_outputs(final_flush=True)
            with self._lock:
                if self._task_stop_event.is_set():
                    self._state = "stopped"
                else:
                    self._state = "completed"
        except Exception as exc:
            logger.exception("Loi trong qua trinh check Hotmail: %s", exc)
            with self._lock:
                self._last_error = str(exc)
                self._state = "error"
        finally:
            self._runner = None
            gc.collect()
            # Neu gap ERROR hoac van con pending_accounts -> cho nhip ngan 5s roi tu dong chay lai
            if not self.stop_event.is_set() and not self._task_stop_event.is_set() and self.outbox.load_pending_accounts():
                if self._state == "error":
                    logger.warning("Worker gap ERROR nhung van con pending, tu dong thu lai sau 5s...")
                    self.stop_event.wait(5.0)
                    with self._lock:
                        self._last_error = ""
                        self._state = "stopped"
                else:
                    logger.info("Con tai khoan moi trong pending_accounts, tu dong chay tiep...")
                if not self.stop_event.is_set() and not self._task_stop_event.is_set():
                    self._resume_pending_if_any()

    def stop_task(self, shutdown_server: bool = False) -> None:
        self._task_stop_event.set()
        if shutdown_server:
            self.stop_event.set()
        if self._runner is not None:
            try:
                self._runner.request_stop()
            except Exception:
                pass
        wt = self._worker_thread
        if wt is not None and wt.is_alive() and wt is not threading.current_thread():
            wt.join(timeout=3.5)
        self._harvest_runner_outputs(final_flush=True)
        if not shutdown_server:
            # Xoa pending cuc bo khi nhan lenh /stop de docker_manager thu hoi va chia sang node khac
            remaining = self.outbox.load_pending_accounts()
            if remaining:
                self.outbox.remove_pending_emails({extract_account_key(a) or "" for a in remaining})
        with self._lock:
            self._last_error = ""
            self._state = "stopped"


class _QuietHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True

    def handle_error(self, request, client_address) -> None:
        exc = sys.exc_info()[1]
        if isinstance(exc, (BrokenPipeError, ConnectionResetError, ConnectionAbortedError)):
            return
        super().handle_error(request, client_address)


class WorkerCheckHandler(BaseHTTPRequestHandler):
    def _send_json(self, code: int, data: Dict[str, Any]) -> None:
        raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(raw)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
            pass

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
                    thread_count=int(body.get("thread_count", 10)),
                    timeout_seconds=int(body.get("timeout_seconds", 15)),
                    worker_service_urls=body.get("worker_service_urls"),
                    docker_manager_url=body.get("docker_manager_url"),
                    docker_manager_urls=body.get("docker_manager_urls"),
                    proxy_server_urls=body.get("proxy_server_urls"),
                    worker_id=str(body.get("worker_id", "")),
                    nord_username=str(body.get("nord_username", "")),
                    nord_password=str(body.get("nord_password", "")),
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
    httpd = _QuietHTTPServer(("0.0.0.0", port), WorkerCheckHandler)
    httpd.daemon_threads = True

    def _shutdown(signum, frame):
        logger.info("Nhan tin hieu shutdown (%s), dang thu hoach du lieu cuoi...", signum)
        if _SERVICE_INSTANCE:
            _SERVICE_INSTANCE.stop_task(shutdown_server=True)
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
            _SERVICE_INSTANCE.stop_task(shutdown_server=True)
        httpd.server_close()


if __name__ == "__main__":
    main()
