"""
Entry point Docker worker_service:
- Nhan tai khoan OK + token tu worker_check qua /submit_tokens.
- Dung token goi Microsoft Graph API doc mail va phan loai 26 dich vu.
- Ghi ngay ket qua ra outbox_classified.jsonl de khong mat khi docker sleep.
- Tra ket qua da phan loai ve cho manager qua /pull_results va xoa ngay khi nhan /ack_results.
"""

from __future__ import annotations
import gc
import json
import logging
import os
import queue
import signal
import sys
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Optional, Set

import requests

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from config import MAX_WORKERS
from outbox import WorkerServiceStore, extract_email_from_row
from service_detector import ServiceDetector

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [%(levelname)s] [%(name)s]: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("WorkerServiceMain")

DATA_DIR = os.path.join(BASE_DIR, "data")
DM_URLS_FILE = os.path.join(DATA_DIR, "docker_manager_urls.json")

_DAEMON: Optional["WorkerServiceDaemon"] = None


def _load_docker_manager_urls() -> List[str]:
    urls: List[str] = []
    env_url = os.environ.get("DOCKER_MANAGER_URL", "").strip()
    if env_url:
        for u in env_url.split(","):
            clean = u.strip().rstrip("/")
            if clean and clean not in urls:
                urls.append(clean)
    if os.path.exists(DM_URLS_FILE):
        try:
            with open(DM_URLS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, list):
                    for u in data:
                        clean = str(u or "").strip().rstrip("/")
                        if clean and clean not in urls:
                            urls.append(clean)
        except Exception:
            pass
    return urls


class WorkerServiceDaemon:
    def __init__(self):
        self.store = WorkerServiceStore(DATA_DIR)
        self.detector = ServiceDetector()
        self.stop_event = threading.Event()
        self._push_event = threading.Event()
        self._push_lock = threading.Lock()
        self.task_queue: queue.Queue = queue.Queue()
        self.active_workers = 0
        self._lock = threading.Lock()
        self._start_time = time.time()
        self.docker_manager_urls: List[str] = _load_docker_manager_urls()

        # Phuc hoi cac token con dang do truoc khi sleep/restart
        unfinished = self.store.load_unfinished_tokens()
        for row in unfinished:
            self.task_queue.put(row)
        if unfinished:
            logger.info("Da phuc hoi %d token chua quet xong vao hang doi", len(unfinished))

        for i in range(MAX_WORKERS):
            t = threading.Thread(target=self._worker_loop, daemon=True, name=f"ServiceWorker-{i+1}")
            t.start()
        threading.Thread(target=self._realtime_pusher_loop, daemon=True, name="RealtimePusher").start()

    def set_docker_manager_urls(self, urls: List[str]) -> None:
        clean = [str(u or "").strip().rstrip("/") for u in urls if str(u or "").strip()]
        if not clean:
            return
        with self._lock:
            changed = False
            for u in clean:
                if u not in self.docker_manager_urls:
                    self.docker_manager_urls.append(u)
                    changed = True
            if changed:
                try:
                    os.makedirs(DATA_DIR, exist_ok=True)
                    with open(DM_URLS_FILE, "w", encoding="utf-8") as f:
                        json.dump(self.docker_manager_urls, f, ensure_ascii=False)
                except Exception:
                    pass

    def submit_tokens(self, items: List[Any], docker_manager_urls: Optional[List[str]] = None) -> int:
        if docker_manager_urls:
            self.set_docker_manager_urls(docker_manager_urls)
        normalized: List[Dict[str, Any]] = []
        for it in items:
            if isinstance(it, dict):
                normalized.append(it)
            elif isinstance(it, str):
                try:
                    obj = json.loads(it)
                    if isinstance(obj, dict):
                        normalized.append(obj)
                except Exception:
                    normalized.append({"account": it})

        accepted = self.store.add_pending_tokens(normalized)
        for row in accepted:
            self.task_queue.put(row)
        if accepted:
            logger.info("Da tiep nhan %d token moi vao hang doi phan loai dich vu", len(accepted))
        return len(accepted)

    def _worker_loop(self) -> None:
        processed_since_gc = 0
        while not self.stop_event.is_set():
            try:
                row = self.task_queue.get(timeout=1.0)
            except queue.Empty:
                continue

            with self._lock:
                self.active_workers += 1
            try:
                self._process_one(row)
                del row
                processed_since_gc += 1
                if processed_since_gc >= 10:
                    processed_since_gc = 0
                    gc.collect()
            except Exception as exc:
                logger.error("Loi xu ly token: %s", exc)
            finally:
                with self._lock:
                    self.active_workers = max(0, self.active_workers - 1)
                self.task_queue.task_done()

    def _process_one(self, row: Dict[str, Any]) -> None:
        account_str = str(row.get("account", "")).strip()
        email = extract_email_from_row(row)
        if not email:
            return

        matched_services: List[str] = []
        access_token = str(row.get("access_token", "")).strip()
        refresh_token = str(row.get("refresh_token", "")).strip()

        if access_token or refresh_token:
            try:
                detected = self.detector.detect_services(row)
                matched_services = sorted(list(detected))
            except Exception as exc:
                logger.warning("Loi quet Graph API cho %s: %s", email, exc)

        record = self.store.mark_classified(
            email=email,
            account=account_str or email,
            services=matched_services,
            token_data=row,
        )
        logger.info("Phan loai xong %s -> %s", email, matched_services if matched_services else ["Khong co dich vu"])
        if record is not None:
            # Ghi file xong gui realtime ngay sang docker_manager, that bai thi luong du phong gui lai
            if not self._push_records_to_docker_manager([record], timeout=5.0):
                self._push_event.set()

    def _push_records_to_docker_manager(self, records: List[Dict[str, Any]], timeout: float = 10.0) -> bool:
        if not records:
            return True
        with self._lock:
            urls = list(self.docker_manager_urls)
        if not urls:
            return False
        with self._push_lock:
            for dm_url in urls:
                try:
                    resp = requests.post(
                        f"{dm_url}/push_results",
                        json={"result_type": "classified", "items": records},
                        timeout=timeout,
                    )
                    if resp.status_code == 200:
                        data = resp.json()
                        ack_ids: Set[str] = {str(x) for x in data.get("ack_ids", []) if x}
                        if not ack_ids:
                            ack_ids = {str(r.get("id")) for r in records if r.get("id")}
                        self.store.ack_classified(ack_ids)
                        logger.info("Da gui realtime %d ket qua phan loai toi %s", len(ack_ids), dm_url)
                        return True
                except Exception as exc:
                    logger.debug("Loi push realtime toi docker_manager %s: %s", dm_url, exc)
        return False

    def _realtime_pusher_loop(self) -> None:
        """Day bu cac ket qua con trong outbox neu lan push ngay truoc do bi gian doan."""
        while not self.stop_event.is_set():
            self._push_event.wait(timeout=3.0)
            self._push_event.clear()
            if self.stop_event.is_set():
                break
            try:
                pending = self.store.pull_classified(limit=100)
                if pending and self.docker_manager_urls:
                    self._push_records_to_docker_manager(pending, timeout=12.0)
            except Exception as exc:
                logger.debug("Loi realtime_pusher_loop: %s", exc)

    def get_status(self) -> Dict[str, Any]:
        counts = self.store.counts()
        is_busy = self.active_workers > 0 or not self.task_queue.empty()
        return {
            "status": "online",
            "state": "running" if is_busy else "idle",
            "is_running": is_busy,
            "uptime_seconds": round(time.time() - self._start_time, 2),
            "active_workers": self.active_workers,
            "queue_size": self.task_queue.qsize(),
            "outbox": counts,
        }

    def stop(self) -> None:
        self.stop_event.set()


class WorkerServiceHandler(BaseHTTPRequestHandler):
    def _send_json(self, code: int, data: Dict[str, Any]) -> None:
        raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(raw)

    def _read_json(self) -> Any:
        try:
            length = int(self.headers.get("Content-Length", 0))
            if length <= 0:
                return {}
            return json.loads(self.rfile.read(length).decode("utf-8"))
        except Exception:
            return {}

    def do_GET(self) -> None:
        daemon = _DAEMON
        path = self.path.split("?")[0].rstrip("/")
        if path in ("", "/health", "/status"):
            self._send_json(HTTPStatus.OK, daemon.get_status() if daemon else {"status": "booting"})
        elif path == "/pull_results":
            items = daemon.store.pull_classified(limit=500) if daemon else []
            self._send_json(HTTPStatus.OK, {"success": True, "items": items})
        else:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

    def do_POST(self) -> None:
        daemon = _DAEMON
        if daemon is None:
            self._send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "Server not ready"})
            return
        path = self.path.split("?")[0].rstrip("/")
        body = self._read_json()

        if path in ("/submit_tokens", "/check_services", "/tokens"):
            items = body.get("tokens", body.get("accounts", [])) if isinstance(body, dict) else (body if isinstance(body, list) else [])
            dm_urls: List[str] = []
            if isinstance(body, dict):
                if body.get("docker_manager_url"):
                    dm_urls.append(str(body.get("docker_manager_url")))
                if isinstance(body.get("docker_manager_urls"), list):
                    dm_urls.extend([str(x) for x in body.get("docker_manager_urls") if x])
            queued = daemon.submit_tokens(items, docker_manager_urls=dm_urls or None)
            self._send_json(HTTPStatus.OK, {
                "success": True,
                "received": len(items),
                "queued": queued,
                "queue_size": daemon.task_queue.qsize(),
            })
        elif path == "/ack_results":
            ids = {str(x) for x in (body.get("ids", []) if isinstance(body, dict) else []) if x}
            removed = daemon.store.ack_classified(ids)
            self._send_json(HTTPStatus.OK, {"success": True, "removed": removed})
        else:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

    def log_message(self, fmt: str, *args: Any) -> None:
        pass


def main() -> None:
    global _DAEMON
    _DAEMON = WorkerServiceDaemon()
    port = int(os.environ.get("PORT", 8080))
    httpd = ThreadingHTTPServer(("0.0.0.0", port), WorkerServiceHandler)
    httpd.daemon_threads = True

    def _shutdown(signum, frame):
        logger.info("Nhan tin hieu shutdown (%s), dang dong worker_service...", signum)
        if _DAEMON:
            _DAEMON.stop()
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    try:
        signal.signal(signal.SIGTERM, _shutdown)
        signal.signal(signal.SIGINT, _shutdown)
    except Exception:
        pass

    logger.info("WorkerService Server da khoi dong tai cong %d", port)
    try:
        httpd.serve_forever()
    finally:
        if _DAEMON:
            _DAEMON.stop()
        httpd.server_close()


if __name__ == "__main__":
    main()
