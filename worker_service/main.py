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
from typing import Any, Dict, List, Optional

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

_DAEMON: Optional["WorkerServiceDaemon"] = None


class WorkerServiceDaemon:
    def __init__(self):
        self.store = WorkerServiceStore(DATA_DIR)
        self.detector = ServiceDetector()
        self.stop_event = threading.Event()
        self.task_queue: queue.Queue = queue.Queue()
        self.active_workers = 0
        self._lock = threading.Lock()
        self._start_time = time.time()

        # Phuc hoi cac token con dang do truoc khi sleep/restart
        unfinished = self.store.load_unfinished_tokens()
        for row in unfinished:
            self.task_queue.put(row)
        if unfinished:
            logger.info("Da phuc hoi %d token chua quet xong vao hang doi", len(unfinished))

        for i in range(MAX_WORKERS):
            t = threading.Thread(target=self._worker_loop, daemon=True, name=f"ServiceWorker-{i+1}")
            t.start()

    def submit_tokens(self, items: List[Any]) -> int:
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

        self.store.mark_classified(
            email=email,
            account=account_str or email,
            services=matched_services,
            token_data=row,
        )
        logger.info("Phan loai xong %s -> %s", email, matched_services if matched_services else ["Khong co dich vu"])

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
            queued = daemon.submit_tokens(items)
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
