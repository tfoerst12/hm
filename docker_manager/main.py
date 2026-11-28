"""
Entry point Docker Manager:
- Nhan tai khoan tu Windows app qua POST /submit_accounts.
- Dieu phoi chia deu cho nhieu worker_check va worker_service.
- Tra ket qua da tong hop & phan loai ve Windows app qua GET /pull_results + POST /ack_results.
- Khi co viec: danh thuc worker lien tuc (15s/lan). Khi nghi: kiem tra status moi 5 phut.
"""

from __future__ import annotations
import gc
import json
import logging
import os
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

from dashboard import DASHBOARD_HTML
from orchestrator import DockerManagerOrchestrator

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [%(levelname)s] [%(name)s]: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("DockerManagerMain")

CONFIG_DIR = os.path.join(BASE_DIR, "config")
DATA_DIR = os.path.join(BASE_DIR, "data")
WORKERS_FILE = os.path.join(CONFIG_DIR, "workers.json")
SERVICES_FILE = os.path.join(CONFIG_DIR, "worker_service.json")
NORD_FILE = os.path.join(CONFIG_DIR, "nord.json")

_ORCH: Optional[DockerManagerOrchestrator] = None
_STOP_EVENT = threading.Event()


def _load_nord_config() -> Dict[str, str]:
    user = os.environ.get("NORD_USERNAME", "").strip()
    pwd = os.environ.get("NORD_PASSWORD", "").strip()
    if os.path.exists(NORD_FILE):
        try:
            with open(NORD_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    user = str(data.get("nord_username", "") or user).strip()
                    pwd = str(data.get("nord_password", "") or pwd).strip()
        except Exception:
            pass
    return {"nord_username": user, "nord_password": pwd}


def _save_nord_config(username: str, password: str) -> None:
    os.makedirs(CONFIG_DIR, exist_ok=True)
    with open(NORD_FILE, "w", encoding="utf-8") as f:
        json.dump(
            {"nord_username": str(username or "").strip(), "nord_password": str(password or "").strip()},
            f,
            indent=2,
            ensure_ascii=False,
        )


def _load_json_list(path: str) -> List[str]:
    if not os.path.exists(path):
        return []
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
            return [str(u).strip() for u in data if str(u).strip()] if isinstance(data, list) else []
    except Exception:
        return []


def _save_json_list(path: str, urls: List[str]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump([str(u).strip() for u in urls if str(u).strip()], f, indent=2, ensure_ascii=False)


class DockerManagerHandler(BaseHTTPRequestHandler):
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

    def _send_html(self, html_text: str) -> None:
        raw = html_text.encode("utf-8")
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:
        orch = _ORCH
        path = self.path.split("?")[0].rstrip("/")
        if path == "":
            self._send_html(DASHBOARD_HTML)
        elif path in ("/health", "/status"):
            self._send_json(HTTPStatus.OK, orch.get_summary() if orch else {"status": "booting"})
        elif path == "/pull_results":
            items = orch.ledger.pull_client_results(limit=500) if orch else []
            self._send_json(HTTPStatus.OK, {"success": True, "items": items})
        elif path == "/config/urls":
            self._send_json(HTTPStatus.OK, {
                "workers": _load_json_list(WORKERS_FILE),
                "worker_services": _load_json_list(SERVICES_FILE),
            })
        elif path == "/config/nord":
            self._send_json(HTTPStatus.OK, {
                "nord_username": orch.nord_username if orch else "",
                "has_password": bool(orch and orch.nord_password),
            })
        else:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

    def do_POST(self) -> None:
        orch = _ORCH
        if orch is None:
            self._send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "Server not ready"})
            return
        host = str(self.headers.get("Host", "") or "").strip()
        if host:
            proto = str(self.headers.get("X-Forwarded-Proto", "") or "").strip()
            if not proto:
                proto = "http" if host.startswith("127.0.0.1") or host.startswith("localhost") else "https"
            orch.set_public_url(f"{proto}://{host}")
        path = self.path.split("?")[0].rstrip("/")
        body = self._read_json()

        if path == "/submit_accounts":
            accounts = body.get("accounts", [])
            n_user = body.get("nord_username")
            n_pass = body.get("nord_password")
            if n_user is not None or n_pass is not None:
                _save_nord_config(
                    n_user if n_user is not None else orch.nord_username,
                    n_pass if n_pass is not None else orch.nord_password,
                )
            added = orch.submit_from_client(
                accounts=accounts,
                proxies=body.get("proxies"),
                use_proxy=body.get("use_proxy"),
                thread_count=body.get("thread_count"),
                batch_size=body.get("batch_size"),
                nord_username=n_user,
                nord_password=n_pass,
            )
            self._send_json(HTTPStatus.OK, {"success": True, "queued": added, "stats": orch.ledger.get_stats()})
        elif path == "/config/nord":
            n_user = str(body.get("nord_username", "")).strip()
            n_pass = str(body.get("nord_password", "")).strip()
            _save_nord_config(n_user, n_pass)
            orch.set_nord_credentials(n_user, n_pass)
            self._send_json(HTTPStatus.OK, {"success": True})
        elif path == "/push_results":
            # Nhan ket qua realtime tu worker_check / worker_service va ghi ngay xuong file
            result_type = str(body.get("result_type", "classified")).strip() or "classified"
            items = body.get("items", [])
            if not isinstance(items, list):
                items = []
            ack_ids = orch.ledger.record_worker_results(items, result_type)
            self._send_json(HTTPStatus.OK, {"success": True, "ack_ids": ack_ids, "saved": len(ack_ids)})
        elif path == "/ack_results":
            ids = {str(x) for x in body.get("ids", []) if x}
            removed = orch.ledger.ack_client_results(ids)
            self._send_json(HTTPStatus.OK, {"success": True, "removed": removed})
        elif path == "/config/urls":
            w_urls = body.get("workers", [])
            s_urls = body.get("worker_services", [])
            if isinstance(w_urls, list) and w_urls:
                _save_json_list(WORKERS_FILE, w_urls)
                orch.set_workers(w_urls)
            if isinstance(s_urls, list):
                _save_json_list(SERVICES_FILE, s_urls)
                orch.set_service_urls(s_urls)
            self._send_json(HTTPStatus.OK, {"success": True})
        elif path == "/refresh_status":
            orch.refresh_all_statuses(timeout=12.0)
            self._send_json(HTTPStatus.OK, orch.get_summary())
        else:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

    def log_message(self, fmt: str, *args: Any) -> None:
        pass


def _orchestrator_loop() -> None:
    last_status_check = 0.0
    while not _STOP_EVENT.is_set():
        try:
            if _ORCH is not None:
                if _ORCH.ledger.has_active_work():
                    _ORCH.run_cycle()
                    last_status_check = time.time()
                    gc.collect()
                    _STOP_EVENT.wait(15.0)
                    continue
                if (time.time() - last_status_check) >= 300.0:
                    _ORCH.refresh_all_statuses(timeout=12.0)
                    last_status_check = time.time()
                    gc.collect()
        except Exception as exc:
            logger.error("Loi vong lap DockerManager: %s", exc)
        _STOP_EVENT.wait(5.0)


def main() -> None:
    global _ORCH
    _ORCH = DockerManagerOrchestrator(
        worker_urls=_load_json_list(WORKERS_FILE),
        service_urls=_load_json_list(SERVICES_FILE),
        data_dir=DATA_DIR,
    )
    nord_cfg = _load_nord_config()
    if nord_cfg.get("nord_username") or nord_cfg.get("nord_password"):
        _ORCH.set_nord_credentials(nord_cfg["nord_username"], nord_cfg["nord_password"])
    threading.Thread(target=_orchestrator_loop, daemon=True).start()

    port = int(os.environ.get("PORT", 8080))
    httpd = ThreadingHTTPServer(("0.0.0.0", port), DockerManagerHandler)
    httpd.daemon_threads = True

    def _shutdown(signum, frame):
        _STOP_EVENT.set()
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    try:
        signal.signal(signal.SIGTERM, _shutdown)
        signal.signal(signal.SIGINT, _shutdown)
    except Exception:
        pass

    logger.info("Docker Manager da khoi dong tai cong %d", port)
    try:
        httpd.serve_forever()
    finally:
        _STOP_EVENT.set()
        httpd.server_close()


if __name__ == "__main__":
    main()
