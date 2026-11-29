"""
Entry point Docker Proxy Server:
- Quan ly co dinh 50 cong proxy NordVPN US (8001..8050), giu nguyen trong 10 phut (600s) roi moi doi sang 50 IP moi.
- Cap lan luot proxy qua POST /lease_proxies cho nhieu worker_check.
- Nhan tin hieu tra slot qua POST /release_proxy, giu nguyen IP trong chu ky 10 phut.
"""

from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import os
import signal
import sys
import threading
import time
from typing import Any, Dict, Optional

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from manual_pool import ManualProxyPool
from nord_pool import NordProxyPool
from proxy_server import LocalPortCluster

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [%(levelname)s] [%(name)s]: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("DockerProxyMain")

CONFIG_FILE = os.path.join(BASE_DIR, "config", "vpn_config.json")
DATA_DIR = os.path.join(BASE_DIR, "data")

_POOL: Optional[NordProxyPool] = None
_MANUAL_POOL: Optional[ManualProxyPool] = None
_CLUSTER: Optional[LocalPortCluster] = None
_START_TIME = time.time()


def _active_mode() -> str:
    if _MANUAL_POOL is not None and _MANUAL_POOL.mode == "manual":
        return "manual"
    return "vpn"


class _QuietHTTPServer(ThreadingHTTPServer):
    """HTTP server bo qua BrokenPipeError/ConnectionResetError khi client ngat ket noi som."""

    def handle_error(self, request: Any, client_address: Any) -> None:
        _, exc, _ = sys.exc_info()
        if isinstance(exc, (BrokenPipeError, ConnectionResetError, TimeoutError, OSError)):
            return
        super().handle_error(request, client_address)


class DockerProxyHandler(BaseHTTPRequestHandler):
    def _send_json(self, code: int, data: Dict[str, Any]) -> None:
        raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(raw)
        except (BrokenPipeError, ConnectionResetError, TimeoutError, OSError):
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
        pool = _POOL
        path = self.path.split("?")[0].rstrip("/")
        if path in ("", "/health", "/status"):
            if pool is None:
                self._send_json(HTTPStatus.OK, {"status": "booting"})
                return
            st = _MANUAL_POOL.get_status() if _active_mode() == "manual" and _MANUAL_POOL is not None else pool.get_status()
            st.setdefault("mode", _active_mode())
            st["uptime_seconds"] = round(time.time() - _START_TIME, 2)
            self._send_json(HTTPStatus.OK, st)
        elif path == "/proxies":
            if _active_mode() == "manual" and _MANUAL_POOL is not None:
                self._send_json(HTTPStatus.OK, {
                    "mode": "manual",
                    "proxy_type": _MANUAL_POOL.proxy_type,
                    "count": len(_MANUAL_POOL.proxies),
                    "proxies": list(_MANUAL_POOL.proxies),
                })
                return
            if pool is None:
                self._send_json(HTTPStatus.OK, {"slots": []})
                return
            slots = pool.get_all_slots()
            host = str(self.headers.get("Host", "") or "127.0.0.1").split(":")[0]
            proxy_lines = [f"http://{host}:{s['local_port']}" for s in slots]
            self._send_json(HTTPStatus.OK, {"count": len(slots), "proxies": proxy_lines, "slots": slots})
        else:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

    def do_POST(self) -> None:
        pool = _POOL
        if pool is None:
            self._send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "Pool not ready"})
            return
        path = self.path.split("?")[0].rstrip("/")
        body = self._read_json()

        if path in ("/config/nord", "/config/proxy"):
            mode = str(body.get("mode", "") or "").strip().lower()
            u = str(body.get("nord_username", "") or "").strip()
            p = str(body.get("nord_password", "") or "").strip()
            p_type = str(body.get("proxy_type", body.get("manual_proxy_type", "static")) or "static").strip().lower()
            m_proxies = body.get("manual_proxies")

            if mode in ("vpn", "manual") and _MANUAL_POOL is not None:
                _MANUAL_POOL.set_config(
                    mode=mode,
                    proxy_type=p_type,
                    manual_proxies=m_proxies if isinstance(m_proxies, list) else None,
                )
            elif isinstance(m_proxies, list) and _MANUAL_POOL is not None:
                _MANUAL_POOL.set_proxies(p_type, m_proxies, mode="manual")

            if u and p:
                pool.set_nord_credentials(u, p)
                if _CLUSTER is not None:
                    for s in pool.get_all_slots():
                        _CLUSTER.on_slot_updated(s["slot_id"], s)
            self._send_json(
                HTTPStatus.OK,
                {
                    "success": True,
                    "mode": _active_mode(),
                    "has_credentials": bool(u and p) or (_active_mode() == "manual" and bool(_MANUAL_POOL and _MANUAL_POOL.proxies)),
                },
            )
        elif path == "/lease_proxies":
            count = int(body.get("count", 3) or 3)
            worker_id = str(body.get("worker_id", "") or "").strip()
            if _active_mode() == "manual" and _MANUAL_POOL is not None:
                leased = _MANUAL_POOL.lease_proxies(count=count, worker_id=worker_id)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "success": True,
                        "mode": "manual",
                        "proxy_type": _MANUAL_POOL.proxy_type,
                        "proxies": leased,
                    },
                )
                return
            u, p = pool.get_credentials()
            if not (u and p):
                req_u = str(body.get("nord_username", "") or "").strip()
                req_p = str(body.get("nord_password", "") or "").strip()
                if req_u and req_p:
                    pool.set_nord_credentials(req_u, req_p)
                    u, p = pool.get_credentials()
            leased = pool.lease_proxies(count=count, worker_id=worker_id)
            public_host = os.environ.get("PUBLIC_PROXY_HOST", "").strip()
            usable_leased = []
            for item in leased:
                if u and p and item.get("proxy_hostname"):
                    item["proxy_url"] = f"https://{u}:{p}@{item['proxy_hostname']}:{item['proxy_port']}"
                    usable_leased.append(item)
                elif public_host and item.get("local_port"):
                    item["proxy_url"] = f"http://{public_host}:{item['local_port']}"
                    usable_leased.append(item)
            self._send_json(
                HTTPStatus.OK,
                {
                    "success": True,
                    "mode": "vpn",
                    "proxies": usable_leased,
                    "nord_username": u,
                    "nord_password": p,
                    "error": "" if usable_leased else ("missing_nord_credentials" if not (u and p) else pool.last_error),
                },
            )
        elif path in ("/release_proxy", "/mark_used"):
            raw_ids = body.get("slot_ids")
            if raw_ids is None and body.get("slot_id") is not None:
                raw_ids = [body.get("slot_id")]
            slot_ids = list(raw_ids or [])
            rotate = bool(body.get("rotate", True))
            bad = bool(body.get("bad", False))
            if _active_mode() == "manual" and _MANUAL_POOL is not None:
                res = _MANUAL_POOL.release_proxies(slot_ids=slot_ids, rotate=rotate)
            else:
                res = pool.release_proxies(slot_ids=slot_ids, rotate=rotate, bad=bad)
            self._send_json(HTTPStatus.OK, {"success": True, **res})
        else:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

    def log_message(self, fmt: str, *args: Any) -> None:
        pass


def main() -> None:
    global _POOL, _MANUAL_POOL, _CLUSTER
    _POOL = NordProxyPool(config_path=CONFIG_FILE, data_dir=DATA_DIR)
    _MANUAL_POOL = ManualProxyPool(
        data_dir=DATA_DIR,
        proxy_type=str(_POOL.cfg.get("manual_proxy_type", "static") or "static"),
        proxies=_POOL.cfg.get("manual_proxies") if isinstance(_POOL.cfg.get("manual_proxies"), list) else None,
    )
    if str(_POOL.cfg.get("mode", "vpn") or "vpn").lower() == "manual" and _MANUAL_POOL.mode != "manual":
        _MANUAL_POOL.mode = "manual"
    if bool(_POOL.cfg.get("expose_local_ports", True)):
        _CLUSTER = LocalPortCluster(_POOL, listen_host=str(_POOL.cfg.get("listen_host", "0.0.0.0")))
        _CLUSTER.start()

    port = int(os.environ.get("PORT", 8080))
    httpd = _QuietHTTPServer(("0.0.0.0", port), DockerProxyHandler)
    httpd.daemon_threads = True

    def _shutdown(signum, frame) -> None:
        logger.info("Nhan tin hieu tat (%s), dang dong DockerProxy...", signum)
        if _CLUSTER is not None:
            _CLUSTER.stop()
        if _POOL is not None:
            _POOL.stop()
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    try:
        signal.signal(signal.SIGTERM, _shutdown)
        signal.signal(signal.SIGINT, _shutdown)
    except Exception:
        pass

    logger.info("DockerProxy Server khoi dong tai cong %d (slots=%d)", port, _POOL.slot_count)
    try:
        httpd.serve_forever()
    finally:
        if _CLUSTER is not None:
            _CLUSTER.stop()
        if _POOL is not None:
            _POOL.stop()
        httpd.server_close()


if __name__ == "__main__":
    main()
