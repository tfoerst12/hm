"""
Module quan ly cau hinh cho ung dung Manager tren Windows.
Luu tru URL worker_check, URL worker_service, proxy va thiet lap he thong bang JSON.
"""

import json
import logging
import os
import sys
from typing import Any, Dict, List, Set

logger = logging.getLogger("ManagerConfig")

IS_FROZEN = getattr(sys, "frozen", False)
if IS_FROZEN:
    APP_ROOT = os.path.dirname(sys.executable)
    BUNDLE_ROOT = getattr(sys, "_MEIPASS", APP_ROOT)
else:
    APP_ROOT = os.path.dirname(os.path.abspath(__file__))
    BUNDLE_ROOT = os.path.dirname(APP_ROOT)

CONFIG_DIR = os.path.join(APP_ROOT, "config")
DATA_DIR = os.path.join(APP_ROOT, "data")
DEFAULT_OUTPUT_DIR = os.path.join(APP_ROOT, "output")

os.makedirs(CONFIG_DIR, exist_ok=True)
os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(DEFAULT_OUTPUT_DIR, exist_ok=True)

SETTINGS_FILE = os.path.join(CONFIG_DIR, "settings.json")
DOCKER_MANAGER_FILE = os.path.join(CONFIG_DIR, "docker_manager.json")
WORKERS_FILE = os.path.join(CONFIG_DIR, "workers.json")
WORKER_SERVICE_FILE = os.path.join(CONFIG_DIR, "worker_service.json")
PROXY_SERVERS_FILE = os.path.join(CONFIG_DIR, "proxy_servers.json")
PROXIES_FILE = os.path.join(CONFIG_DIR, "proxies.txt")

MICROSOFT_DOMAINS: Set[str] = {
    "hotmail.com",
    "hotmail.co.uk",
    "hotmail.fr",
    "hotmail.de",
    "hotmail.it",
    "hotmail.es",
    "outlook.com",
    "outlook.co.uk",
    "outlook.fr",
    "outlook.de",
    "live.com",
    "live.co.uk",
    "live.fr",
    "msn.com",
    "windowslive.com",
}

TARGET_MAIL_GROUPS: Set[str] = {
    "hotmail",
    "outlook",
    "yahoo",
    "gmail",
}

DEFAULT_SETTINGS: Dict[str, Any] = {
    "output_dir": DEFAULT_OUTPUT_DIR,
    "wake_interval_seconds": 15,
    "batch_size_per_worker": 500,
    "thread_count": 10,
    "timeout_seconds": 15,
    "use_proxy": True,
    "nord_username": "",
    "nord_password": "",
    "autostart": False,
}


def _load_json_url_list(target_path: str, bundle_rel_names: List[str], fallback: List[str]) -> List[str]:
    candidates = [target_path]
    for name in bundle_rel_names:
        candidates.append(os.path.join(BUNDLE_ROOT, "config", name))
        candidates.append(os.path.join(BUNDLE_ROOT, "manager", "config", name))
        candidates.append(os.path.join(os.path.dirname(os.path.abspath(__file__)), "config", name))

    for p in candidates:
        if os.path.exists(p):
            try:
                with open(p, "r", encoding="utf-8") as f:
                    data = json.load(f)
                    if isinstance(data, list):
                        clean = [str(u).strip().rstrip("/") for u in data if str(u).strip()]
                        if clean:
                            return clean
            except Exception as exc:
                logger.warning("Loi doc file %s: %s", p, exc)
    return list(fallback)


def load_docker_managers() -> List[str]:
    return _load_json_url_list(
        DOCKER_MANAGER_FILE,
        ["docker_manager.json"],
        ["https://docker-manager.onrender.com"],
    )


def save_docker_managers(urls: List[str]) -> None:
    clean = [str(u).strip().rstrip("/") for u in urls if str(u).strip()]
    os.makedirs(CONFIG_DIR, exist_ok=True)
    with open(DOCKER_MANAGER_FILE, "w", encoding="utf-8") as f:
        json.dump(clean, f, indent=2, ensure_ascii=False)


def load_workers() -> List[str]:
    return _load_json_url_list(
        WORKERS_FILE,
        ["workers.json"],
        ["https://checkhotmailv2.onrender.com"],
    )


def save_workers(urls: List[str]) -> None:
    clean = [str(u).strip().rstrip("/") for u in urls if str(u).strip()]
    os.makedirs(CONFIG_DIR, exist_ok=True)
    with open(WORKERS_FILE, "w", encoding="utf-8") as f:
        json.dump(clean, f, indent=2, ensure_ascii=False)


def load_worker_services() -> List[str]:
    return _load_json_url_list(
        WORKER_SERVICE_FILE,
        ["worker_service.json"],
        ["https://checkservice.onrender.com"],
    )


def save_worker_services(urls: List[str]) -> None:
    clean = [str(u).strip().rstrip("/") for u in urls if str(u).strip()]
    os.makedirs(CONFIG_DIR, exist_ok=True)
    with open(WORKER_SERVICE_FILE, "w", encoding="utf-8") as f:
        json.dump(clean, f, indent=2, ensure_ascii=False)


def _norm_proxy_server_dict(item: Any) -> Dict[str, Any]:
    if isinstance(item, dict):
        url = str(item.get("url", "") or "").strip().rstrip("/")
        mode = str(item.get("mode", "vpn") or "vpn").strip().lower()
        p_type = str(item.get("proxy_type", "static") or "static").strip().lower()
        m_proxies = [str(x).strip() for x in (item.get("manual_proxies") or []) if str(x).strip()]
        nu = str(item.get("nord_username", "") or "").strip()
        np = str(item.get("nord_password", "") or "").strip()
        return {
            "url": url,
            "mode": "manual" if mode == "manual" else "vpn",
            "proxy_type": "rotating" if p_type == "rotating" else "static",
            "manual_proxies": m_proxies,
            "nord_username": nu,
            "nord_password": np,
        }
    return {
        "url": str(item or "").strip().rstrip("/"),
        "mode": "vpn",
        "proxy_type": "static",
        "manual_proxies": [],
        "nord_username": "",
        "nord_password": "",
    }


def load_proxy_server_configs() -> List[Dict[str, Any]]:
    """Doc danh sach proxy server kem co che VPN hoac proxy ngoai rieng cho tung server."""
    candidates = [
        PROXY_SERVERS_FILE,
        os.path.join(BUNDLE_ROOT, "config", "proxy_servers.json"),
        os.path.join(BUNDLE_ROOT, "manager", "config", "proxy_servers.json"),
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "config", "proxy_servers.json"),
    ]
    for p in candidates:
        if not os.path.exists(p):
            continue
        try:
            with open(p, "r", encoding="utf-8") as f:
                data = json.load(f)
            if not isinstance(data, list):
                continue
            out: List[Dict[str, Any]] = []
            seen: Set[str] = set()
            for item in data:
                norm = _norm_proxy_server_dict(item)
                if norm["url"] and norm["url"] not in seen:
                    seen.add(norm["url"])
                    out.append(norm)
            return out
        except Exception as exc:
            logger.warning("Loi doc file %s: %s", p, exc)
    return []


def load_proxy_servers() -> List[str]:
    return [item["url"] for item in load_proxy_server_configs() if item.get("url")]


def save_proxy_servers(items: List[Any]) -> None:
    clean: List[Dict[str, Any]] = []
    seen: Set[str] = set()
    for item in items or []:
        norm = _norm_proxy_server_dict(item)
        if norm["url"] and norm["url"] not in seen:
            seen.add(norm["url"])
            clean.append(norm)
    os.makedirs(CONFIG_DIR, exist_ok=True)
    with open(PROXY_SERVERS_FILE, "w", encoding="utf-8") as f:
        json.dump(clean, f, indent=2, ensure_ascii=False)


def load_proxies() -> List[str]:
    if not os.path.exists(PROXIES_FILE):
        return []
    try:
        with open(PROXIES_FILE, "r", encoding="utf-8", errors="replace") as f:
            return [ln.strip() for ln in f if ln.strip() and not ln.strip().startswith("#")]
    except Exception:
        return []


def save_proxies(proxies: List[str]) -> None:
    clean = [str(p).strip() for p in proxies if str(p).strip()]
    os.makedirs(CONFIG_DIR, exist_ok=True)
    with open(PROXIES_FILE, "w", encoding="utf-8") as f:
        if clean:
            f.write("\n".join(clean) + "\n")


def load_settings() -> Dict[str, Any]:
    cfg = dict(DEFAULT_SETTINGS)
    if os.path.exists(SETTINGS_FILE):
        try:
            with open(SETTINGS_FILE, "r", encoding="utf-8") as f:
                saved = json.load(f)
                if isinstance(saved, dict):
                    cfg.update(saved)
        except Exception as exc:
            logger.warning("Loi doc settings.json: %s", exc)
    cfg["docker_managers"] = load_docker_managers()
    cfg["workers"] = load_workers()
    cfg["worker_services"] = load_worker_services()
    cfg["proxy_servers"] = load_proxy_servers()
    cfg["proxies"] = load_proxies()
    return cfg


def save_settings(new_cfg: Dict[str, Any]) -> None:
    os.makedirs(CONFIG_DIR, exist_ok=True)
    if "docker_managers" in new_cfg:
        save_docker_managers(new_cfg["docker_managers"])
    if "workers" in new_cfg:
        save_workers(new_cfg["workers"])
    if "worker_services" in new_cfg:
        save_worker_services(new_cfg["worker_services"])
    if "proxy_servers" in new_cfg:
        save_proxy_servers(new_cfg["proxy_servers"])
    if "proxies" in new_cfg:
        save_proxies(new_cfg["proxies"])

    persist = {
        k: v for k, v in new_cfg.items()
        if k not in ("docker_managers", "workers", "worker_services", "proxy_servers", "proxies")
    }
    with open(SETTINGS_FILE, "w", encoding="utf-8") as f:
        json.dump(persist, f, indent=2, ensure_ascii=False)
