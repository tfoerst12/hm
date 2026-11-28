import concurrent.futures
import importlib.util
import random
import socket
import threading
import time

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


_PROXY_STATUS_LOCK = threading.Lock()
_PROXY_FILE_LOCK = threading.Lock()
_PROXY_STATUS_CACHE: dict[str, tuple[bool, float]] = {}
_GOOD_PROXY_CACHE: dict[tuple[str, ...], tuple[str, float]] = {}
_PROXY_URL_CACHE: dict[str, tuple[str, float]] = {}
_GOOD_PROXY_TTL_SECONDS = 45.0
_BAD_PROXY_TTL_SECONDS = 8.0
_PROXY_URL_TTL_SECONDS = 300.0
_CHECK_ENDPOINTS = (
    "https://api64.ipify.org?format=json",
    "https://api.myip.com",
    "http://api.ipify.org?format=json",
)


def normalize_proxy_url(proxy: str | None, default_scheme: str = "http") -> str:
    text = str(proxy or "").strip()
    if not text:
        return ""

    scheme = str(default_scheme or "http").strip() or "http"
    body = text
    if "://" in text:
        maybe_scheme, maybe_body = text.split("://", 1)
        maybe_scheme = maybe_scheme.strip()
        if maybe_scheme:
            scheme = maybe_scheme
        body = maybe_body.strip()

    if "@" in body:
        left, right = body.rsplit("@", 1)
        left_host_port = _parse_host_port(left)
        right_host_port = _parse_host_port(right)
        if left_host_port and not right_host_port:
            body = f"{right.strip()}@{left.strip()}"
        else:
            body = f"{left.strip()}@{right.strip()}"
    else:
        # Xu ly dinh dang ip:port:user:pass -> user:pass@ip:port
        parts = [p.strip() for p in body.split(":") if p.strip()]
        if len(parts) == 4:
            body = f"{parts[2]}:{parts[3]}@{parts[0]}:{parts[1]}"

    return f"{scheme}://{body}"


def has_explicit_proxy_scheme(proxy: str | None) -> bool:
    return "://" in str(proxy or "").strip()


def filter_scheme_only_proxies(proxies: list[str] | tuple[str, ...] | None) -> list[str]:
    return [
        str(item or "").strip()
        for item in (proxies or [])
        if str(item or "").strip() and has_explicit_proxy_scheme(item)
    ]


def _mask_proxy_text(proxy: str | None) -> str:
    text = str(proxy or "").strip()
    if not text:
        return "<empty>"
    if "@" not in text:
        return text
    left, right = text.rsplit("@", 1)
    if ":" not in left:
        return f"***@{right}"
    user, _sep, _password = left.partition(":")
    user = user or "***"
    return f"{user}:***@{right}"


def build_requests_proxies_with_error(
    proxy: str | None,
    default_scheme: str = "http",
) -> tuple[dict[str, str] | None, str | None]:
    try:
        proxy_url = resolve_proxy_url(proxy, default_scheme=default_scheme)
        if not proxy_url:
            return None, None
        ensure_requests_proxy_dependencies(proxy_url)
        return {"http": proxy_url, "https": proxy_url}, None
    except Exception as exc:
        return None, f"PROXY_CONFIG_ERROR: {_mask_proxy_text(proxy)} | {exc}"


def build_requests_proxies(proxy: str | None, default_scheme: str = "http") -> dict[str, str] | None:
    proxies, error = build_requests_proxies_with_error(proxy, default_scheme=default_scheme)
    if error:
        raise RuntimeError(error)
    return proxies


def configure_requests_session(
    session: requests.Session,
    *,
    retries: int = 1,
    pool_connections: int = 100,
    pool_maxsize: int = 100,
):
    session.trust_env = False
    # Khong tu dong retry HTTP 429 tren cung 1 IP de tranh bi Microsoft khoa nang hon; nhuong cho tang retry doi proxy IP moi
    retry = Retry(
        total=max(0, int(retries)),
        connect=max(0, int(retries)),
        read=max(0, int(retries)),
        backoff_factor=0.2,
        status_forcelist=(500, 502, 503, 504),
        allowed_methods=frozenset({"GET", "POST"}),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(
        max_retries=retry,
        pool_connections=max(1, int(pool_connections)),
        pool_maxsize=max(1, int(pool_maxsize)),
    )
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


def ensure_requests_proxy_dependencies(proxy_url: str | None):
    text = str(proxy_url or "").strip().lower()
    if not text.startswith(("socks4://", "socks4a://", "socks5://", "socks5h://")):
        return
    if importlib.util.find_spec("socks") is not None:
        return
    raise RuntimeError(
        "Proxy SOCKS chua duoc cai dependency. Can cai `PySocks` hoac `requests[socks]`."
    )


def pick_reachable_proxy(
    proxies: list[str] | tuple[str, ...] | None,
    *,
    shuffle: bool = True,
    probe_timeout_seconds: float | None = None,
    proxy_file: str | None = None,
) -> str | None:
    _ = proxy_file
    items = []
    seen: set[str] = set()
    for item in proxies or []:
        text = str(item or "").strip()
        if not text or text in seen:
            continue
        seen.add(text)
        items.append(text)
    if not items:
        return None

    signature = tuple(sorted(items))
    cached_good = _get_cached_good_proxy(signature)
    cached_status = _get_cached_proxy_status(cached_good) if cached_good else None
    if cached_good and cached_good in items and (
        probe_timeout_seconds is None or cached_status is True
    ):
        return cached_good

    ordered_items = list(items)
    if shuffle:
        random.shuffle(ordered_items)

    if probe_timeout_seconds is None:
        selected = ordered_items[0] if ordered_items else None
        if selected:
            _remember_good_proxy(signature, selected)
        return selected

    cached_unknown: list[str] = []
    for proxy in ordered_items:
        cached = _get_cached_proxy_status(proxy)
        if cached is True:
            _remember_good_proxy(signature, proxy)
            return proxy
        if cached is None:
            cached_unknown.append(proxy)

    if not cached_unknown:
        return None

    timeout_value = max(0.15, float(probe_timeout_seconds))
    max_workers = max(1, min(len(cached_unknown), 24))

    def _probe(proxy: str) -> tuple[str, bool]:
        ok = is_proxy_endpoint_reachable(proxy, timeout=timeout_value)
        _remember_proxy_status(proxy, ok)
        return proxy, ok

    executor = concurrent.futures.ThreadPoolExecutor(max_workers=max_workers)
    futures = [executor.submit(_probe, proxy) for proxy in cached_unknown]
    try:
        for future in concurrent.futures.as_completed(futures):
            try:
                proxy, ok = future.result()
            except Exception:
                continue
            if ok:
                _remember_good_proxy(signature, proxy)
                return proxy
        return None
    finally:
        executor.shutdown(wait=False, cancel_futures=True)


def _get_cached_proxy_status(proxy: str) -> bool | None:
    now = time.monotonic()
    with _PROXY_STATUS_LOCK:
        cached = _PROXY_STATUS_CACHE.get(proxy)
        if cached is None:
            return None
        ok, expires_at = cached
        if expires_at <= now:
            _PROXY_STATUS_CACHE.pop(proxy, None)
            return None
        return bool(ok)


def _remember_proxy_status(proxy: str, ok: bool):
    ttl = _GOOD_PROXY_TTL_SECONDS if ok else _BAD_PROXY_TTL_SECONDS
    with _PROXY_STATUS_LOCK:
        _PROXY_STATUS_CACHE[proxy] = (bool(ok), time.monotonic() + float(ttl))
        if not ok:
            _PROXY_URL_CACHE.pop(str(proxy or "").strip(), None)


def _get_cached_good_proxy(signature: tuple[str, ...]) -> str | None:
    now = time.monotonic()
    with _PROXY_STATUS_LOCK:
        cached = _GOOD_PROXY_CACHE.get(signature)
        if cached is None:
            return None
        proxy, expires_at = cached
        if expires_at <= now:
            _GOOD_PROXY_CACHE.pop(signature, None)
            return None
        return proxy


def _remember_good_proxy(signature: tuple[str, ...], proxy: str):
    with _PROXY_STATUS_LOCK:
        _GOOD_PROXY_CACHE[signature] = (proxy, time.monotonic() + _GOOD_PROXY_TTL_SECONDS)


def _get_cached_proxy_url(proxy: str | None) -> str | None:
    key = str(proxy or "").strip()
    if not key:
        return None
    now = time.monotonic()
    with _PROXY_STATUS_LOCK:
        cached = _PROXY_URL_CACHE.get(key)
        if cached is None:
            return None
        proxy_url, expires_at = cached
        if expires_at <= now:
            _PROXY_URL_CACHE.pop(key, None)
            return None
        return proxy_url


def _remember_proxy_url(proxy: str | None, proxy_url: str):
    key = str(proxy or "").strip()
    value = str(proxy_url or "").strip()
    if not key or not value:
        return
    with _PROXY_STATUS_LOCK:
        _PROXY_URL_CACHE[key] = (value, time.monotonic() + _PROXY_URL_TTL_SECONDS)


def is_proxy_endpoint_reachable(proxy: str | None, timeout: float = 1.5) -> bool:
    target = _extract_proxy_host_port(proxy)
    if target is None:
        return False
    host, port = target
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(float(timeout))
    try:
        sock.connect((host, port))
        return True
    except Exception:
        return False
    finally:
        try:
            sock.close()
        except Exception:
            pass


def _parse_host_port(text: str):
    value = str(text or "").strip()
    if ":" not in value:
        return None
    host, port_text = value.rsplit(":", 1)
    host = host.strip()
    port_text = port_text.strip()
    if not host or not port_text:
        return None
    try:
        port = int(port_text)
    except Exception:
        return None
    if port <= 0 or port > 65535:
        return None
    return host, port


def _extract_proxy_host_port(proxy: str | None):
    text = str(proxy or "").strip()
    if not text:
        return None

    if "://" in text:
        _, text = text.split("://", 1)
        text = text.strip()

    if "@" in text:
        left, right = text.rsplit("@", 1)
        left_host_port = _parse_host_port(left)
        right_host_port = _parse_host_port(right)
        if right_host_port and not left_host_port:
            return right_host_port
        if left_host_port and not right_host_port:
            return left_host_port
        if right_host_port:
            return right_host_port
        if left_host_port:
            return left_host_port

    parts = [p.strip() for p in text.split(":") if p.strip()]
    if len(parts) == 4:
        try:
            port = int(parts[1])
            if 0 < port <= 65535:
                return parts[0], port
        except Exception:
            pass

    return _parse_host_port(text)


def build_proxy_probe_candidates(proxy: str | None, *, include_fallback_for_explicit: bool = False) -> list[str]:
    text = str(proxy or "").strip()
    if not text:
        return []
    if "://" in text:
        normalized = normalize_proxy_url(text)
        if not include_fallback_for_explicit:
            return [normalized]
        scheme, body = normalized.split("://", 1)
        candidates = [normalized]
        for fallback_scheme in ("http", "https", "socks5", "socks4"):
            if fallback_scheme == scheme:
                continue
            candidate = normalize_proxy_url(body, default_scheme=fallback_scheme)
            if candidate not in candidates:
                candidates.append(candidate)
        return candidates
    candidates = []
    for scheme in ("http", "https", "socks5", "socks4"):
        candidate = normalize_proxy_url(text, default_scheme=scheme)
        if candidate not in candidates:
            candidates.append(candidate)
    return candidates


def resolve_proxy_url(proxy: str | None, default_scheme: str = "http") -> str:
    text = str(proxy or "").strip()
    if not text:
        return ""
    if "://" in text:
        return normalize_proxy_url(text, default_scheme=default_scheme)

    cached = _get_cached_proxy_url(text)
    if cached:
        return cached

    detected = detect_working_proxy_url(text)
    if detected:
        _remember_proxy_url(text, detected)
        return detected
    return normalize_proxy_url(text, default_scheme=default_scheme)


def _extract_probe_ip(payload) -> str | None:
    if not isinstance(payload, dict):
        return None
    value = payload.get("ip") or payload.get("query")
    text = str(value or "").strip()
    return text or None


def probe_proxy_connectivity(
    proxy: str | None,
    *,
    timeout_seconds: float | None = None,
    include_fallback_for_explicit: bool = False,
) -> bool:
    return (
        detect_working_proxy_url(
            proxy,
            timeout_seconds=timeout_seconds,
            include_fallback_for_explicit=include_fallback_for_explicit,
        )
        is not None
    )


def detect_working_proxy_url(
    proxy: str | None,
    *,
    timeout_seconds: float | None = None,
    include_fallback_for_explicit: bool = False,
) -> str | None:
    raw_proxy = str(proxy or "").strip()
    if not raw_proxy:
        return None
    if has_explicit_proxy_scheme(raw_proxy) and not include_fallback_for_explicit:
        return normalize_proxy_url(raw_proxy)

    candidates = build_proxy_probe_candidates(
        proxy,
        include_fallback_for_explicit=include_fallback_for_explicit,
    )
    if not candidates:
        return None

    request_timeout = None
    if timeout_seconds is not None:
        connect_timeout = max(1.0, min(float(timeout_seconds), 3.0))
        read_timeout = max(connect_timeout, float(timeout_seconds))
        request_timeout = (connect_timeout, read_timeout)

    session = requests.Session()
    configure_requests_session(session, retries=0, pool_connections=20, pool_maxsize=20)
    try:
        for proxy_url in candidates:
            try:
                proxies = build_requests_proxies(proxy_url)
            except Exception:
                continue
            for endpoint in _CHECK_ENDPOINTS:
                try:
                    response = session.get(
                        endpoint,
                        proxies=proxies,
                        timeout=request_timeout,
                    )
                    if response.status_code != 200:
                        continue
                    if _extract_probe_ip(response.json()):
                        if raw_proxy and "://" not in raw_proxy:
                            _remember_proxy_url(raw_proxy, proxy_url)
                        return proxy_url
                except Exception:
                    continue
        return None
    finally:
        try:
            session.close()
        except Exception:
            pass


def persist_proxy_scheme_update(proxy_file: str | None, raw_proxy: str | None, detected_proxy_url: str | None) -> bool:
    path = str(proxy_file or "").strip()
    source = str(raw_proxy or "").strip()
    target = str(detected_proxy_url or "").strip()
    if not path or not source or not target:
        return False
    if "://" not in target:
        return False
    try:
        with _PROXY_FILE_LOCK:
            with open(path, "r", encoding="utf-8") as f:
                lines = f.readlines()

            changed = False
            updated_lines: list[str] = []
            for line in lines:
                line_body = line.rstrip("\r\n")
                if line_body.strip() == source and line_body.strip() != target:
                    suffix = "\n" if line.endswith("\n") else ""
                    updated_lines.append(target + suffix)
                    changed = True
                else:
                    updated_lines.append(line)

            if not changed:
                return False

            with open(path, "w", encoding="utf-8") as f:
                f.writelines(updated_lines)
            _remember_proxy_url(source, target)
            _remember_proxy_status(source, True)
            return True
    except Exception:
        return False
