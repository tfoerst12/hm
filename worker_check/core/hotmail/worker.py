import html
import os
import queue
import random
import re
import time
import urllib.parse

import requests

from .browser import (
    get_payment_methods,
    is_email_format_valid,
    run_or_stop,
    sleep_seconds,
)
from .config import REDIRECT_URI, SCOPES, TENANT
from .country_resolver import resolve_account_country
from .order_history import get_order_history
from .logs import worker_log
from .storage import append_unique_lines, save_data, sequential_file_access, upsert_token_jsonl
from ..settings_store import SettingsStore
from ..proxy_support import (
    build_requests_proxies,
    build_requests_proxies_with_error,
    configure_requests_session,
    pick_reachable_proxy,
)

LOGIN_SUCCESS = "Success"
LOGIN_WRONG_PASS = "WrongPassword"
LOGIN_NOT_EXIST = "NotExist"
LOGIN_TOO_MANY = "TooManyRequests"
LOGIN_HELP_US = "HelpUs"
LOGIN_ACCOUNT_LOCKED = "AccountLocked"
LOGIN_NOT_ACCESS_TOKEN = "NotAccessToken"
LOGIN_ERROR = "Error"

USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:128.0) Gecko/20100101 Thunderbird/128.2.3"
TOKEN_URL = f"https://login.microsoftonline.com/{TENANT}/oauth2/v2.0/token"


def _safe_int(value, default_value: int) -> int:
    try:
        return int(str(value).strip())
    except Exception:
        return int(default_value)


def _load_live_runtime_values(runtime_config):
    try:
        settings = SettingsStore().load()
    except Exception:
        settings = {}

    timeout_seconds = max(
        5,
        _safe_int(settings.get("thread_timeout", runtime_config.timeout_seconds), runtime_config.timeout_seconds),
    )
    rest_seconds = max(
        0,
        _safe_int(settings.get("thread_rest", runtime_config.worker_rest_seconds), runtime_config.worker_rest_seconds),
    )
    use_proxy = bool(settings.get("use_proxy", runtime_config.use_proxy))
    return timeout_seconds, rest_seconds, use_proxy


_WORKER_PROXY_INDEX = random.randint(0, 10000)


def _pick_random_proxy(runtime_config, use_proxy: bool | None = None):
    global _WORKER_PROXY_INDEX
    proxy_enabled = runtime_config.use_proxy if use_proxy is None else bool(use_proxy)
    if not proxy_enabled:
        return None
    if not runtime_config.proxy_file or not os.path.exists(runtime_config.proxy_file):
        return None
    try:
        with open(runtime_config.proxy_file, "r", encoding="utf-8") as f:
            proxies = [line.strip() for line in f if line.strip()]
        if not proxies:
            return None
        # Xoay vong round-robin cho moi lan check de 1 proxy khong bi dung qua nhieu
        _WORKER_PROXY_INDEX += 1
        return proxies[_WORKER_PROXY_INDEX % len(proxies)]
    except Exception:
        return None


def _load_runtime_proxies(runtime_config) -> list[str]:
    if not runtime_config.proxy_file or not os.path.exists(runtime_config.proxy_file):
        return []
    with open(runtime_config.proxy_file, "r", encoding="utf-8") as f:
        return [line.strip() for line in f if line.strip()]


def _build_login_proxy_attempts(
    runtime_config,
    *,
    use_proxy: bool,
    preferred_proxy: str | None = None,
    max_attempts: int | None = None,
) -> list[str | None]:
    if not use_proxy:
        return [None]

    proxies = _load_runtime_proxies(runtime_config)
    if not proxies:
        return [None]

    attempts: list[str | None] = []
    seen: set[str] = set()

    def _push(proxy: str | None):
        text = str(proxy or "").strip()
        if not text or text in seen:
            return
        seen.add(text)
        attempts.append(text)

    _push(preferred_proxy)
    candidates = [proxy for proxy in proxies if proxy not in seen]
    limit = None if max_attempts is None else max(1, int(max_attempts))
    while candidates and (limit is None or len(attempts) < limit):
        proxy = pick_reachable_proxy(
            candidates,
            proxy_file=runtime_config.proxy_file,
            probe_timeout_seconds=0.35,
        )
        if not proxy:
            break
        _push(proxy)
        candidates = [item for item in candidates if item != proxy]

    return attempts or [None]


def _format_output_entry(account: str, status: str, message: str) -> str:
    return f"{str(account or '').strip()} | STATUS: {str(status or '').strip()} | MESSAGE: {str(message or '').strip()}"


def _remove_account_from_source(accounts_file: str, account_line: str, file_lock, log_queue, worker_id: int):
    try:
        if not accounts_file or not os.path.exists(accounts_file):
            return False
        target = str(account_line or "").strip()
        with sequential_file_access(
            file_lock,
            log_queue=log_queue,
            owner=f"remove_account:{os.path.basename(str(accounts_file or 'accounts.txt'))}",
        ):
            with open(accounts_file, "r", encoding="utf-8") as f:
                raw_lines = [ln.rstrip("\n") for ln in f]
            new_lines = [ln for ln in raw_lines if ln.strip() and ln.strip() != target]
            if len(new_lines) == len([ln for ln in raw_lines if ln.strip()]):
                return False
            with open(accounts_file, "w", encoding="utf-8") as f:
                for ln in new_lines:
                    f.write(ln + "\n")
                f.flush()
                try:
                    os.fsync(f.fileno())
                except Exception:
                    pass
        return True
    except Exception as exc:
        worker_log(log_queue, worker_id, f"Remove account failed: {exc}", level="WARN")
        return False


def _create_ms_headers(extra: dict | None = None) -> dict[str, str]:
    headers = {
        "accept": "*/*",
        "accept-encoding": "gzip, deflate",
        "accept-language": "en-US,en;q=0.9",
        "connection": "close",
        "sec-ch-ua": '"Chromium";v="104", " Not A;Brand";v="99", "Google Chrome";v="104"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": "Windows",
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "user-agent": USER_AGENT,
    }
    if extra:
        headers.update(extra)
    return headers


def _build_requests_proxy(proxy: str | None) -> tuple[dict[str, str] | None, str | None]:
    return build_requests_proxies_with_error(proxy)


def _trim_for_error(value: str, limit: int = 240) -> str:
    normalized = re.sub(r"\s+", " ", str(value or "")).strip()
    return normalized if len(normalized) <= limit else normalized[:limit]


def _is_retryable_network_error(message: str | None) -> bool:
    lower_text = str(message or "").strip().lower()
    if not lower_text:
        return False
    tokens = (
        "proxyerror",
        "connecttimeout",
        "read timed out",
        "timed out",
        "connection aborted",
        "connectionreseterror",
        "remote end closed connection without response",
        "remotedisconnected",
        "badstatusline",
        "temporarily unavailable",
        "max retries exceeded",
        "certificate verify failed",
        "self-signed certificate",
        "sslcertverificationerror",
        "sslerror",
    )
    return any(token in lower_text for token in tokens)


def _compute_proxy_attempt_timeout(timeout: int, proxy_enabled: bool, attempt_count: int) -> int:
    base_timeout = max(5, int(timeout))
    if not proxy_enabled:
        return base_timeout
    if attempt_count <= 1:
        return base_timeout
    return max(8, min(base_timeout, 15))


def _rotate_local_proxy_ip(proxy_url: str | None) -> None:
    """Yeu cau cong proxy local VPNToProxy doi sang IP US khac ngay lap tuc."""
    text = str(proxy_url or "").strip()
    if not text:
        return
    try:
        parsed = urllib.parse.urlparse(text if "://" in text else f"http://{text}")
        if parsed.hostname in ("127.0.0.1", "localhost") and parsed.port:
            requests.post(
                f"http://{parsed.hostname}:{parsed.port}/__rotate_ip",
                timeout=4.0,
                proxies={"http": None, "https": None},
            )
    except Exception:
        pass


def authenticate_with_retry(
    email: str,
    password: str,
    runtime_config,
    timeout: int,
    *,
    use_proxy: bool | None = None,
    preferred_proxy: str | None = None,
    max_attempts: int | None = None,
):
    proxy_enabled = runtime_config.use_proxy if use_proxy is None else bool(use_proxy)
    attempts = _build_login_proxy_attempts(
        runtime_config,
        use_proxy=proxy_enabled,
        preferred_proxy=preferred_proxy,
        max_attempts=max_attempts,
    )
    final_session = None
    last_status = LOGIN_ERROR
    last_message = "Login failed"
    last_tokens = None
    last_proxy = None

    non_retry_statuses = {
        LOGIN_SUCCESS,
        LOGIN_WRONG_PASS,
        LOGIN_NOT_EXIST,
        LOGIN_TOO_MANY,
        LOGIN_ACCOUNT_LOCKED,
        LOGIN_NOT_ACCESS_TOKEN,
    }

    base_attempts = attempts or [None]
    total_attempts = len(base_attempts)
    max_help_us_retries = 3
    help_us_retries = 0
    max_network_retries = max(total_attempts, 4)
    network_retries = 0
    idx = 0

    while (
        idx < total_attempts
        or (proxy_enabled and last_status == LOGIN_HELP_US and help_us_retries < max_help_us_retries)
        or (proxy_enabled and _is_retryable_network_error(last_message) and last_status not in non_retry_statuses and network_retries < max_network_retries)
    ):
        proxy = base_attempts[idx] if idx < total_attempts else base_attempts[idx % total_attempts]
        session = requests.Session()
        configure_requests_session(session)
        proxy_config, proxy_error = _build_requests_proxy(proxy)
        if proxy_error:
            last_status = LOGIN_ERROR
            last_message = proxy_error
            last_tokens = None
            last_proxy = proxy
            try:
                session.close()
            except Exception:
                pass
            if proxy_enabled and proxy is not None and (idx + 1) < total_attempts:
                idx += 1
                continue
            break
        if proxy_config:
            session.proxies.update(proxy_config)
        attempt_timeout = _compute_proxy_attempt_timeout(timeout, proxy_enabled, total_attempts)

        try:
            status, message, tokens = request_login_and_token(
                session,
                email,
                password,
                runtime_config,
                attempt_timeout,
            )
        except Exception as exc:
            status, message, tokens = LOGIN_ERROR, str(exc), None

        last_status = status or LOGIN_ERROR
        last_message = message or "Login failed"
        last_tokens = tokens
        last_proxy = proxy

        if status == LOGIN_SUCCESS and tokens:
            final_session = session
            break

        try:
            session.close()
        except Exception:
            pass

        # Neu bi HelpUs va dang bat proxy -> doi sang IP khac va thu lai toi da 3 lan
        if status == LOGIN_HELP_US and proxy_enabled and help_us_retries < max_help_us_retries:
            help_us_retries += 1
            next_proxy = base_attempts[(idx + 1) % total_attempts]
            _rotate_local_proxy_ip(next_proxy)
            idx += 1
            continue

        should_retry = (
            proxy_enabled
            and status not in non_retry_statuses
            and status != LOGIN_HELP_US
            and _is_retryable_network_error(message)
            and network_retries < max_network_retries
        )
        if not should_retry:
            break
        network_retries += 1
        _rotate_local_proxy_ip(proxy)
        time.sleep(0.8)
        idx += 1

    return final_session, last_status, last_message, last_tokens, last_proxy


def _normalize_scope(scope: str) -> str:
    return " ".join(str(scope or "").split())


def _has_required_scopes(returned_scope: str, requested_scope: str) -> bool:
    returned = {part.lower() for part in str(returned_scope or "").split()}
    required = {
        part.lower()
        for part in str(requested_scope or "").split()
        if part.lower() != "offline_access"
    }
    return required.issubset(returned)


def _contains_any(lower_text: str, *tokens: str) -> bool:
    return any(token in lower_text for token in tokens)


def format_login_status_message(status: str | None, message: str | None, *, localized: bool = False) -> str:
    raw_message = _trim_for_error(message or "")
    lower = raw_message.lower()

    if status == LOGIN_NOT_EXIST:
        return "Email khong ton tai" if localized else (raw_message or "Microsoft account does not exist.")
    if status == LOGIN_WRONG_PASS:
        return "Sai mat khau" if localized else (raw_message or "Wrong password.")
    if status == LOGIN_HELP_US:
        return "Yeu cau xac minh them" if localized else (raw_message or "Additional verification required.")
    if status == LOGIN_ACCOUNT_LOCKED:
        return "Tai khoan da khoa" if localized else (raw_message or "Account locked.")
    if status == LOGIN_NOT_ACCESS_TOKEN:
        if localized:
            detail = raw_message or "Khong lay duoc token"
            return f"Khong lay duoc token: {detail}" if raw_message else detail
        return raw_message or "Authorization code/token was not returned."
    if status == LOGIN_TOO_MANY:
        if localized:
            if "temporarily unavailable" in lower:
                return "Microsoft tam thoi khong cho dang nhap, thu lai sau"
            if "retry later" in lower:
                return "Dang nhap qua nhieu lan, hay thu lai sau"
            if "incorrect account or password" in lower or "incorrect" in lower:
                return "Nhap sai tai khoan hoac mat khau qua nhieu lan"
            if "too many sign-in attempts" in lower or "tried to sign in too many times" in lower:
                return "Tai khoan bi gioi han dang nhap do thu qua nhieu lan"
            return raw_message or "Bi gioi han dang nhap"

        return raw_message or "Too many sign-in attempts."

    return raw_message


def _try_extract_ppft(html_text: str) -> str | None:
    patterns = (
        r"""<input[^>]*name=["']PPFT["'][^>]*value=["'](?P<v>[^"']*)["']""",
        r"""name=["']PPFT["'][^>]*value=["'](?P<v>[^"']*)["']""",
        r"""value=["'](?P<v>[^"']*)["'][^<]{0,400}?name=["']PPFT["']""",
        r"""<input type=\\"hidden\\" name=\\"PPFT\\"[^>]*value=\\"(?P<v>.*?)\\""",
    )
    for pattern in patterns:
        match = re.search(pattern, html_text or "", re.IGNORECASE | re.DOTALL)
        if match:
            value = match.group("v")
            if value:
                return value
    return None


def _try_extract_authorization_code(redirect_url: str) -> str | None:
    parsed = urllib.parse.urlparse(str(redirect_url or ""))
    for raw in (parsed.query, parsed.fragment):
        if not raw:
            continue
        values = urllib.parse.parse_qs(raw, keep_blank_values=True)
        code = values.get("code", [None])[0]
        if code:
            return code
    return None


def _extract_hidden_fields(resp_text: str) -> dict[str, str]:
    fields: dict[str, str] = {}
    for match in re.finditer(r"<input[^>]*type=[\"']hidden[\"'][^>]*>", resp_text or "", re.IGNORECASE):
        tag = match.group(0)
        name_match = re.search(r'name=[\"\']([^\"\']+)[\"\']', tag, re.IGNORECASE)
        if not name_match:
            continue
        value_match = re.search(r'value=[\"\']([^\"\']*)[\"\']', tag, re.IGNORECASE)
        fields[name_match.group(1)] = html.unescape(value_match.group(1) if value_match else "")
    return fields


def _try_extract_form_action(resp_text: str, *preferred_form_ids: str) -> str | None:
    text = resp_text or ""
    for form_id in preferred_form_ids:
        if not form_id:
            continue
        match = re.search(
            rf"<form[^>]*\bid=[\"']{re.escape(form_id)}[\"'][^>]*\baction=[\"'](?P<action>[^\"']*)[\"']",
            text,
            re.IGNORECASE | re.DOTALL,
        )
        if match:
            action = html.unescape(match.group("action") or "").strip()
            return action or None

    match = re.search(
        r"<form[^>]*\baction=[\"'](?P<action>[^\"']*)[\"']",
        text,
        re.IGNORECASE | re.DOTALL,
    )
    if match:
        action = html.unescape(match.group("action") or "").strip()
        return action or None
    return None


def _looks_like_kmsi_page(resp_text: str) -> bool:
    lower = html.unescape(resp_text or "").lower()
    if "<form" not in lower:
        return False
    return _contains_any(
        lower,
        "kmsi",
        "keep me signed in",
        "stay signed in",
        "stay signed",
    )


def _unescape_js_text(raw: str) -> str:
    text = html.unescape(raw or "")
    return (
        text.replace("\\'", "'")
        .replace('\\"', '"')
        .replace("\\u0027", "'")
        .replace("\\u0022", '"')
        .replace("\\/", "/")
    )


def _extract_server_err_text(response_text: str) -> str:
    text = response_text or ""
    m = re.search(r'sErrTxt["\']?\s*:\s*"((?:\\.|[^"\\])*)"', text, re.IGNORECASE)
    if m:
        return _unescape_js_text(m.group(1)).strip()
    m = re.search(r"sErrTxt['\"]?\s*:\s*'((?:\\.|[^'\\])*)'", text, re.IGNORECASE)
    if m:
        return _unescape_js_text(m.group(1)).strip()
    return ""


def _extract_meta_or_js_redirect(response_text: str, base_url: str) -> str | None:
    text = response_text or ""
    meta = re.search(
        r'<meta[^>]+http-equiv=["\']refresh["\'][^>]+content=["\'][^"\']*url=([^"\';\s>]+)',
        text,
        re.IGNORECASE,
    )
    if meta:
        return urllib.parse.urljoin(base_url, html.unescape(meta.group(1).strip()))
    js_loc = re.search(
        r'(?:window\.)?location(?:\.href)?\s*(?:=|\.replace\()\s*["\'](https?://[^"\']+)["\']',
        text,
        re.IGNORECASE,
    )
    if js_loc:
        return _unescape_js_text(js_loc.group(1).strip())
    return None


def _categorize_login_response(response_text: str) -> tuple[str | None, str]:
    text = _unescape_js_text(response_text)
    lower = text.lower()

    if _contains_any(
        lower,
        "temporarily unavailable",
        "service is unavailable",
        "service unavailable",
        "server is busy",
        "we can't sign you in right now",
        "can't sign you in right now",
    ):
        return LOGIN_TOO_MANY, "Microsoft sign-in is temporarily unavailable. Retry later."
    if _contains_any(
        lower,
        "too many times with an incorrect account or password",
        "too many incorrect",
        "too many incorrect attempts",
        "too many signin attempts",
        "bad user credential or too many signin attempts",
    ):
        return LOGIN_TOO_MANY, "Too many incorrect account/password attempts."
    if _contains_any(
        lower,
        "you've tried to sign in too many times",
        "tried to sign in too many times",
        "too many sign-in attempts",
        "too many requests",
        "trop de fois",
        "muitas vezes",
        "demasiadas veces",
        "zu oft",
        "retry later",
    ):
        return LOGIN_TOO_MANY, "Too many sign-in attempts. Retry later."
    if _contains_any(
        lower,
        "that microsoft account doesn't exist",
        "we couldn't find an account with that username",
        "account doesn't exist",
        "enter a different account",
        "compte microsoft n'existe pas",
        "essa conta da microsoft não existe",
        "esa cuenta de microsoft no existe",
    ):
        return LOGIN_NOT_EXIST, "Microsoft account does not exist."
    if _contains_any(
        lower,
        "your account or password is incorrect",
        "password is incorrect",
        "incorrect password",
        "wrong password",
        "invalid credentials",
        "mot de passe est incorrect",
        "senha está incorreta",
        "contraseña es incorrecta",
        "kennwort ist falsch",
    ):
        return LOGIN_WRONG_PASS, "Wrong password."
    if _contains_any(
        lower,
        "help us protect your account",
        "verify your identity",
        "approve sign in request",
        "additional verification",
        "two-step verification",
        "authenticator",
        "recover your account",
        "https://account.live.com/recover",
        "https://account.live.com/ar/cancel",
    ):
        return LOGIN_HELP_US, "Additional verification required."
    if _contains_any(
        lower,
        "account has been locked",
        "your account is locked",
        "temporarily suspended",
        "https://account.live.com/abuse",
    ):
        return LOGIN_ACCOUNT_LOCKED, "Account locked."
    return None, ""


def _resolve_followup_result(session: requests.Session, value: str | None, timeout: int) -> tuple[str | None, str | None]:
    current = str(value or "").strip()
    if not current:
        return None, None
    if not current.startswith("http"):
        return current, None

    for _ in range(6):
        code = _try_extract_authorization_code(current)
        if code:
            return current, current
        response = session.get(current, headers=_create_ms_headers(), timeout=timeout, allow_redirects=False)
        location = response.headers.get("Location")
        if location:
            current = urllib.parse.urljoin(current, location)
            continue
        return response.text, current
    return current, current


def _submit_hidden_form(session: requests.Session, post_url: str, resp_text: str, timeout: int) -> str | None:
    fields = _extract_hidden_fields(resp_text)
    if not fields:
        return None
    response = session.post(
        post_url,
        data=fields,
        headers=_create_ms_headers({"content-type": "application/x-www-form-urlencoded"}),
        timeout=timeout,
        allow_redirects=False,
    )
    location = response.headers.get("Location")
    if location:
        return urllib.parse.urljoin(post_url, location)
    return response.text


def _handle_kmsi_page(session: requests.Session, page_url: str, resp_text: str, timeout: int) -> str | None:
    form_data = _extract_hidden_fields(resp_text)
    if not form_data:
        return None

    action = _try_extract_form_action(resp_text, "kmsiForm", "fmHF") or str(page_url or "").strip()
    if not action:
        return None
    if not action.startswith("http"):
        action = urllib.parse.urljoin(page_url, action)

    form_data["ucaction"] = "No"
    headers = _create_ms_headers({"content-type": "application/x-www-form-urlencoded"})
    kmsi_resp = session.post(action, data=form_data, headers=headers, timeout=timeout, allow_redirects=False)
    location = kmsi_resp.headers.get("Location")
    if location:
        return urllib.parse.urljoin(action, location)
    return kmsi_resp.text


def _handle_consent_page(session: requests.Session, post_url: str, resp_text: str, timeout: int) -> str | None:
    form_data = _extract_hidden_fields(resp_text)
    if not form_data:
        return None
    headers = _create_ms_headers({"content-type": "application/x-www-form-urlencoded"})
    session.post(post_url, data=form_data, headers=headers, timeout=timeout, allow_redirects=False)
    form_data["ucaction"] = "Yes"
    consent_resp = session.post(post_url, data=form_data, headers=headers, timeout=timeout, allow_redirects=False)
    location = consent_resp.headers.get("Location")
    if location:
        return urllib.parse.urljoin(post_url, location)
    return consent_resp.text


def request_login_and_token(session: requests.Session, email: str, password: str, runtime_config, timeout: int) -> tuple[str, str, dict | None]:
    requested_scope = " ".join(SCOPES)
    auth_url = (
        f"https://login.microsoftonline.com/{TENANT}/oauth2/v2.0/authorize?"
        + urllib.parse.urlencode(
            {
                "client_id": runtime_config.client_id,
                "response_type": "code",
                "redirect_uri": REDIRECT_URI,
                "scope": requested_scope,
                "login_hint": email,
                "mkt": "en-US",
                "ui_locales": "en-US",
            }
        )
    )
    post_headers = _create_ms_headers({"content-type": "application/x-www-form-urlencoded"})

    try:
        response = session.get(auth_url, headers=_create_ms_headers(), timeout=timeout, allow_redirects=True)
        body = response.text

        match = re.search(r'https://login\.live\.com/ppsecure/post\.srf\?([^"\'\s<>]+)', body, re.IGNORECASE | re.DOTALL)
        if not match:
            match = re.search(r'(https://login\.live\.com/ppsecure/post\.srf\?[^"\'\s<>]+)', body, re.IGNORECASE | re.DOTALL)
        if not match:
            status, message = _categorize_login_response(body)
            if status:
                return status, message, None
            return LOGIN_ERROR, "Login page did not expose post.srf action.", None

        post_url = match.group(1) if match.group(1).startswith("http") else f"https://login.live.com/ppsecure/post.srf?{match.group(1)}"
        ppft = _try_extract_ppft(body)
        if not ppft:
            return LOGIN_ERROR, "Login page did not expose PPFT.", None

        login_data = {
            "ps": "2",
            "PPFT": ppft,
            "PPSX": "Passp",
            "NewUser": "1",
            "login": email,
            "loginfmt": email,
            "passwd": password,
            "type": "11",
            "LoginOptions": "1",
            "i13": "1",
            "CookieDisclosure": "0",
            "IsFidoSupported": "1",
        }
        login_resp = session.post(post_url, data=login_data, headers=post_headers, timeout=timeout, allow_redirects=False)
        redirect_or_body = login_resp.headers.get("Location") or login_resp.text

        if not login_resp.headers.get("Location"):
            if login_resp.status_code == 429:
                return LOGIN_TOO_MANY, "Too many sign-in attempts. Retry later.", None
            if login_resp.status_code >= 500:
                return LOGIN_ERROR, f"Microsoft sign-in temporarily unavailable (HTTP {login_resp.status_code}).", None

            status, message = _categorize_login_response(login_resp.text)
            if status:
                return status, message, None

            followup_url = _try_extract_form_action(login_resp.text, "fmHF")
            if followup_url:
                if not followup_url.startswith("http"):
                    followup_url = urllib.parse.urljoin("https://login.live.com/", followup_url.lstrip("/"))

                lower_url = followup_url.lower()
                if "update?mkt=" in lower_url or "consent" in lower_url:
                    redirect_or_body = _handle_consent_page(session, followup_url, login_resp.text, timeout)
                elif "kmsi" in lower_url:
                    redirect_or_body = _handle_kmsi_page(session, followup_url, login_resp.text, timeout)
                elif "confirm?mkt=" in lower_url or "add?mkt=" in lower_url:
                    return LOGIN_HELP_US, "Additional verification required.", None
                else:
                    redirect_or_body = _submit_hidden_form(session, followup_url, login_resp.text, timeout)
            else:
                meta_or_js = _extract_meta_or_js_redirect(login_resp.text, post_url)
                if meta_or_js:
                    redirect_or_body = meta_or_js
                else:
                    err_txt = _extract_server_err_text(login_resp.text)
                    if err_txt:
                        status, message = _categorize_login_response(err_txt)
                        if status:
                            return status, message, None
                        return LOGIN_ERROR, f"Microsoft login error: {_trim_for_error(err_txt)}", None
                    snippet = _trim_for_error(re.sub(r"<[^>]+>", " ", login_resp.text or ""))
                    if login_resp.status_code == 400 and snippet:
                        return LOGIN_TOO_MANY, snippet, None
                    return LOGIN_ERROR, f"Unexpected post-login response (HTTP {login_resp.status_code}).", None

        redirect_or_body, followup_url = _resolve_followup_result(session, redirect_or_body, timeout)
        code = _try_extract_authorization_code(str(redirect_or_body or ""))

        if not code and redirect_or_body and not str(redirect_or_body).strip().startswith("http") and _looks_like_kmsi_page(str(redirect_or_body)):
            kmsi_next = _handle_kmsi_page(session, followup_url or post_url, str(redirect_or_body), timeout)
            if kmsi_next:
                redirect_or_body, _ = _resolve_followup_result(session, kmsi_next, timeout)
                code = _try_extract_authorization_code(str(redirect_or_body or ""))

        if not code:
            status, message = _categorize_login_response(str(redirect_or_body or ""))
            if status:
                return status, message, None
            return LOGIN_NOT_ACCESS_TOKEN, "Authorization code was not returned after login.", None

        token_resp = session.post(
            TOKEN_URL,
            data={
                "client_id": runtime_config.client_id,
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": REDIRECT_URI,
                "scope": requested_scope,
            },
            headers=post_headers,
            timeout=timeout,
            allow_redirects=False,
        )
        token_text = token_resp.text
        if token_resp.status_code != 200:
            return LOGIN_NOT_ACCESS_TOKEN, f"Token endpoint returned {token_resp.status_code}: {_trim_for_error(token_text)}", None

        token_json = token_resp.json()
        if token_json.get("error"):
            return LOGIN_NOT_ACCESS_TOKEN, f"{token_json.get('error')}: {token_json.get('error_description')}", None

        access_token = token_json.get("access_token")
        refresh_token = token_json.get("refresh_token")
        returned_scope = _normalize_scope(token_json.get("scope") or requested_scope)
        if not access_token:
            return LOGIN_NOT_ACCESS_TOKEN, "Token response did not include access_token.", None
        if not refresh_token:
            return LOGIN_NOT_ACCESS_TOKEN, "Token response did not include refresh_token.", None
        if not _has_required_scopes(returned_scope, requested_scope):
            return LOGIN_NOT_ACCESS_TOKEN, f"Token scope mismatch: {returned_scope}", None
        return LOGIN_SUCCESS, "Token acquired.", token_json
    except requests.Timeout:
        return LOGIN_ERROR, "Token acquisition timed out.", None
    except requests.RequestException as exc:
        return LOGIN_ERROR, str(exc), None
    except Exception as exc:
        return LOGIN_ERROR, str(exc), None


def worker_main(
    worker_id,
    file_lock,
    stop_event,
    accounts_queue,
    runtime_config,
    log_queue=None,
    worker_stop_event=None,
    current_map=None,
):
    current_data = None

    def _set_current(data: str | None):
        nonlocal current_data
        current_data = str(data or "").strip() or None
        if current_map is None:
            return
        try:
            if current_data:
                current_map[int(worker_id)] = current_data
            else:
                current_map.pop(int(worker_id), None)
        except Exception:
            pass

    def _clear_current():
        _set_current(None)

    def _save_current_to_stop():
        target = str(current_data or "").strip()
        if not target:
            return 0
        try:
            return append_unique_lines(runtime_config.output.stop_file, [target], file_lock, log_queue)
        except Exception as exc:
            worker_log(log_queue, worker_id, f"Khong ghi duoc stop.txt: {exc}", level="WARN")
            return 0

    try:
        while True:
            timeout_seconds = runtime_config.timeout_seconds
            rest_seconds = runtime_config.worker_rest_seconds
            use_proxy = runtime_config.use_proxy

            if stop_event.is_set():
                break
            if worker_stop_event is not None and worker_stop_event.is_set():
                break

            try:
                data = accounts_queue.get(timeout=0.5)
            except queue.Empty:
                if worker_stop_event is not None and worker_stop_event.is_set():
                    break
                continue
            except Exception:
                break

            if data is None:
                worker_log(log_queue, worker_id, "HET DATA", level="INFO")
                break

            _set_current(data)
            try:
                _remove_account_from_source(runtime_config.accounts_file, current_data, file_lock, log_queue, worker_id)
            except Exception:
                pass

            timeout_seconds, rest_seconds, use_proxy = _load_live_runtime_values(runtime_config)
            proxy = _pick_random_proxy(runtime_config, use_proxy=use_proxy)
            if use_proxy and proxy is None:
                worker_log(log_queue, worker_id, "Khong tim thay proxy dang song, bo qua proxy cho worker nay.", level="WARN")

            clean_line = str(data or "").strip()
            # Ho tro linh hoat ca dinh dang email|password va email:password
            if "|" in clean_line:
                parts = [p.strip() for p in clean_line.split("|") if p.strip()]
            elif ":" in clean_line:
                parts = [p.strip() for p in clean_line.split(":") if p.strip()]
            else:
                parts = []

            if len(parts) < 2:
                worker_log(log_queue, worker_id, f"Format sai: {data}", level="WARN")
                save_data(
                    _format_output_entry(data, "InvalidFormat", f"Format sai: {data}"),
                    file_lock,
                    runtime_config.output.data_rac,
                    log_queue,
                )
                _clear_current()
                continue

            email = parts[0]
            password = parts[1]

            if not is_email_format_valid(email):
                worker_log(log_queue, worker_id, f"Email khong hop le: {email}", level="WARN")
                save_data(
                    _format_output_entry(data, "InvalidEmail", f"Email khong hop le: {email}"),
                    file_lock,
                    runtime_config.output.data_rac,
                    log_queue,
                )
                _clear_current()
                continue

            worker_log(log_queue, worker_id, f"DATA = {data} | PROXY = {proxy}", level="INFO")

            try:
                session, login_status, login_message, tokens, used_proxy = authenticate_with_retry(
                    email,
                    password,
                    runtime_config,
                    timeout_seconds,
                    use_proxy=use_proxy,
                    preferred_proxy=proxy,
                    max_attempts=None,
                )
                if used_proxy and used_proxy != proxy:
                    worker_log(log_queue, worker_id, f"Retry login voi proxy khac: {used_proxy}", level="INFO")
                try:
                    if login_status == LOGIN_NOT_EXIST:
                        worker_log(log_queue, worker_id, "Tai khoan khong ton tai.", level="WARN")
                        save_data(
                            _format_output_entry(data, login_status, login_message or "Tai khoan khong ton tai."),
                            file_lock,
                            runtime_config.output.not_exist,
                            log_queue,
                        )
                        _clear_current()
                        continue
                    if login_status == LOGIN_WRONG_PASS:
                        worker_log(log_queue, worker_id, "Sai mat khau", level="WARN")
                        save_data(
                            _format_output_entry(data, login_status, login_message or "Sai mat khau"),
                            file_lock,
                            runtime_config.output.wrong_pass,
                            log_queue,
                        )
                        _clear_current()
                        continue
                    if login_status == LOGIN_TOO_MANY:
                        worker_log(
                            log_queue,
                            worker_id,
                            format_login_status_message(login_status, login_message, localized=True),
                            level="WARN",
                        )
                        save_data(
                            _format_output_entry(
                                data,
                                login_status,
                                format_login_status_message(login_status, login_message),
                            ),
                            file_lock,
                            runtime_config.output.too_many_requests,
                            log_queue,
                        )
                        _clear_current()
                        continue
                    if login_status == LOGIN_HELP_US:
                        worker_log(log_queue, worker_id, "Yeu cau xac minh them", level="WARN")
                        save_data(
                            _format_output_entry(data, login_status, login_message or "Yeu cau xac minh them"),
                            file_lock,
                            runtime_config.output.help_us,
                            log_queue,
                        )
                        _clear_current()
                        continue
                    if login_status == LOGIN_ACCOUNT_LOCKED:
                        worker_log(log_queue, worker_id, "Tai khoan da khoa", level="WARN")
                        save_data(
                            _format_output_entry(data, login_status, login_message or "Tai khoan da khoa"),
                            file_lock,
                            runtime_config.output.account_locked,
                            log_queue,
                        )
                        _clear_current()
                        continue
                    if login_status == LOGIN_NOT_ACCESS_TOKEN:
                        worker_log(log_queue, worker_id, f"Khong lay duoc token: {login_message}", level="WARN")
                        save_data(
                            _format_output_entry(data, login_status, login_message or "Khong lay duoc token"),
                            file_lock,
                            runtime_config.output.not_access_token,
                            log_queue,
                        )
                        _clear_current()
                        continue
                    if login_status != LOGIN_SUCCESS or not tokens:
                        worker_log(log_queue, worker_id, f"Loi trong qua trinh dang nhap: {login_message}", level="ERROR")
                        save_data(
                            _format_output_entry(data, login_status or LOGIN_ERROR, login_message or "Loi trong qua trinh dang nhap"),
                            file_lock,
                            runtime_config.output.error_file,
                            log_queue,
                        )
                        _clear_current()
                        continue
                    if session is None:
                        raise RuntimeError(login_message or "Khong tao duoc session dang nhap")

                    access_token = tokens.get("access_token")
                    refresh_token = tokens.get("refresh_token")
                    if not (access_token and refresh_token):
                        worker_log(log_queue, worker_id, "Khong lay duoc access_token", level="WARN")
                        save_data(
                            _format_output_entry(data, LOGIN_NOT_ACCESS_TOKEN, "Khong lay duoc access_token"),
                            file_lock,
                            runtime_config.output.not_access_token,
                            log_queue,
                        )
                        _clear_current()
                        continue

                    try:
                        payment_info, payment_err = get_payment_methods(
                            session,
                            USER_AGENT,
                            timeout_seconds,
                        )
                        if payment_info:
                            payment_info_text = payment_info
                        else:
                            payment_info_text = "Payment Methods = [] | RESULT_STATUS: FETCH_ERROR"
                        if payment_err:
                            worker_log(
                                log_queue,
                                worker_id,
                                f"Khong lay duoc payment: {payment_err}",
                                level="WARN",
                            )

                        orders_text, order_market, orders_err = get_order_history(
                            session,
                            USER_AGENT,
                            timeout_seconds,
                        )
                        if orders_err:
                            worker_log(
                                log_queue,
                                worker_id,
                                f"Khong lay duoc order history: {orders_err}",
                                level="WARN",
                            )

                        country = resolve_account_country(
                            email=email,
                            access_token=access_token,
                            payment_info=payment_info,
                            timeout_seconds=min(5, int(timeout_seconds or 5)),
                            session=session,
                        )
                        if (not country or country == "UNKNOWN") and order_market:
                            country = order_market
                        country_text = f"Country: {country}" if country else "Country: UNKNOWN"

                        line = f"{data} | {country_text} | {payment_info_text} | {orders_text}"
                        save_data(line, file_lock, runtime_config.output.ok_file, log_queue)
                        # Ghi tokens.jsonl sau khi da lay xong Country + Payment + Orders de giu nguyen day du thong tin
                        upsert_token_jsonl(
                            file_path=runtime_config.output.tokens_file,
                            account=line,
                            access_token=access_token,
                            refresh_token=refresh_token,
                            client_id=runtime_config.client_id,
                            file_lock=file_lock,
                        )

                    except Exception as exc:
                        if stop_event.is_set():
                            raise KeyboardInterrupt()
                        worker_log(log_queue, worker_id, f"Loi khi lay du lieu payment: {exc}", level="ERROR")
                        save_data(
                            _format_output_entry(data, LOGIN_ERROR, f"Loi khi lay du lieu payment: {exc}"),
                            file_lock,
                            runtime_config.output.error_file,
                            log_queue,
                        )
                        _clear_current()
                        continue
                finally:
                    try:
                        if session is not None:
                            session.close()
                    except Exception:
                        pass

                _clear_current()

            except KeyboardInterrupt:
                worker_log(log_queue, worker_id, "Nhan lenh STOP", level="INFO")

            except Exception as exc:
                if stop_event.is_set():
                    worker_log(log_queue, worker_id, "Dung trong luc dang xu ly account, dua vao stop.txt", level="INFO")
                else:
                    worker_log(log_queue, worker_id, f"Loi: {exc}", level="ERROR")
                    save_data(
                        _format_output_entry(data, LOGIN_ERROR, str(exc)),
                        file_lock,
                        runtime_config.output.error_file,
                        log_queue,
                    )
                    _clear_current()

            finally:
                if stop_event.is_set() and current_data:
                    _save_current_to_stop()
                    _clear_current()
                try:
                    run_or_stop(stop_event, sleep_seconds, rest_seconds, stop_event)
                except Exception:
                    pass

    except KeyboardInterrupt:
        worker_log(log_queue, worker_id, "Thoat", level="INFO")
    finally:
        _clear_current()
