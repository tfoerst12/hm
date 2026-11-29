import html
import re
import time
from datetime import datetime, timezone
from typing import Any
import urllib.parse

import requests

from .sso_utils import DEFAULT_FIREFOX_UA, extract_html_form_post, normalize_browser_ua

EMAIL_REGEX = re.compile(
    r"^(?!.*[._-]{2})[a-zA-Z0-9][a-zA-Z0-9._-]*@[a-zA-Z0-9-]+(\.[a-zA-Z]{2,})+$"
)
ACCESS_TOKEN_RX = re.compile(r"access_token=([^&\"'\s<]+)", re.I)
AMC_MS_CV_RX = re.compile(r"AMC-MS-CV=([^;]+)", re.I)

LOGIN_INLINE_CONNECT = (
    "https://login.live.com/ppsecure/InlineConnect.srf"
    "?id=80604&platform=iOS2.3.2.171218&client_id=ios-app://com.microsoft.smartglass"
    "&cobrandid=90011&fl=dob,phone2"
)
OUTLOOK_OWA = "https://outlook.live.com/owa/0/"
ACCOUNT_MICROSOFT = "https://account.microsoft.com/"
OAUTH_AUTHORIZE_BASE = "https://login.live.com/oauth20_authorize.srf"
PAYMENT_INSTRUMENTS_EX = "https://paymentinstruments.mp.microsoft.com/v6.0/users/me/paymentInstrumentsEx"
PAYMENT_INSTRUMENTS_HOST = "paymentinstruments.mp.microsoft.com"
PAYMENT_INFO_DELEGATE_CLIENT_ID = "000000000004773A"
PAYMENT_INFO_DELEGATE_SCOPE = "PIFD.Read PIFD.Create PIFD.Update PIFD.Delete"
PAYMENT_INFO_DELEGATE_REDIRECT_URI = "https://account.microsoft.com/auth/complete-silent-delegate-auth"
PAYMENT_DEFAULT_USER_AGENT = DEFAULT_FIREFOX_UA


def sleep_seconds(seconds: int, stop_event):
    for _ in range(max(0, int(seconds))):
        if stop_event.is_set():
            return
        time.sleep(1)


def run_or_stop(stop_event, func, *args, **kwargs):
    if stop_event.is_set():
        return None
    try:
        return func(*args, **kwargs)
    except KeyboardInterrupt:
        raise


def is_email_format_valid(email: str) -> bool:
    return bool(EMAIL_REGEX.match(email))


def get_onedrive_quota(access_token: str, timeout_seconds: int):
    url = "https://graph.microsoft.com/v1.0/me/drive"
    headers = {"Authorization": f"Bearer {access_token}"}
    response = requests.get(url, headers=headers, timeout=timeout_seconds)

    if response.status_code != 200:
        return None, f"HTTP {response.status_code}: {response.text}"

    data = response.json()
    quota = data.get("quota")
    if not quota:
        return None, "NO_QUOTA"

    return {
        "total": quota.get("total", 0),
        "used": quota.get("used", 0),
        "remaining": quota.get("remaining", 0),
        "state": quota.get("state"),
    }, None


def get_preferred_language(access_token: str, timeout_seconds: int):
    url = "https://graph.microsoft.com/v1.0/me?$select=preferredLanguage"
    headers = {"Authorization": f"Bearer {access_token}"}
    try:
        response = requests.get(url, headers=headers, timeout=timeout_seconds)
    except Exception as exc:
        return None, str(exc)

    if response.status_code != 200:
        return None, f"HTTP {response.status_code}: {response.text}"

    try:
        data = response.json()
    except Exception:
        return None, "INVALID_JSON"

    preferred_language = str(data.get("preferredLanguage", "")).strip()
    if not preferred_language:
        return None, "NO_PREFERRED_LANGUAGE"
    return preferred_language, None


def get_total_mail_count(access_token: str, timeout_seconds: int):
    url = "https://graph.microsoft.com/v1.0/me/messages/$count"
    headers = {
        "Authorization": f"Bearer {access_token}",
        "ConsistencyLevel": "eventual",
    }
    try:
        response = requests.get(url, headers=headers, timeout=timeout_seconds)
    except Exception as exc:
        return None, str(exc)

    if response.status_code != 200:
        return None, f"HTTP {response.status_code}: {response.text}"

    raw_text = str(response.text or "").strip()
    if not raw_text:
        return None, "EMPTY_COUNT"

    try:
        count = int(raw_text)
    except Exception:
        return None, f"INVALID_COUNT: {raw_text}"

    return count, None


def bytes_to_gb(value: int):
    return round(value / (1024 ** 3), 2)


def _build_html_headers(user_agent: str, referer: str | None = None) -> dict[str, str]:
    headers = {
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "User-Agent": user_agent,
    }
    if referer:
        headers["Referer"] = referer
    return headers


def _extract_amc_ms_cv(response: requests.Response) -> str | None:
    raw = response.headers.get("Set-Cookie")
    if raw:
        match = AMC_MS_CV_RX.search(raw)
        if match:
            return match.group(1).strip()

    cookies_obj = getattr(response, "cookies", None)
    if cookies_obj is not None:
        if hasattr(cookies_obj, "items"):
            for k, v in cookies_obj.items():
                if str(k).lower() == "amc-ms-cv" and v:
                    return str(v).strip()
        for cookie in cookies_obj:
            name = getattr(cookie, "name", None)
            value = getattr(cookie, "value", None)
            if name and str(name).lower() == "amc-ms-cv" and value:
                return str(value).strip()

    return None


def _expand_token_search_candidates(source: str) -> list[str]:
    candidates = [source]
    html_decoded = html.unescape(source)
    if html_decoded != source:
        candidates.append(html_decoded)
    try:
        url_decoded = requests.utils.unquote(source)
    except Exception:
        url_decoded = None
    if url_decoded and url_decoded not in candidates:
        candidates.append(url_decoded)
    return candidates


def _try_extract_access_token(*sources: str | None) -> str | None:
    for source in sources:
        if not source:
            continue
        for candidate in _expand_token_search_candidates(source):
            match = ACCESS_TOKEN_RX.search(candidate)
            if match:
                return requests.utils.unquote(match.group(1))
    return None


def _session_get_with_retry(
    session: requests.Session,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    timeout_seconds: int = 10,
    attempts: int = 2,
    retry_statuses: set[int] | None = None,
) -> requests.Response:
    last_exc = None
    response = None
    retryable_statuses = set(retry_statuses or {401, 403, 408, 429, 500, 502, 503, 504})
    max_attempts = max(1, int(attempts))

    for attempt in range(max_attempts):
        try:
            response = session.get(url, headers=headers, timeout=timeout_seconds)
        except Exception as exc:
            last_exc = exc
            if attempt + 1 >= max_attempts:
                raise
            time.sleep(0.35 * (attempt + 1))
            continue

        if response.status_code not in retryable_statuses or attempt + 1 >= max_attempts:
            return response
        time.sleep(0.35 * (attempt + 1))

    if response is not None:
        return response
    if last_exc is not None:
        raise last_exc
    raise RuntimeError("SESSION_GET_FAILED")


def _run_delegate_authorize_flow(
    session: requests.Session,
    start_url: str,
    user_agent: str,
    timeout_seconds: int,
) -> tuple[str | None, str | None, str]:
    """Theo doi redirect thu cong va xu ly form fmHF/consent de lay PIFD delegate access_token."""
    current_url = start_url
    method = "GET"
    post_data: dict[str, str] | None = None
    last_error = "PAYMENT_ACCESS_TOKEN_MISSING"

    for _ in range(8):
        headers = _build_html_headers(user_agent, ACCOUNT_MICROSOFT)
        if method == "POST":
            resp = session.post(
                current_url,
                data=post_data or {},
                headers=headers,
                timeout=timeout_seconds,
                allow_redirects=False,
            )
            method = "GET"
            post_data = None
        else:
            resp = session.get(
                current_url,
                headers=headers,
                timeout=timeout_seconds,
                allow_redirects=False,
            )

        location = resp.headers.get("Location")
        access_token = _try_extract_access_token(
            getattr(resp, "url", None),
            location,
            resp.text,
        )
        if access_token:
            return access_token, _extract_amc_ms_cv(resp), ""

        if location and resp.status_code in (301, 302, 303, 307, 308):
            next_url = urllib.parse.urljoin(current_url, location.strip())
            if "error=" in next_url.lower():
                last_error = f"OAUTH_REDIRECT_ERROR: {next_url.split('#', 1)[-1][:120]}"
                return None, None, last_error
            current_url = next_url
            continue

        form_res = extract_html_form_post(resp.text, current_url, consent_yes=True)
        if form_res is not None:
            current_url, post_data = form_res
            method = "POST"
            continue

        last_error = f"PAYMENT_ACCESS_TOKEN_MISSING_HTTP_{resp.status_code}"
        break

    return None, None, last_error


def _fetch_payment_delegate_access_token(
    session: requests.Session,
    user_agent: str,
    timeout_seconds: int,
    email: str = "",
) -> tuple[str | None, str | None]:
    base_params = (
        f"client_id={requests.utils.quote(PAYMENT_INFO_DELEGATE_CLIENT_ID, safe='')}"
        f"&response_type=token"
        f"&scope={requests.utils.quote(PAYMENT_INFO_DELEGATE_SCOPE, safe='')}"
        f"&redirect_uri={requests.utils.quote(PAYMENT_INFO_DELEGATE_REDIRECT_URI, safe='')}"
    )
    hint_param = f"&login_hint={requests.utils.quote(email, safe='')}" if email else ""
    candidate_uris = (
        f"{OAUTH_AUTHORIZE_BASE}?{base_params}&prompt=none{hint_param}",
        f"{OAUTH_AUTHORIZE_BASE}?{base_params}{hint_param}",
    )
    last_error = "PAYMENT_ACCESS_TOKEN_MISSING"

    for uri in candidate_uris:
        try:
            access_token, amc_ms_cv, flow_err = _run_delegate_authorize_flow(
                session,
                uri,
                user_agent,
                timeout_seconds,
            )
            if access_token:
                return access_token, amc_ms_cv
            if flow_err:
                last_error = flow_err
        except Exception as exc:
            last_error = str(exc)

    return None, last_error


def _get_value(value: Any, name: str) -> Any:
    if not isinstance(value, dict):
        return None
    for key, item in value.items():
        if key.lower() == name.lower():
            return item
    return None


def _get_object(value: Any, name: str) -> dict[str, Any] | None:
    item = _get_value(value, name)
    return item if isinstance(item, dict) else None


def _get_string(value: Any, name: str) -> str | None:
    item = _get_value(value, name)
    if isinstance(item, str):
        return item
    if isinstance(item, (int, float)):
        return str(item)
    return None


def _get_decimal(value: Any, name: str) -> float | None:
    item = _get_value(value, name)
    if isinstance(item, (int, float)):
        return float(item)
    return None


def _normalize_segment_value(value: Any) -> str:
    if value is None:
        return ""
    return str(value).replace("\r", " ").replace("\n", " ").replace('"', "").strip()


def _normalize_segment_token(value: str | None) -> str:
    normalized = _normalize_segment_value(value)
    return normalized.replace("_", "-") if normalized else ""


def _build_segment(*parts: Any) -> str:
    values: list[str] = []
    for part in parts:
        normalized = _normalize_segment_value(part)
        if normalized:
            values.append(normalized)
    return "-".join(values)


def _normalize_payment_method_type(value: str | None) -> str:
    normalized = _normalize_segment_token(value)
    lower = normalized.lower()
    if "paypal" in lower:
        return "paypal"
    if "ach" in lower:
        return "ach"
    return normalized


def _is_card_payment(payment_method_group: str | None, payment_method_family: str | None, card_type: str | None) -> bool:
    if card_type and card_type.strip():
        return True
    if (payment_method_group or "").strip().lower() == "credit_or_debit_card":
        return True
    if (payment_method_family or "").strip().lower() == "credit_card":
        return True
    return False


def _build_card_segment(payment_method: dict[str, Any], details: dict[str, Any]) -> str:
    address = _get_object(details, "address") or {}
    return _build_segment(
        _normalize_payment_method_type(_get_string(payment_method, "paymentMethodType")),
        _normalize_segment_token(_get_string(details, "cardType")),
        _get_string(details, "expiryMonth"),
        _get_string(details, "expiryYear"),
        _get_string(details, "accountHolderName"),
        _get_string(address, "address_line1"),
        _get_string(address, "city"),
        _get_string(address, "region"),
        _get_string(address, "postal_code"),
        _get_string(address, "country"),
    )


def _format_named_value(name: str, value: str | None) -> str:
    normalized = _normalize_segment_value(value)
    return f"{name}: {normalized}" if normalized else ""


def _try_build_paypal_segment(payment_method: dict[str, Any], details: dict[str, Any]) -> str | None:
    payment_method_type = _get_string(payment_method, "paymentMethodType")
    if "paypal" not in (payment_method_type or "").lower():
        return None

    display = _get_object(payment_method, "display") or {}
    return _build_segment(
        _normalize_payment_method_type(payment_method_type),
        _normalize_segment_token(_get_string(payment_method, "paymentMethodFamily")),
        _normalize_segment_value(_get_string(display, "name")),
        _format_named_value("email", _get_string(details, "email")),
    ) or None


def _try_build_bank_account_segment(payment_method: dict[str, Any], details: dict[str, Any]) -> str | None:
    payment_method_type = _get_string(payment_method, "paymentMethodType")
    if "ach" not in (payment_method_type or "").lower():
        return None

    display = _get_object(payment_method, "display") or {}
    address = _get_object(details, "address") or {}
    return _build_segment(
        _normalize_payment_method_type(payment_method_type),
        _get_string(display, "name"),
        _get_string(details, "bankAccountType"),
        _get_string(details, "bankName"),
        _get_string(details, "bankCode"),
        _get_string(details, "accountHolderName"),
        _get_string(address, "address_line1"),
        _get_string(address, "address_line2"),
        _get_string(address, "city"),
        _get_string(address, "country"),
        _get_string(address, "postal_code"),
        _get_string(address, "region"),
    ) or None


def _try_build_stored_value_segment(payment_method: dict[str, Any], details: dict[str, Any]) -> str | None:
    if (_get_string(payment_method, "paymentMethodType") or "").lower() != "stored_value":
        return None

    balance = _get_decimal(details, "balance")
    if balance is None or balance <= 0:
        return None

    return _build_segment(
        "stored_value",
        f"{balance:.2f}",
        _normalize_segment_token(_get_string(details, "currency")),
    ) or None


def _did_fetch_payment_succeed(payment_info: str | None, payment_err: str | None) -> bool:
    if payment_err:
        return False
    text = str(payment_info or "").strip().upper()
    if not text:
        return False
    return "RESULT_STATUS: FETCH_ERROR" not in text


def _get_payment_methods_once(
    session: requests.Session,
    user_agent: str,
    timeout_seconds: int,
    email: str = "",
):
    failure_result = "Payment Methods = [] | RESULT_STATUS: FETCH_ERROR"
    try:
        payment_user_agent = normalize_browser_ua(user_agent)
        payment_timeout = min(max(12, int(timeout_seconds or 15)), 20)

        access_token, amc_ms_cv = _fetch_payment_delegate_access_token(
            session,
            payment_user_agent,
            payment_timeout,
            email=email,
        )
        if not access_token:
            return failure_result, amc_ms_cv or "PAYMENT_ACCESS_TOKEN_MISSING"

        headers = {
            "User-Agent": payment_user_agent,
            "Pragma": "no-cache",
            "Accept": "application/json",
            "Accept-Language": "en-US,en;q=0.9",
            "Authorization": f'MSADELEGATE1.0="{access_token}"',
            "Origin": ACCOUNT_MICROSOFT.rstrip("/"),
            "Referer": ACCOUNT_MICROSOFT,
            "Sec-Fetch-Dest": "empty",
            "Sec-Fetch-Mode": "cors",
            "Sec-Fetch-Site": "same-site",
            "Content-Type": "application/json",
        }
        if amc_ms_cv:
            headers["ms-cV"] = amc_ms_cv

        response = _session_get_with_retry(
            session,
            f"{PAYMENT_INSTRUMENTS_EX}?status=active&language=en-US",
            headers=headers,
            timeout_seconds=payment_timeout,
            attempts=2,
        )
        if response.status_code in {401, 403}:
            access_token, amc_ms_cv = _fetch_payment_delegate_access_token(
                session,
                payment_user_agent,
                payment_timeout,
                email=email,
            )
            if access_token:
                headers["Authorization"] = f'MSADELEGATE1.0="{access_token}"'
                if amc_ms_cv:
                    headers["ms-cV"] = amc_ms_cv
                response = _session_get_with_retry(
                    session,
                    f"{PAYMENT_INSTRUMENTS_EX}?status=active&language=en-US",
                    headers=headers,
                    timeout_seconds=payment_timeout,
                    attempts=2,
                )
        if not response.ok:
            snippet = str(response.text or "").strip().replace("\r", " ").replace("\n", " ")
            if len(snippet) > 220:
                snippet = snippet[:220] + "..."
            details = f"PAYMENT_HTTP_{response.status_code}"
            if snippet:
                details += f" | BODY={snippet}"
            return failure_result, details

        try:
            doc = response.json()
        except Exception as exc:
            snippet = str(response.text or "").strip().replace("\r", " ").replace("\n", " ")
            if len(snippet) > 220:
                snippet = snippet[:220] + "..."
            details = f"PAYMENT_INVALID_JSON: {exc}"
            if snippet:
                details += f" | BODY={snippet}"
            return failure_result, details

        if isinstance(doc, list):
            payment_items = doc
        elif isinstance(doc, dict) and isinstance(doc.get("paymentInstruments"), list):
            payment_items = doc.get("paymentInstruments") or []
        else:
            return failure_result, f"PAYMENT_UNEXPECTED_PAYLOAD_TYPE: {type(doc).__name__}"

        stored_value_segments: list[str] = []
        segments: list[str] = []
        now_floor = datetime.now(timezone.utc).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        saw_exp_info = False
        all_expired = True
        has_active_non_card_payment_method = False

        for payment_item in payment_items:
            if not isinstance(payment_item, dict):
                continue

            status = _get_string(payment_item, "status")
            if not status or status.lower() != "active":
                continue

            payment_method = _get_object(payment_item, "paymentMethod")
            if not payment_method:
                continue

            method_type = _get_string(payment_method, "paymentMethodType")
            is_stored_value = (method_type or "").lower() == "stored_value"
            if not is_stored_value:
                props = _get_object(payment_method, "properties")
                user_managed = isinstance(props.get("userManaged") if props else None, bool) and bool(props["userManaged"])
                if not user_managed:
                    continue

            group = _get_string(payment_method, "paymentMethodGroup")
            family = _get_string(payment_method, "paymentMethodFamily")
            display = _get_object(payment_method, "display")
            display_name = _get_string(display, "name") if display else ""

            is_card_payment_method = _is_card_payment(group, family, None)
            card_segment = None
            details = _get_object(payment_item, "details")
            if details:
                if is_stored_value:
                    stored_value_segment = _try_build_stored_value_segment(payment_method, details)
                    if stored_value_segment:
                        stored_value_segments.append(stored_value_segment)
                    continue

                card_type = _get_string(details, "cardType")
                is_card_payment_method = _is_card_payment(group, family, card_type)

                month = _get_string(details, "expiryMonth")
                year = _get_string(details, "expiryYear")
                if is_card_payment_method and month and year:
                    saw_exp_info = True
                    try:
                        month_int = int(month)
                        year_int = int(year)
                        if year_int < 100:
                            year_int += 2000
                        if 1 <= month_int <= 12 and year_int >= 1000:
                            if month_int == 12:
                                next_month = datetime(year_int + 1, 1, 1, tzinfo=timezone.utc)
                            else:
                                next_month = datetime(year_int, month_int + 1, 1, tzinfo=timezone.utc)
                            if next_month > now_floor:
                                all_expired = False
                    except Exception:
                        pass

                if is_card_payment_method:
                    card_segment = _build_card_segment(payment_method, details)

                if not card_segment:
                    paypal_segment = _try_build_paypal_segment(payment_method, details)
                    if paypal_segment:
                        has_active_non_card_payment_method = True
                        segments.append(paypal_segment)
                        continue

                    bank_segment = _try_build_bank_account_segment(payment_method, details)
                    if bank_segment:
                        has_active_non_card_payment_method = True
                        segments.append(bank_segment)
                        continue

            if card_segment:
                segments.append(card_segment)
                continue

            method_type = _normalize_segment_token(method_type)
            family = _normalize_segment_token(family)
            display_name = _normalize_segment_value(display_name)
            if not any([method_type, family, display_name]):
                continue

            if not is_card_payment_method:
                has_active_non_card_payment_method = True
            segments.append(_build_segment(method_type, family, display_name))

        all_segments = [*stored_value_segments, *segments]
        if not all_segments:
            return "Payment Methods = []", None

        payment_info = "Payment Methods = [" + " / ".join(all_segments) + "]"
        if saw_exp_info and all_expired and not has_active_non_card_payment_method:
            payment_info += " | RESULT_STATUS: ACCOUNT_EXPIRED_CARD"
        elif len(segments) == 0:
            payment_info += " | RESULT_STATUS: NO_PAYMENT_METHOD"
        else:
            payment_info += " | RESULT_STATUS: SUCCESS"
        return payment_info, None
    except Exception as exc:
        return failure_result, f"PAYMENT_EXCEPTION: {exc}"


def get_payment_methods(
    session: requests.Session,
    user_agent: str,
    timeout_seconds: int,
    email: str = "",
):
    payment_info, payment_err = _get_payment_methods_once(
        session,
        user_agent,
        timeout_seconds,
        email=email,
    )
    if _did_fetch_payment_succeed(payment_info, payment_err):
        return payment_info, payment_err

    original_proxies = dict(getattr(session, "proxies", {}) or {})
    if not original_proxies:
        return payment_info, payment_err

    try:
        session.proxies.clear()
        retry_payment_info, retry_payment_err = _get_payment_methods_once(
            session,
            user_agent,
            timeout_seconds,
            email=email,
        )
    finally:
        session.proxies.clear()
        session.proxies.update(original_proxies)

    if _did_fetch_payment_succeed(retry_payment_info, retry_payment_err):
        return retry_payment_info, retry_payment_err

    if payment_err and retry_payment_err and retry_payment_err != payment_err:
        return payment_info, f"{payment_err} | DIRECT_RETRY_FAILED: {retry_payment_err}"
    if payment_err:
        return payment_info, payment_err
    return retry_payment_info, retry_payment_err
