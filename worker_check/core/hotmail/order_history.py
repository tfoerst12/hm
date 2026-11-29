import html
import re
from typing import Dict, Optional, Tuple
import urllib.parse
import requests

from .sso_utils import extract_html_form_post, normalize_browser_ua

ORDERS_PAGE_URL = "https://account.microsoft.com/billing/orders?lang=en-US"
ORDERS_LIST_API = "https://account.microsoft.com/billing/orders/list"

META_REFRESH_RX = re.compile(
    r'<meta[^>]+http-equiv=[\"\']?refresh[\"\']?[^>]+content=[\"\']\s*\d+\s*;\s*(?:url\s*=\s*)?([^\"\'>]+)',
    re.IGNORECASE,
)
RVT_RX = re.compile(r'name=[\"\']__RequestVerificationToken[\"\'][^>]*value=[\"\']([^\"\']*)[\"\']', re.IGNORECASE)
RVT_ALT_RX = re.compile(r'value=[\"\']([^\"\']*)[\"\'][^>]*name=[\"\']__RequestVerificationToken[\"\']', re.IGNORECASE)
USER_MARKET_RX = re.compile(r'\"userMarket\"\s*:\s*\"([A-Z]{2})\"', re.IGNORECASE)


def _inject_login_hint(url: str, email: str) -> str:
    if not email:
        return url
    parsed = urllib.parse.urlparse(url)
    host = (parsed.hostname or "").lower()
    if "login.microsoftonline.com" not in host or "/authorize" not in parsed.path.lower():
        return url
    qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
    if "login_hint" in qs:
        return url
    sep = "&" if parsed.query else "?"
    return f"{url}{sep}login_hint={urllib.parse.quote(email)}"


def _complete_orders_sso(
    session: requests.Session,
    req_headers: Dict[str, str],
    timeout_seconds: int,
    email: str = "",
) -> Tuple[str, str]:
    """Theo doi chuyen huong OAuth2 / fmHF nhieu buoc tu billing/orders qua login.live.com."""
    current_url = ORDERS_PAGE_URL
    page_html = ""
    method = "GET"
    post_data: Optional[Dict[str, str]] = None

    for _ in range(10):
        if method == "POST":
            resp = session.post(
                current_url,
                data=post_data or {},
                headers=req_headers,
                timeout=timeout_seconds,
                allow_redirects=False,
            )
            method = "GET"
            post_data = None
        else:
            resp = session.get(
                current_url,
                headers=req_headers,
                timeout=timeout_seconds,
                allow_redirects=False,
            )

        page_html = str(resp.text or "")
        location = resp.headers.get("Location")
        if location and resp.status_code in (301, 302, 303, 307, 308):
            next_url = urllib.parse.urljoin(current_url, location.strip())
            current_url = _inject_login_hint(next_url, email)
            continue

        form_res = extract_html_form_post(page_html, current_url)
        if form_res is not None:
            current_url, post_data = form_res
            method = "POST"
            continue

        refresh_m = META_REFRESH_RX.search(page_html)
        if refresh_m:
            cand_url = html.unescape(refresh_m.group(1).strip())
            if cand_url and "jsdisabled" not in cand_url.lower():
                current_url = _inject_login_hint(urllib.parse.urljoin(current_url, cand_url), email)
                continue

        break

    return page_html, current_url


def _get_order_history_once(
    session: requests.Session,
    user_agent: str,
    timeout_seconds: int = 15,
    email: str = "",
) -> Tuple[str, Optional[str], Optional[str]]:
    if session is None:
        return "Orders = []", None, "SESSION_IS_NONE"

    clean_ua = normalize_browser_ua(user_agent)
    order_timeout = max(15, min(int(timeout_seconds or 15), 25))
    req_headers = {
        "User-Agent": clean_ua,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
    }

    user_market = None

    try:
        page_html, landed_url = _complete_orders_sso(
            session,
            req_headers,
            timeout_seconds=order_timeout,
            email=str(email or "").strip(),
        )

        m_market = USER_MARKET_RX.search(page_html)
        if m_market:
            user_market = m_market.group(1).upper()

        rvt_match = RVT_RX.search(page_html) or RVT_ALT_RX.search(page_html)
        rvt = rvt_match.group(1) if rvt_match else ""

        api_headers = {
            "User-Agent": clean_ua,
            "Referer": landed_url or ORDERS_PAGE_URL,
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "en-US,en;q=0.9",
            "X-Requested-With": "XMLHttpRequest",
            "__RequestVerificationToken": rvt,
            "operation": "getOrders",
        }

        api_params = {
            "period": "AllTime",
            "orderTypeFilter": "All",
            "filterChangeCount": "0",
            "isInD365Orders": "true",
            "isPiDetailsRequired": "true",
            "timeZoneOffsetMinutes": "0",
            "lang": "en-US",
        }

        res = session.get(
            ORDERS_LIST_API,
            params=api_params,
            headers=api_headers,
            timeout=order_timeout,
            allow_redirects=False,
        )
        if res.status_code in (301, 302, 303, 307, 308):
            return "Orders = []", user_market, f"ORDERS_AUTH_REDIRECT_{res.status_code}"
        if res.status_code != 200:
            return "Orders = []", user_market, f"API_HTTP_{res.status_code}"

        try:
            data = res.json()
        except Exception:
            return "Orders = []", user_market, "ORDERS_NON_JSON_RESPONSE"

        if isinstance(data, dict):
            raw_orders = data.get("orders") or data.get("Orders") or []
        elif isinstance(data, list):
            raw_orders = data
        else:
            raw_orders = []

        if not raw_orders:
            return "Orders = []", user_market, None

        formatted_items = []
        for o in raw_orders:
            date_str = str(o.get("localSubmittedDate") or o.get("orderDate") or "").strip()
            total_str = str(o.get("localTotal") or o.get("total") or "").strip()
            items = o.get("items", [])

            if items:
                for it in items:
                    title = str(it.get("localTitle") or it.get("description") or "Unknown").strip()
                    price = str(it.get("totalListPrice") or it.get("itemTotal") or total_str).strip()
                    if price and date_str:
                        formatted_items.append(f"{title} ({price} - {date_str})")
                    elif price:
                        formatted_items.append(f"{title} ({price})")
                    elif date_str:
                        formatted_items.append(f"{title} ({date_str})")
                    else:
                        formatted_items.append(title)
            else:
                if total_str and date_str:
                    formatted_items.append(f"Order ({total_str} - {date_str})")
                elif total_str:
                    formatted_items.append(f"Order ({total_str})")

        orders_res_text = f"Orders = [{', '.join(formatted_items)}]"
        return orders_res_text, user_market, None

    except Exception as exc:
        return "Orders = []", user_market, str(exc)


def get_order_history(
    session: requests.Session,
    user_agent: str,
    timeout_seconds: int = 15,
    email: str = "",
) -> Tuple[str, Optional[str], Optional[str]]:
    """
    Lay lich su order (Order History) tu account.microsoft.com cho tai khoan da dang nhap.
    Tra ve tuple: (orders_string, user_market, error_message).
    """
    orders_text, user_market, err = _get_order_history_once(
        session,
        user_agent,
        timeout_seconds=timeout_seconds,
        email=email,
    )
    if err is None:
        return orders_text, user_market, None

    original_proxies = dict(getattr(session, "proxies", {}) or {})
    if not original_proxies:
        return orders_text, user_market, err

    try:
        session.proxies.clear()
        r_orders, r_market, r_err = _get_order_history_once(
            session,
            user_agent,
            timeout_seconds=timeout_seconds,
            email=email,
        )
    finally:
        session.proxies.clear()
        session.proxies.update(original_proxies)

    if r_err is None:
        return r_orders, (r_market or user_market), None
    return orders_text, (user_market or r_market), err

