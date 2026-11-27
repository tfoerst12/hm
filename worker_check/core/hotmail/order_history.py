import html
import re
from typing import Optional, Tuple
import requests

ORDERS_PAGE_URL = "https://account.microsoft.com/billing/orders?lang=en-US"
ORDERS_LIST_API = "https://account.microsoft.com/billing/orders/list"

META_REFRESH_RX = re.compile(r'content=[\"\']\d+;([^\"]+)[\"\']', re.IGNORECASE)
FORM_ACTION_RX = re.compile(r'action=[\"\']([^\"\']*)[\"\']', re.IGNORECASE)
FORM_INPUTS_RX = re.compile(r'<input[^>]*name=[\"\']([^\"\']*)[\"\'][^>]*value=[\"\']([^\"\']*)[\"\']', re.IGNORECASE)
RVT_RX = re.compile(r'name=[\"\']__RequestVerificationToken[\"\'][^>]*value=[\"\']([^\"\']*)[\"\']', re.IGNORECASE)
USER_MARKET_RX = re.compile(r'\"userMarket\"\s*:\s*\"([A-Z]{2})\"', re.IGNORECASE)


def get_order_history(
    session: requests.Session,
    user_agent: str,
    timeout_seconds: int = 15,
) -> Tuple[str, Optional[str], Optional[str]]:
    """
    Lay lich su order (Order History) tu account.microsoft.com cho tai khoan da dang nhap.
    Tra ve tuple: (orders_string, user_market, error_message).
    - orders_string: 'Orders = [Item1 (Total - Date), ...]' hoac 'Orders = []'
    - user_market: Ma quoc gia (VD: 'BR', 'US') neu tim thay trong session SSO
    - error_message: None neu thanh cong, hoac string loi neu xay ra van de
    """
    if session is None:
        return "Orders = []", None, "SESSION_IS_NONE"

    req_headers = {
        "User-Agent": user_agent,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Connection": "keep-alive",
    }

    user_market = None

    try:
        # Buoc 1: Goi GET toi trang billing orders
        r1 = session.get(ORDERS_PAGE_URL, headers=req_headers, timeout=timeout_seconds)
        
        # Buoc 2: Kiem tra meta refresh SSO
        refresh_match = META_REFRESH_RX.search(r1.text)
        page_html = r1.text
        
        if refresh_match:
            redirect_url = refresh_match.group(1).replace("&amp;", "&")
            r2 = session.get(redirect_url, headers=req_headers, timeout=timeout_seconds)
            
            # Buoc 3: Submit SSO form fmHF neu co
            act_match = FORM_ACTION_RX.search(r2.text)
            if act_match:
                post_url = act_match.group(1).replace("&amp;", "&")
                form_data = dict(FORM_INPUTS_RX.findall(r2.text))
                r3 = session.post(post_url, data=form_data, headers=req_headers, timeout=timeout_seconds)
                page_html = r3.text

        # Trích xuất userMarket neu co trong page html
        m_market = USER_MARKET_RX.search(page_html)
        if m_market:
            user_market = m_market.group(1).upper()

        # Buoc 4: Trich xuat token RequestVerificationToken
        rvt_match = RVT_RX.search(page_html)
        rvt = rvt_match.group(1) if rvt_match else ""

        # Buoc 5: Goi REST API /billing/orders/list
        api_headers = {
            "User-Agent": user_agent,
            "Referer": ORDERS_PAGE_URL,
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

        res = session.get(ORDERS_LIST_API, params=api_params, headers=api_headers, timeout=timeout_seconds)
        if res.status_code != 200:
            return "Orders = []", user_market, f"API_HTTP_{res.status_code}"

        data = res.json()
        raw_orders = data.get("orders", []) if isinstance(data, dict) else []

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

