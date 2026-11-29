"""
Module phan tich va xac dinh quoc gia cua tai khoan Microsoft / Hotmail.
Ho tro ket hop 3 nguon:
1. Dia chi thanh toan (payment billing country neu co the/bank)
2. Thong tin OpenID Connect userinfo / Regional settings (qua access_token)
3. Ten mien quoc gia ccTLD cua email (.es, .co.jp, .fr, .de, .ch, .br...)
"""

from __future__ import annotations
import re
from typing import Optional
import requests

# Bang tra cuu ten mien quoc gia pho bien
TLD_COUNTRY_MAP: dict[str, str] = {
    "jp": "JP", "co.jp": "JP", "ne.jp": "JP",
    "es": "ES",
    "de": "DE",
    "fr": "FR",
    "it": "IT",
    "ch": "CH",
    "uk": "GB", "co.uk": "GB",
    "br": "BR", "com.br": "BR",
    "ar": "AR", "com.ar": "AR",
    "mx": "MX", "com.mx": "MX",
    "tr": "TR", "com.tr": "TR",
    "tw": "TW", "com.tw": "TW",
    "au": "AU", "com.au": "AU",
    "ca": "CA",
    "nl": "NL",
    "pl": "PL",
    "se": "SE",
    "no": "NO",
    "fi": "FI",
    "dk": "DK",
    "be": "BE",
    "at": "AT",
    "cz": "CZ",
    "pt": "PT",
    "ru": "RU",
    "vn": "VN", "com.vn": "VN",
    "in": "IN", "co.in": "IN",
    "id": "ID", "co.id": "ID",
    "th": "TH", "co.th": "TH",
    "my": "MY", "com.my": "MY",
    "sg": "SG", "com.sg": "SG",
    "ph": "PH", "com.ph": "PH",
    "kr": "KR", "co.kr": "KR",
    "cl": "CL",
    "co": "CO",
    "pe": "PE",
    "nz": "NZ", "co.nz": "NZ",
    "za": "ZA", "co.za": "ZA",
    "sg": "SG",
    "hk": "HK", "com.hk": "HK",
}

# Regex trich xuat ma quoc gia 2 ky tu tu chuoi payment methods
PAYMENT_COUNTRY_REGEX = re.compile(r"-([A-Z]{2})\]", re.IGNORECASE)


def extract_country_from_payment_info(payment_info: Optional[str]) -> str:
    """Trich xuat quoc gia tu chuoi billing address cua Payment Methods."""
    text = str(payment_info or "").strip()
    if not text:
        return ""
    m = PAYMENT_COUNTRY_REGEX.search(text)
    if m:
        code = m.group(1).upper()
        if len(code) == 2 and code.isalpha():
            return code
    return ""


def extract_country_from_email_domain(email: str) -> str:
    """Trich xuat ma quoc gia tu phan mo rong ten mien email."""
    raw = str(email or "").strip().lower()
    if "@" not in raw:
        return ""
    domain = raw.split("@")[-1].strip()
    parts = domain.split(".")
    if len(parts) >= 3:
        two_tld = ".".join(parts[-2:])
        if two_tld in TLD_COUNTRY_MAP:
            return TLD_COUNTRY_MAP[two_tld]
    if len(parts) >= 2:
        one_tld = parts[-1]
        if one_tld in TLD_COUNTRY_MAP:
            return TLD_COUNTRY_MAP[one_tld]
    return ""


def _extract_country_from_locale(locale_value: Optional[str]) -> str:
    text = str(locale_value or "").strip().replace("_", "-")
    if "-" not in text:
        return ""
    country = text.split("-")[-1].strip().upper()
    if len(country) == 2 and country.isalpha():
        return country
    return ""


def _normalize_country_code(value: Optional[str]) -> str:
    code = str(value or "").strip().upper()
    if len(code) == 2 and code.isalpha() and code != "XX":
        return code
    return ""


def _query_graph_country_signals(access_token: Optional[str], timeout_seconds: int = 5) -> tuple[str, str]:
    """
    Tra ve (strict_country, ui_locale_fallback) trong 1 lan goi Graph API:
    - strict_country: country / usageLocation / defaultRegionalFormat / profile addresses
    - ui_locale_fallback: preferredLanguage / defaultDisplayLanguage
    """
    token = str(access_token or "").strip()
    if not token:
        return "", ""
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    }
    timeout = max(3, int(timeout_seconds or 5))
    ui_fallback = ""

    # 1. /v1.0/me: uu tien country / usageLocation thuc te truoc preferredLanguage
    try:
        r = requests.get(
            "https://graph.microsoft.com/v1.0/me?$select=country,usageLocation,preferredLanguage",
            headers=headers,
            timeout=timeout,
        )
        if r.status_code == 200:
            data = r.json()
            for key in ("country", "usageLocation"):
                val = _normalize_country_code(data.get(key))
                if val:
                    return val, ""
            ui_fallback = _extract_country_from_locale(data.get("preferredLanguage"))
    except Exception:
        pass

    # 2. /beta/me/settings/regionalAndLanguageSettings: uu tien defaultRegionalFormat truoc defaultDisplayLanguage
    try:
        r = requests.get(
            "https://graph.microsoft.com/beta/me/settings/regionalAndLanguageSettings",
            headers=headers,
            timeout=timeout,
        )
        if r.status_code == 200:
            doc = r.json()
            reg_fmt = doc.get("defaultRegionalFormat", {})
            reg_c = _extract_country_from_locale(
                reg_fmt.get("locale", "") if isinstance(reg_fmt, dict) else ""
            )
            if reg_c:
                return reg_c, ""
            if not ui_fallback:
                disp = doc.get("defaultDisplayLanguage", {})
                ui_fallback = _extract_country_from_locale(
                    disp.get("locale", "") if isinstance(disp, dict) else ""
                )
    except Exception:
        pass

    # 3. /beta/me/profile: dia chi khai bao trong ho so neu co
    try:
        r = requests.get(
            "https://graph.microsoft.com/beta/me/profile",
            headers=headers,
            timeout=timeout,
        )
        if r.status_code == 200:
            prof = r.json()
            for addr in prof.get("addresses", []) or []:
                if not isinstance(addr, dict):
                    continue
                detail = addr.get("detail") if isinstance(addr.get("detail"), dict) else {}
                c_addr = _normalize_country_code(
                    detail.get("countryOrRegion") or addr.get("countryOrRegion")
                )
                if c_addr:
                    return c_addr, ""
    except Exception:
        pass

    return "", ui_fallback


def _fetch_oidc_userinfo_country(access_token: Optional[str], timeout_seconds: int = 5) -> str:
    token = str(access_token or "").strip()
    if not token:
        return ""
    try:
        r = requests.get(
            "https://graph.microsoft.com/oidc/userinfo",
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": "application/json",
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            },
            timeout=max(3, int(timeout_seconds or 5)),
        )
        if r.status_code == 200:
            return _extract_country_from_locale(r.json().get("locale", ""))
    except Exception:
        pass
    return ""


def extract_country_from_token(
    access_token: Optional[str],
    timeout_seconds: int = 5,
    *,
    include_ui_locale_fallback: bool = True,
) -> str:
    strict_c, ui_c = _query_graph_country_signals(access_token, timeout_seconds=timeout_seconds)
    if strict_c:
        return strict_c
    if include_ui_locale_fallback:
        return ui_c or _fetch_oidc_userinfo_country(access_token, timeout_seconds=timeout_seconds)
    return ""


def resolve_account_country(
    email: str,
    access_token: Optional[str] = None,
    payment_info: Optional[str] = None,
    timeout_seconds: int = 5,
    session: Optional[requests.Session] = None,
    order_market: Optional[str] = None,
) -> str:
    """
    Xac dinh quoc gia thuc te cua tai khoan sau khi login theo thu tu uu tien:
    1. Dia chi thanh toan that cua the / ngan hang trong Microsoft Account (Billing Address)
    2. Thi truong tai khoan (userMarket tu account.microsoft.com)
    3. Du lieu ho so / vung thuc te tu Microsoft Graph (country, usageLocation, regionalFormat, addresses)
    4. Ten mien email ccTLD quoc gia (neu co nhu .co.jp, .fr, .de)
    5. Fallback ngon ngu giao dien (preferredLanguage / /oidc/userinfo) hoac UNKNOWN
    """
    _ = session
    # 1. Kiem tra dia chi thanh toan thuc te (chinh xac nhat tu payment instruments)
    c_pay = extract_country_from_payment_info(payment_info)
    if c_pay:
        return c_pay

    # 2. Kiem tra userMarket thuc te tu trang billing/orders cua Microsoft Account
    c_market = _normalize_country_code(order_market)
    if c_market:
        return c_market

    # 3. Goi Graph API ho so / regional format 1 lan duy nhat (tranh goi lap lai)
    c_strict, c_ui = _query_graph_country_signals(access_token, timeout_seconds=timeout_seconds)
    if c_strict:
        return c_strict

    # 4. Kiem tra qua ten mien email quoc gia dac thu (chi ap dung cho domain co ma quoc gia nhu .jp, .fr)
    c_domain = extract_country_from_email_domain(email)
    if c_domain:
        return c_domain

    # 5. Fallback cuoi cung theo locale/ngon ngu giao dien tu token
    if c_ui:
        return c_ui
    c_oidc = _fetch_oidc_userinfo_country(access_token, timeout_seconds=timeout_seconds)
    if c_oidc:
        return c_oidc

    return "UNKNOWN"

