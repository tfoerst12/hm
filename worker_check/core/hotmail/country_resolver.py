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


def extract_country_from_token(access_token: Optional[str], timeout_seconds: int = 5) -> str:
    """
    Goi truc tiep cac API ho so nguoi dung cua Microsoft qua access_token:
    1. /oidc/userinfo (OpenID Connect UserInfo - locale goc cua tai khoan)
    2. /v1.0/me (Microsoft Graph User Profile - country, usageLocation, preferredLanguage)
    3. /beta/me/settings/regionalAndLanguageSettings (Cai dat vung va ngon ngu hien thi)
    """
    token = str(access_token or "").strip()
    if not token:
        return ""
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    }
    timeout = max(3, int(timeout_seconds or 5))

    # 1. Thu endpoint /oidc/userinfo lay locale ho so goc cua Microsoft
    try:
        r = requests.get("https://graph.microsoft.com/oidc/userinfo", headers=headers, timeout=timeout)
        if r.status_code == 200:
            locale = str(r.json().get("locale", "")).strip().replace("_", "-")
            if "-" in locale:
                country = locale.split("-")[-1].strip().upper()
                if len(country) == 2 and country.isalpha():
                    return country
    except Exception:
        pass

    # 2. Thu endpoint /v1.0/me lay usageLocation hoac country khai bao trong profile
    try:
        r = requests.get(
            "https://graph.microsoft.com/v1.0/me?$select=country,usageLocation,preferredLanguage",
            headers=headers,
            timeout=timeout,
        )
        if r.status_code == 200:
            data = r.json()
            for key in ("country", "usageLocation"):
                val = str(data.get(key) or "").strip().upper()
                if len(val) == 2 and val.isalpha():
                    return val
            pref = str(data.get("preferredLanguage") or "").strip().replace("_", "-")
            if "-" in pref:
                country = pref.split("-")[-1].strip().upper()
                if len(country) == 2 and country.isalpha():
                    return country
    except Exception:
        pass

    # 3. Thu endpoint Regional & Language Settings
    try:
        r = requests.get(
            "https://graph.microsoft.com/beta/me/settings/regionalAndLanguageSettings",
            headers=headers,
            timeout=timeout,
        )
        if r.status_code == 200:
            doc = r.json()
            disp = doc.get("defaultDisplayLanguage", {})
            locale = str(disp.get("locale", "")).strip().replace("_", "-")
            if "-" in locale:
                country = locale.split("-")[-1].strip().upper()
                if len(country) == 2 and country.isalpha():
                    return country
            reg_fmt = doc.get("defaultRegionalFormat", {})
            reg_locale = str(reg_fmt.get("locale", "")).strip().replace("_", "-") if isinstance(reg_fmt, dict) else ""
            if "-" in reg_locale:
                country = reg_locale.split("-")[-1].strip().upper()
                if len(country) == 2 and country.isalpha():
                    return country
    except Exception:
        pass

    return ""


def resolve_account_country(
    email: str,
    access_token: Optional[str] = None,
    payment_info: Optional[str] = None,
    timeout_seconds: int = 5,
    session: Optional[requests.Session] = None,
) -> str:
    """
    Xac dinh quoc gia thuc te cua tai khoan sau khi login theo thu tu uu tien:
    1. Dia chi thanh toan that cua the / ngan hang trong Microsoft Account (Billing Address)
    2. Du lieu ho so nguoi dung truc tiep tu Microsoft Graph Profile API (/oidc/userinfo, /me, regional settings)
    3. Ten mien email ccTLD quoc gia (neu co nhu .co.jp, .fr, .ch) lam fallback cuoi
    4. UNKNOWN neu khong xac dinh duoc
    """
    # 1. Kiem tra dia chi thanh toan thuc te (chinh xac nhat tu payment instruments)
    c_pay = extract_country_from_payment_info(payment_info)
    if c_pay:
        return c_pay

    # 2. Goi truc tiep API ho so nguoi dung cua Microsoft qua access_token cua tai khoan vua login
    c_token = extract_country_from_token(access_token, timeout_seconds=timeout_seconds)
    if c_token:
        return c_token

    # 3. Kiem tra qua ten mien email quoc gia dac thu (chi ap dung cho domain co ma quoc gia nhu .jp, .fr)
    c_domain = extract_country_from_email_domain(email)
    if c_domain:
        return c_domain

    return "UNKNOWN"

