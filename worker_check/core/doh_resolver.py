from __future__ import annotations

import os
import re
import urllib.parse
from typing import Optional
import requests

# Danh sach cac may chu DNS-over-HTTPS doc lap khong phu thuoc DNS he dieu hanh
_CLOUDFLARE_DOH = "https://1.1.1.1/dns-query"
_GOOGLE_DOH = "https://8.8.8.8/resolve"

# Cac ten mien can duoc kiem tra tinh toan ven
_PROTECTED_DOMAINS = [
    "toolmmovip.indevs.in",
    "shopmmo.com",
    "auth.shopmmo.com",
    "api.shopmmo.com",
]

_DOH_CACHE: dict[str, str] = {}


def check_hosts_file_tampered() -> Optional[str]:
    """
    Kiem tra file C:\\Windows\\System32\\drivers\\etc\\hosts xem co dong nao co tinh
    chuyen huong ten mien cua he thong ve 127.0.0.1 hoac IP gia mao hay khong.
    """
    if os.name != "nt":
        return None

    hosts_path = r"C:\Windows\System32\drivers\etc\hosts"
    if not os.path.exists(hosts_path):
        return None

    try:
        with open(hosts_path, "r", encoding="utf-8", errors="ignore") as f:
            lines = f.readlines()

        for line in lines:
            line_clean = line.strip()
            # Bo qua dong chu thich
            if not line_clean or line_clean.startswith("#"):
                continue

            for domain in _PROTECTED_DOMAINS:
                # Kiem tra neu dong chua domain voi ip chuyen huong
                pattern = rf"^\s*([0-9a-fA-F\.\:]+)\s+.*?\b{re.escape(domain)}\b"
                match = re.search(pattern, line_clean, re.IGNORECASE)
                if match:
                    ip = match.group(1).strip()
                    return f"Phat hien file hosts bi sua doi chuyen huong {domain} ve {ip}"
    except Exception:
        pass

    return None


def resolve_doh(domain: str, timeout_seconds: float = 3.0) -> Optional[str]:
    """
    Phan giai IP cua ten mien truc tiep qua Cloudflare hoac Google DoH.
    Bo qua hoan toan DNS cache va file hosts cua Windows.
    """
    domain = domain.strip().lower()
    if domain in _DOH_CACHE:
        return _DOH_CACHE[domain]

    # Thu Cloudflare DoH truoc
    try:
        headers = {"Accept": "application/dns-json", "User-Agent": "TFH-DoH/1.0"}
        url = f"{_CLOUDFLARE_DOH}?name={urllib.parse.quote(domain)}&type=A"
        resp = requests.get(
            url,
            headers=headers,
            timeout=timeout_seconds,
            proxies={"http": None, "https": None},
        )
        if resp.status_code == 200:
            data = resp.json()
            answers = data.get("Answer", [])
            for ans in answers:
                if ans.get("type") == 1 and ans.get("data"):
                    ip = str(ans.get("data")).strip()
                    _DOH_CACHE[domain] = ip
                    return ip
    except Exception:
        pass

    # Thu Google DoH du phong
    try:
        url = f"{_GOOGLE_DOH}?name={urllib.parse.quote(domain)}&type=A"
        resp = requests.get(
            url,
            timeout=timeout_seconds,
            proxies={"http": None, "https": None},
        )
        if resp.status_code == 200:
            data = resp.json()
            answers = data.get("Answer", [])
            for ans in answers:
                if ans.get("type") == 1 and ans.get("data"):
                    ip = str(ans.get("data")).strip()
                    _DOH_CACHE[domain] = ip
                    return ip
    except Exception:
        pass

    return None


def create_secure_session() -> requests.Session:
    """
    Tao phien HTTP ket noi truc tiep bo qua proxy he thong chong sniffer.
    """
    session = requests.Session()
    session.trust_env = False
    session.proxies = {"http": None, "https": None}
    return session
