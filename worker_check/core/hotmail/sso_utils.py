"""Tien ich xu ly form HTML va User-Agent trinh duyet trong luong SSO Microsoft."""

from __future__ import annotations

import html
import re
from typing import Dict, Optional, Tuple
import urllib.parse

DEFAULT_FIREFOX_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:135.0) Gecko/20100101 Firefox/135.0"
)

_FORM_BLOCK_RX = re.compile(r"<form\b([^>]*)>(.*?)</form>", re.IGNORECASE | re.DOTALL)
_ATTR_ACTION_RX = re.compile(r'\baction=[\"\']([^\"\']*)[\"\']', re.IGNORECASE)
_INPUT_TAG_RX = re.compile(r"<input\b([^>]+)>", re.IGNORECASE)
_ATTR_NAME_RX = re.compile(r'\bname=[\"\']([^\"\']*)[\"\']', re.IGNORECASE)
_ATTR_VALUE_RX = re.compile(r'\bvalue=[\"\']([^\"\']*)[\"\']', re.IGNORECASE)


def normalize_browser_ua(user_agent: str | None) -> str:
    """Chuyen User-Agent Thunderbird sang Firefox tuong thich voi TLS fingerprint cua session."""
    ua = str(user_agent or "").strip()
    if not ua or "thunderbird" in ua.lower():
        return DEFAULT_FIREFOX_UA
    return ua


def extract_html_form_post(
    page_html: str | None,
    base_url: str,
    *,
    consent_yes: bool = False,
) -> Optional[Tuple[str, Dict[str, str]]]:
    """Trich xuat form action va tat ca input (khong phu thuoc thu tu name/value)."""
    for form_attrs, form_body in _FORM_BLOCK_RX.findall(page_html or ""):
        act_m = _ATTR_ACTION_RX.search(form_attrs)
        if not act_m:
            continue
        action = html.unescape(act_m.group(1).strip())
        if not action or "jsdisabled" in action.lower():
            continue
        post_url = urllib.parse.urljoin(base_url, action)
        inputs: Dict[str, str] = {}
        for inp_attrs in _INPUT_TAG_RX.findall(form_body):
            name_m = _ATTR_NAME_RX.search(inp_attrs)
            if not name_m:
                continue
            val_m = _ATTR_VALUE_RX.search(inp_attrs)
            inputs[html.unescape(name_m.group(1))] = html.unescape(val_m.group(1)) if val_m else ""
        if consent_yes and ("consent" in post_url.lower() or "update?mkt=" in post_url.lower()):
            inputs["ucaction"] = "Yes"
        if inputs or "complete" in post_url.lower():
            return post_url, inputs
    return None
