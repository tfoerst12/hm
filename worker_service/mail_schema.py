"""Định nghĩa schema SQLite và hàm tiện ích xử lý nội dung email cho worker_service."""

from __future__ import annotations

import html as html_lib
import json
import re
import zlib
from typing import Any, Dict, List

_TAG_RE = re.compile(r"<[^>]+>")
_STYLE_SCRIPT_RE = re.compile(r"<(script|style)[^>]*>.*?</\1>", re.IGNORECASE | re.DOTALL)
_WS_RE = re.compile(r"\s+")
_CID_RE = re.compile(r"""(['"])cid:([^'"]+)\1""", re.IGNORECASE)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS accounts (
    account_key TEXT PRIMARY KEY,
    email TEXT NOT NULL,
    account TEXT NOT NULL,
    access_token TEXT DEFAULT '',
    refresh_token TEXT DEFAULT '',
    client_id TEXT DEFAULT '',
    services_json TEXT DEFAULT '[]',
    token_status TEXT DEFAULT 'unknown',
    token_error TEXT DEFAULT '',
    token_checked_at REAL DEFAULT 0,
    mail_count INTEGER DEFAULT 0,
    downloaded_at REAL DEFAULT 0,
    updated_at REAL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS folders (
    account_key TEXT NOT NULL,
    folder_id TEXT NOT NULL,
    display_name TEXT NOT NULL,
    well_known_name TEXT DEFAULT '',
    total_items INTEGER DEFAULT 0,
    sort_order INTEGER DEFAULT 5,
    PRIMARY KEY (account_key, folder_id)
);

CREATE TABLE IF NOT EXISTS messages (
    msg_uid TEXT PRIMARY KEY,
    account_key TEXT NOT NULL,
    graph_id TEXT NOT NULL,
    folder_id TEXT DEFAULT '',
    folder_name TEXT DEFAULT '',
    folder_key TEXT DEFAULT '',
    subject TEXT DEFAULT '',
    from_name TEXT DEFAULT '',
    from_address TEXT DEFAULT '',
    sender_address TEXT DEFAULT '',
    to_json TEXT DEFAULT '[]',
    cc_json TEXT DEFAULT '[]',
    reply_to_json TEXT DEFAULT '[]',
    received_at TEXT DEFAULT '',
    sent_at TEXT DEFAULT '',
    is_read INTEGER DEFAULT 0,
    has_attachments INTEGER DEFAULT 0,
    importance TEXT DEFAULT 'normal',
    body_preview TEXT DEFAULT '',
    body_type TEXT DEFAULT 'html',
    body_content_gz BLOB,
    body_text TEXT DEFAULT '',
    attachments_json TEXT DEFAULT '[]'
);

CREATE INDEX IF NOT EXISTS idx_msg_acct_recv ON messages (account_key, received_at DESC);
CREATE INDEX IF NOT EXISTS idx_msg_acct_folder ON messages (account_key, folder_id, received_at DESC);
"""

FTS_SQL = """
CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
    msg_uid UNINDEXED,
    account_key UNINDEXED,
    subject,
    from_name,
    from_address,
    body_text
)
"""


def strip_html_to_text(raw_html: str) -> str:
    """Chuyển HTML thành văn bản thuần để phục vụ tìm kiếm nhanh."""
    if not raw_html:
        return ""
    cleaned = _STYLE_SCRIPT_RE.sub(" ", raw_html)
    cleaned = _TAG_RE.sub(" ", cleaned)
    cleaned = html_lib.unescape(cleaned)
    return _WS_RE.sub(" ", cleaned).strip()


def compress_text(text: str) -> bytes:
    return zlib.compress(text.encode("utf-8", errors="replace"), level=6) if text else b""


def decompress_text(blob: Any) -> str:
    if not blob:
        return ""
    try:
        if isinstance(blob, memoryview):
            blob = blob.tobytes()
        if isinstance(blob, (bytes, bytearray)):
            return zlib.decompress(bytes(blob)).decode("utf-8", errors="replace")
        return str(blob)
    except Exception:
        return ""


def build_fts_query(raw_query: str) -> str:
    tokens = [t.replace('"', "") for t in re.findall(r"[\w@.+-]+", raw_query.strip(), flags=re.UNICODE) if t]
    return " ".join(f'"{tok}"*' for tok in tokens) if tokens else ""


def extract_recipients(raw_items: Any) -> List[Dict[str, str]]:
    out: List[Dict[str, str]] = []
    for r in raw_items or []:
        if isinstance(r, dict):
            ea = r.get("emailAddress") or {}
            out.append({"name": str(ea.get("name", "") or ""), "address": str(ea.get("address", "") or "")})
    return out


def parse_json_list(raw: Any) -> List[Dict[str, Any]]:
    try:
        val = json.loads(raw or "[]")
        return val if isinstance(val, list) else []
    except Exception:
        return []


def embed_cid_images(body_html: str, cid_map: Dict[str, str]) -> str:
    if not body_html or not cid_map:
        return body_html

    def _repl(match: re.Match) -> str:
        quote = match.group(1)
        data_uri = cid_map.get(match.group(2).strip().strip("<>"))
        return f"{quote}{data_uri}{quote}" if data_uri else match.group(0)

    return _CID_RE.sub(_repl, body_html)
