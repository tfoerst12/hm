"""
Kho lưu trữ toàn bộ hộp thư đã tải về cho worker_service (SQLite + nén zlib + FTS5).
Tối ưu cho container 512MB RAM: dữ liệu nằm trên đĩa, đọc và tìm kiếm tức thì.
"""

from __future__ import annotations

import base64
import json
import logging
import os
import sqlite3
import threading
import time
from typing import Any, Dict, List, Optional

try:
    from .mail_schema import (
        FTS_SQL,
        SCHEMA_SQL,
        build_fts_query,
        compress_text,
        decompress_text,
        embed_cid_images,
        extract_recipients,
        parse_json_list,
        strip_html_to_text,
    )
except ImportError:
    from mail_schema import (
        FTS_SQL,
        SCHEMA_SQL,
        build_fts_query,
        compress_text,
        decompress_text,
        embed_cid_images,
        extract_recipients,
        parse_json_list,
        strip_html_to_text,
    )

logger = logging.getLogger("WorkerServiceMailStore")


class MailArchiveStore:
    """Lưu trữ vĩnh viễn tài khoản, thư mục và toàn bộ email đã tải về của worker_service."""

    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        os.makedirs(self.data_dir, exist_ok=True)
        self.db_path = os.path.join(self.data_dir, "mail_archive.db")
        self._lock = threading.RLock()
        self._has_fts5 = False
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA temp_store=MEMORY")
        return conn

    def _init_db(self) -> None:
        with self._lock:
            conn = self._connect()
            try:
                conn.executescript(SCHEMA_SQL)
                try:
                    conn.execute(FTS_SQL)
                    self._has_fts5 = True
                except Exception as exc:
                    self._has_fts5 = False
                    logger.warning("SQLite khong ho tro FTS5, dung tim kiem LIKE: %s", exc)
                conn.commit()
            finally:
                conn.close()

    def upsert_account(
        self,
        *,
        account_key: str,
        email: str,
        account: str,
        access_token: str = "",
        refresh_token: str = "",
        client_id: str = "",
        services: Optional[List[str]] = None,
        token_status: Optional[str] = None,
        token_error: Optional[str] = None,
    ) -> None:
        if not account_key or not email:
            return
        now = time.time()
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.execute(
                    "SELECT access_token, refresh_token, client_id, services_json, token_status, token_error, token_checked_at "
                    "FROM accounts WHERE account_key = ?",
                    (account_key,),
                ).fetchone()
                if cur is None:
                    conn.execute(
                        "INSERT INTO accounts (account_key, email, account, access_token, refresh_token, client_id, "
                        "services_json, token_status, token_error, token_checked_at, mail_count, downloaded_at, updated_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?)",
                        (
                            account_key, email.strip().lower(), account.strip(),
                            access_token.strip(), refresh_token.strip(), client_id.strip(),
                            json.dumps(sorted(set(services or [])), ensure_ascii=False),
                            token_status or "unknown", token_error or "",
                            now if token_status in ("live", "dead") else 0.0, now,
                        ),
                    )
                else:
                    conn.execute(
                        "UPDATE accounts SET email = ?, account = ?, access_token = ?, refresh_token = ?, client_id = ?, "
                        "services_json = ?, token_status = ?, token_error = ?, token_checked_at = ?, updated_at = ? "
                        "WHERE account_key = ?",
                        (
                            email.strip().lower(), account.strip(),
                            access_token.strip() or cur["access_token"],
                            refresh_token.strip() or cur["refresh_token"],
                            client_id.strip() or cur["client_id"],
                            json.dumps(sorted(set(services)), ensure_ascii=False) if services is not None else cur["services_json"],
                            token_status if token_status is not None else cur["token_status"],
                            token_error if token_error is not None else cur["token_error"],
                            now if token_status in ("live", "dead") else cur["token_checked_at"],
                            now, account_key,
                        ),
                    )
                conn.commit()
            finally:
                conn.close()

    def update_account_token(
        self,
        account_key: str,
        *,
        access_token: Optional[str] = None,
        refresh_token: Optional[str] = None,
        token_status: Optional[str] = None,
        token_error: str = "",
    ) -> None:
        if not account_key:
            return
        now = time.time()
        with self._lock:
            conn = self._connect()
            try:
                cur = conn.execute(
                    "SELECT access_token, refresh_token FROM accounts WHERE account_key = ?",
                    (account_key,),
                ).fetchone()
                if cur is None:
                    return
                conn.execute(
                    "UPDATE accounts SET access_token = ?, refresh_token = ?, token_status = ?, token_error = ?, "
                    "token_checked_at = ?, updated_at = ? WHERE account_key = ?",
                    (
                        access_token or cur["access_token"],
                        refresh_token or cur["refresh_token"],
                        token_status or "unknown",
                        token_error or "",
                        now, now, account_key,
                    ),
                )
                conn.commit()
            finally:
                conn.close()

    def upsert_folders(self, account_key: str, folders: List[Dict[str, Any]]) -> None:
        if not account_key or not folders:
            return
        with self._lock:
            conn = self._connect()
            try:
                for idx, folder in enumerate(folders):
                    fid = str(folder.get("id", "")).strip()
                    if not fid:
                        continue
                    dname = str(folder.get("displayName") or folder.get("wellKnownName") or fid).strip()
                    wname = str(folder.get("wellKnownName") or "").strip().lower()
                    conn.execute(
                        "INSERT INTO folders (account_key, folder_id, display_name, well_known_name, total_items, sort_order) "
                        "VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(account_key, folder_id) DO UPDATE SET "
                        "display_name = excluded.display_name, well_known_name = excluded.well_known_name, "
                        "total_items = excluded.total_items, sort_order = excluded.sort_order",
                        (account_key, fid, dname, wname, int(folder.get("totalItemCount", 0) or 0), int(folder.get("sort_order", idx))),
                    )
                conn.commit()
            finally:
                conn.close()

    def upsert_messages_batch(self, account_key: str, messages: List[Dict[str, Any]]) -> int:
        if not account_key or not messages:
            return 0
        now = time.time()
        saved = 0
        with self._lock:
            conn = self._connect()
            try:
                for msg in messages:
                    graph_id = str(msg.get("id", "")).strip()
                    if not graph_id:
                        continue
                    msg_uid = f"{account_key}|{graph_id}"
                    from_info = (msg.get("from") or {}).get("emailAddress") or {}
                    sender_info = (msg.get("sender") or {}).get("emailAddress") or {}
                    body_obj = msg.get("body") or {}
                    body_type = str(body_obj.get("contentType", "html") or "html").strip().lower()
                    body_raw = str(body_obj.get("content", "") or "")
                    body_preview = str(msg.get("bodyPreview", "") or "").strip()
                    body_text = (strip_html_to_text(body_raw) if body_type == "html" else " ".join(body_raw.split())) or body_preview

                    subject = str(msg.get("subject", "") or "")
                    from_name = str(from_info.get("name", "") or "")
                    from_addr = str(from_info.get("address", "") or "")
                    conn.execute(
                        """
                        INSERT INTO messages (
                            msg_uid, account_key, graph_id, folder_id, folder_name, folder_key,
                            subject, from_name, from_address, sender_address,
                            to_json, cc_json, reply_to_json, received_at, sent_at,
                            is_read, has_attachments, importance, body_preview,
                            body_type, body_content_gz, body_text, attachments_json
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(msg_uid) DO UPDATE SET
                            folder_id = excluded.folder_id, folder_name = excluded.folder_name,
                            folder_key = excluded.folder_key, subject = excluded.subject,
                            from_name = excluded.from_name, from_address = excluded.from_address,
                            sender_address = excluded.sender_address, to_json = excluded.to_json,
                            cc_json = excluded.cc_json, reply_to_json = excluded.reply_to_json,
                            received_at = excluded.received_at, sent_at = excluded.sent_at,
                            is_read = excluded.is_read, has_attachments = excluded.has_attachments,
                            importance = excluded.importance, body_preview = excluded.body_preview,
                            body_type = excluded.body_type, body_content_gz = excluded.body_content_gz,
                            body_text = excluded.body_text, attachments_json = excluded.attachments_json
                        """,
                        (
                            msg_uid, account_key, graph_id,
                            str(msg.get("parentFolderId") or msg.get("_folder_id") or "").strip(),
                            str(msg.get("_folder_name") or "Inbox").strip(),
                            str(msg.get("_folder_key") or "").strip().lower(),
                            subject, from_name, from_addr, str(sender_info.get("address", "") or ""),
                            json.dumps(extract_recipients(msg.get("toRecipients")), ensure_ascii=False),
                            json.dumps(extract_recipients(msg.get("ccRecipients")), ensure_ascii=False),
                            json.dumps(extract_recipients(msg.get("replyTo")), ensure_ascii=False),
                            str(msg.get("receivedDateTime", "") or ""),
                            str(msg.get("sentDateTime", "") or ""),
                            1 if msg.get("isRead") else 0,
                            1 if msg.get("hasAttachments") else 0,
                            str(msg.get("importance", "normal") or "normal"),
                            body_preview, body_type, sqlite3.Binary(compress_text(body_raw)), body_text,
                            json.dumps(msg.get("_attachments") or [], ensure_ascii=False),
                        ),
                    )
                    if self._has_fts5:
                        conn.execute("DELETE FROM messages_fts WHERE msg_uid = ?", (msg_uid,))
                        conn.execute(
                            "INSERT INTO messages_fts (msg_uid, account_key, subject, from_name, from_address, body_text) "
                            "VALUES (?, ?, ?, ?, ?, ?)",
                            (msg_uid, account_key, subject, from_name, from_addr, body_text),
                        )
                    saved += 1

                cnt_row = conn.execute("SELECT COUNT(*) AS cnt FROM messages WHERE account_key = ?", (account_key,)).fetchone()
                conn.execute(
                    "UPDATE accounts SET mail_count = ?, downloaded_at = ?, updated_at = ? WHERE account_key = ?",
                    (int(cnt_row["cnt"]) if cnt_row else 0, now, now, account_key),
                )
                conn.commit()
            finally:
                conn.close()
        return saved

    def finalize_account_download(self, account_key: str, services: List[str], token_status: str, token_error: str = "") -> None:
        now = time.time()
        with self._lock:
            conn = self._connect()
            try:
                cnt_row = conn.execute("SELECT COUNT(*) AS cnt FROM messages WHERE account_key = ?", (account_key,)).fetchone()
                total_cnt = int(cnt_row["cnt"]) if cnt_row else 0
                conn.execute(
                    "UPDATE accounts SET services_json = ?, token_status = ?, token_error = ?, token_checked_at = ?, "
                    "mail_count = ?, downloaded_at = ?, updated_at = ? WHERE account_key = ?",
                    (json.dumps(sorted(set(services)), ensure_ascii=False), token_status, token_error or "", now, total_cnt, now, now, account_key),
                )
                conn.commit()
            finally:
                conn.close()

    def list_accounts(self, query: str = "") -> List[Dict[str, Any]]:
        q = query.strip().lower()
        with self._lock:
            conn = self._connect()
            try:
                base_sql = (
                    "SELECT account_key, email, account, services_json, token_status, token_error, "
                    "token_checked_at, mail_count, downloaded_at, updated_at FROM accounts "
                )
                if q:
                    like_q = f"%{q}%"
                    rows = conn.execute(
                        base_sql + "WHERE lower(email) LIKE ? OR lower(account) LIKE ? OR lower(services_json) LIKE ? ORDER BY updated_at DESC, email ASC",
                        (like_q, like_q, like_q),
                    ).fetchall()
                else:
                    rows = conn.execute(base_sql + "ORDER BY updated_at DESC, email ASC").fetchall()
                return [
                    {
                        "account_key": r["account_key"],
                        "email": r["email"],
                        "account": r["account"],
                        "services": parse_json_list(r["services_json"]),
                        "token_status": r["token_status"] or "unknown",
                        "token_error": r["token_error"] or "",
                        "token_checked_at": float(r["token_checked_at"] or 0),
                        "mail_count": int(r["mail_count"] or 0),
                        "downloaded_at": float(r["downloaded_at"] or 0),
                        "updated_at": float(r["updated_at"] or 0),
                    }
                    for r in rows
                ]
            finally:
                conn.close()

    def get_account_credentials(self, account_key: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            conn = self._connect()
            try:
                r = conn.execute(
                    "SELECT account_key, email, account, access_token, refresh_token, client_id, "
                    "services_json, token_status, token_error, token_checked_at, mail_count FROM accounts WHERE account_key = ?",
                    (account_key,),
                ).fetchone()
                return dict(r) if r is not None else None
            finally:
                conn.close()

    def list_folders(self, account_key: str) -> List[Dict[str, Any]]:
        with self._lock:
            conn = self._connect()
            try:
                counts_rows = conn.execute(
                    "SELECT folder_id, MAX(folder_name) AS folder_name, COUNT(*) AS cnt, "
                    "SUM(CASE WHEN is_read = 0 THEN 1 ELSE 0 END) AS unread_cnt "
                    "FROM messages WHERE account_key = ? GROUP BY folder_id",
                    (account_key,),
                ).fetchall()
                counts_map = {str(r["folder_id"] or ""): dict(r) for r in counts_rows}
                meta_rows = conn.execute(
                    "SELECT folder_id, display_name, well_known_name, sort_order FROM folders "
                    "WHERE account_key = ? ORDER BY sort_order ASC, display_name ASC",
                    (account_key,),
                ).fetchall()

                seen: set[str] = set()
                folders: List[Dict[str, Any]] = []
                for mr in meta_rows:
                    fid = str(mr["folder_id"])
                    seen.add(fid)
                    c_info = counts_map.get(fid, {})
                    cnt = int(c_info.get("cnt", 0) or 0)
                    if cnt > 0:
                        folders.append({
                            "folder_id": fid,
                            "display_name": mr["display_name"],
                            "well_known_name": mr["well_known_name"],
                            "count": cnt,
                            "unread_count": int(c_info.get("unread_cnt", 0) or 0),
                        })
                for fid, c_info in counts_map.items():
                    if fid not in seen:
                        folders.append({
                            "folder_id": fid,
                            "display_name": str(c_info.get("folder_name") or fid or "Khác"),
                            "well_known_name": "",
                            "count": int(c_info.get("cnt", 0) or 0),
                            "unread_count": int(c_info.get("unread_cnt", 0) or 0),
                        })
                return folders
            finally:
                conn.close()

    def list_messages(self, account_key: str, folder_id: str = "", limit: int = 200, offset: int = 0) -> List[Dict[str, Any]]:
        with self._lock:
            conn = self._connect()
            try:
                where = "WHERE account_key = ? AND folder_id = ?" if folder_id else "WHERE account_key = ?"
                params = (account_key, folder_id, limit, offset) if folder_id else (account_key, limit, offset)
                rows = conn.execute(
                    f"SELECT msg_uid, account_key, folder_id, folder_name, subject, from_name, from_address, "
                    f"received_at, is_read, has_attachments, body_preview FROM messages {where} "
                    f"ORDER BY received_at DESC LIMIT ? OFFSET ?",
                    params,
                ).fetchall()
                return [dict(r) for r in rows]
            finally:
                conn.close()

    def search_messages(self, query: str, account_key: str = "", limit: int = 150) -> List[Dict[str, Any]]:
        raw_q = query.strip()
        if not raw_q:
            return self.list_messages(account_key, limit=limit) if account_key else []
        with self._lock:
            conn = self._connect()
            try:
                results: List[Dict[str, Any]] = []
                seen_uids: set[str] = set()
                fts_q = build_fts_query(raw_q)
                if self._has_fts5 and fts_q:
                    try:
                        sql = (
                            "SELECT m.msg_uid, m.account_key, a.email AS account_email, "
                            "m.folder_id, m.folder_name, m.subject, m.from_name, m.from_address, "
                            "m.received_at, m.is_read, m.has_attachments, m.body_preview "
                            "FROM messages_fts f JOIN messages m ON m.msg_uid = f.msg_uid "
                            "LEFT JOIN accounts a ON a.account_key = m.account_key WHERE messages_fts MATCH ? "
                        )
                        params: List[Any] = [fts_q]
                        if account_key:
                            sql += "AND m.account_key = ? "
                            params.append(account_key)
                        params.append(limit)
                        for r in conn.execute(sql + "ORDER BY m.received_at DESC LIMIT ?", tuple(params)).fetchall():
                            d = dict(r)
                            seen_uids.add(d["msg_uid"])
                            results.append(d)
                    except Exception:
                        pass

                if len(results) < limit:
                    like_q = f"%{raw_q.lower()}%"
                    sql = (
                        "SELECT m.msg_uid, m.account_key, a.email AS account_email, "
                        "m.folder_id, m.folder_name, m.subject, m.from_name, m.from_address, "
                        "m.received_at, m.is_read, m.has_attachments, m.body_preview "
                        "FROM messages m LEFT JOIN accounts a ON a.account_key = m.account_key "
                        "WHERE (lower(m.subject) LIKE ? OR lower(m.from_name) LIKE ? OR lower(m.from_address) LIKE ? OR lower(m.body_text) LIKE ?) "
                    )
                    params = [like_q, like_q, like_q, like_q]
                    if account_key:
                        sql += "AND m.account_key = ? "
                        params.append(account_key)
                    params.append(limit)
                    for r in conn.execute(sql + "ORDER BY m.received_at DESC LIMIT ?", tuple(params)).fetchall():
                        d = dict(r)
                        if d["msg_uid"] not in seen_uids:
                            seen_uids.add(d["msg_uid"])
                            results.append(d)
                            if len(results) >= limit:
                                break
                return results
            finally:
                conn.close()

    def get_message(self, msg_uid: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            conn = self._connect()
            try:
                r = conn.execute(
                    "SELECT m.*, a.email AS account_email FROM messages m "
                    "LEFT JOIN accounts a ON a.account_key = m.account_key WHERE m.msg_uid = ?",
                    (msg_uid,),
                ).fetchone()
                if r is None:
                    return None
                body_content = decompress_text(r["body_content_gz"])
                cid_map: Dict[str, str] = {}
                visible_atts: List[Dict[str, Any]] = []
                for att in parse_json_list(r["attachments_json"]):
                    if not isinstance(att, dict):
                        continue
                    cid = str(att.get("contentId") or "").strip().strip("<>")
                    ctype = str(att.get("contentType") or "application/octet-stream").strip()
                    b64 = str(att.get("content_b64") or "").strip()
                    if cid and b64 and att.get("isInline"):
                        cid_map[cid] = f"data:{ctype};base64,{b64}"
                    visible_atts.append({
                        "id": str(att.get("id", "")),
                        "name": str(att.get("name", "tep_dinh_kem")),
                        "contentType": ctype,
                        "size": int(att.get("size", 0) or 0),
                        "isInline": bool(att.get("isInline", False)),
                        "has_cached_data": bool(b64),
                    })
                if r["body_type"] == "html" and cid_map:
                    body_content = embed_cid_images(body_content, cid_map)
                return {
                    "msg_uid": r["msg_uid"], "account_key": r["account_key"],
                    "account_email": r["account_email"] or r["account_key"],
                    "graph_id": r["graph_id"], "folder_id": r["folder_id"], "folder_name": r["folder_name"],
                    "subject": r["subject"] or "", "from_name": r["from_name"] or "",
                    "from_address": r["from_address"] or "", "sender_address": r["sender_address"] or "",
                    "to": parse_json_list(r["to_json"]), "cc": parse_json_list(r["cc_json"]),
                    "reply_to": parse_json_list(r["reply_to_json"]),
                    "received_at": r["received_at"] or "", "sent_at": r["sent_at"] or "",
                    "is_read": bool(r["is_read"]), "has_attachments": bool(r["has_attachments"]),
                    "importance": r["importance"] or "normal",
                    "body_type": r["body_type"] or "html", "body_content": body_content,
                    "attachments": visible_atts,
                }
            finally:
                conn.close()

    def get_cached_attachment(self, msg_uid: str, attachment_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            conn = self._connect()
            try:
                r = conn.execute("SELECT account_key, graph_id, attachments_json FROM messages WHERE msg_uid = ?", (msg_uid,)).fetchone()
                if r is None:
                    return None
                for att in parse_json_list(r["attachments_json"]):
                    if isinstance(att, dict) and str(att.get("id", "")) == attachment_id:
                        b64 = str(att.get("content_b64") or "")
                        return {
                            "account_key": r["account_key"], "graph_id": r["graph_id"],
                            "name": str(att.get("name", "attachment.bin")),
                            "contentType": str(att.get("contentType", "application/octet-stream")),
                            "bytes": base64.b64decode(b64) if b64 else None,
                        }
                return {"account_key": r["account_key"], "graph_id": r["graph_id"], "name": "attachment.bin", "contentType": "application/octet-stream", "bytes": None}
            finally:
                conn.close()

    def stats(self) -> Dict[str, int]:
        with self._lock:
            conn = self._connect()
            try:
                r = conn.execute(
                    "SELECT COUNT(*) AS total_accounts, "
                    "SUM(CASE WHEN token_status = 'live' THEN 1 ELSE 0 END) AS live_tokens, "
                    "SUM(CASE WHEN token_status = 'dead' THEN 1 ELSE 0 END) AS dead_tokens, "
                    "COALESCE(SUM(mail_count), 0) AS total_messages FROM accounts"
                ).fetchone()
                return {
                    "total_accounts": int(r["total_accounts"] or 0),
                    "live_tokens": int(r["live_tokens"] or 0),
                    "dead_tokens": int(r["dead_tokens"] or 0),
                    "total_messages": int(r["total_messages"] or 0),
                }
            finally:
                conn.close()
