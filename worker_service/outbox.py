"""
Quan ly hang doi va outbox ben vung cho worker_service (toi uu cho 512MB RAM):
- Giu Set email gon nhe trong RAM thay vi doc toan bo file JSONL moi lan ghi.
- Nen/don dep pending_tokens.jsonl theo lo (batch) de giam I/O va RAM.
"""

from __future__ import annotations
import json
import logging
import os
import threading
import uuid
from typing import Any, Dict, List, Optional, Set

logger = logging.getLogger("WorkerServiceOutbox")


def extract_email_from_row(row: Dict[str, Any]) -> str:
    acc = str(row.get("account", "") or row.get("email", "")).strip()
    if not acc:
        return ""
    for sep in (":", "|", "\t"):
        if sep in acc:
            return acc.split(sep)[0].strip().lower()
    return acc.lower() if "@" in acc else ""


def extract_account_key_from_row(row: Dict[str, Any]) -> str:
    """Tao khoa duy nhat email:password tu ban ghi token (neu khong co pass moi dung email)."""
    acc = str(row.get("account", "") or row.get("email", "")).strip()
    if not acc:
        return ""
    head = acc.split(" | ", 1)[0].strip()
    for sep in (":", "|", "\t"):
        if sep in head:
            left, right = head.split(sep, 1)
            em = left.strip().lower()
            pwd = right.strip()
            if "@" in em and pwd:
                return f"{em}:{pwd}"
    return extract_email_from_row(row)


def _fsync_file(f) -> None:
    try:
        os.fsync(f.fileno())
    except Exception:
        pass


class WorkerServiceStore:
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        os.makedirs(self.data_dir, exist_ok=True)
        self.pending_file = os.path.join(self.data_dir, "pending_tokens.jsonl")
        self.seen_file = os.path.join(self.data_dir, "seen_tokens.txt")
        self.outbox_file = os.path.join(self.data_dir, "outbox_classified.jsonl")
        self._lock = threading.RLock()
        self.seen_emails: Set[str] = self._load_seen()
        self._pending_emails: Set[str] = self._load_email_set_from_jsonl(self.pending_file, is_outbox=False)
        self._outbox_emails: Set[str] = self._load_email_set_from_jsonl(self.outbox_file, is_outbox=True)
        self._since_compact = 0

    def _load_seen(self) -> Set[str]:
        seen: Set[str] = set()
        if os.path.exists(self.seen_file):
            try:
                with open(self.seen_file, "r", encoding="utf-8", errors="replace") as f:
                    for line in f:
                        s = line.strip().lower()
                        if s:
                            seen.add(s)
            except Exception:
                pass
        return seen

    @staticmethod
    def _load_email_set_from_jsonl(path: str, is_outbox: bool) -> Set[str]:
        emails: Set[str] = set()
        if not os.path.exists(path):
            return emails
        try:
            with open(path, "r", encoding="utf-8", errors="replace") as f:
                for line in f:
                    s = line.strip()
                    if not s:
                        continue
                    try:
                        obj = json.loads(s)
                        em = (
                            str(obj.get("account_key", "")).strip()
                            or extract_account_key_from_row({"account": obj.get("account", "") or obj.get("email", "")})
                            if is_outbox
                            else extract_account_key_from_row(obj)
                        )
                        if em:
                            emails.add(em)
                    except Exception:
                        pass
        except Exception:
            pass
        return emails

    def add_pending_tokens(self, items: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        if not items:
            return []
        accepted: List[Dict[str, Any]] = []
        with self._lock:
            with open(self.pending_file, "a", encoding="utf-8") as f:
                for row in items:
                    em = extract_account_key_from_row(row)
                    # Chi chong trung voi cac muc dang cho quet hoac cho day, khong chan tai khoan da check lai tu phien truoc
                    if not em or em in self._pending_emails or em in self._outbox_emails:
                        continue
                    f.write(json.dumps(row, ensure_ascii=False) + "\n")
                    self._pending_emails.add(em)
                    accepted.append(row)
                f.flush()
                _fsync_file(f)
        return accepted

    def load_unfinished_tokens(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._read_jsonl(self.pending_file)
            return [
                r for r in rows
                if extract_account_key_from_row(r) and extract_account_key_from_row(r) in self._pending_emails
            ]

    def mark_classified(self, email: str, account: str, services: List[str], token_data: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        em = email.strip().lower()
        acct_key = extract_account_key_from_row({"account": account, "email": em}) or em
        created_record: Optional[Dict[str, Any]] = None
        with self._lock:
            if acct_key not in self._outbox_emails:
                record = {
                    "id": str(uuid.uuid4()),
                    "email": em,
                    "account_key": acct_key,
                    "account": account,
                    "services": sorted(list(set(services))),
                    "token_data": token_data,
                }
                with open(self.outbox_file, "a", encoding="utf-8") as f:
                    f.write(json.dumps(record, ensure_ascii=False) + "\n")
                    f.flush()
                    _fsync_file(f)
                self._outbox_emails.add(acct_key)
                created_record = record

            if acct_key and acct_key not in self.seen_emails:
                self.seen_emails.add(acct_key)
                with open(self.seen_file, "a", encoding="utf-8") as f:
                    f.write(acct_key + "\n")
                    f.flush()
                    _fsync_file(f)

            self._pending_emails.discard(acct_key)
            self._since_compact += 1
            if self._since_compact >= 25:
                self._compact_pending_locked()
        return created_record

    def _compact_pending_locked(self) -> None:
        self._since_compact = 0
        if not os.path.exists(self.pending_file):
            return
        rows = self._read_jsonl(self.pending_file)
        kept = [r for r in rows if extract_account_key_from_row(r) in self._pending_emails]
        if len(kept) != len(rows):
            self._write_jsonl(self.pending_file, kept)

    def pull_classified(self, limit: int = 200) -> List[Dict[str, Any]]:
        with self._lock:
            return self._read_jsonl(self.outbox_file, limit=limit)

    def ack_classified(self, ids: Set[str]) -> int:
        if not ids:
            return 0
        with self._lock:
            rows = self._read_jsonl(self.outbox_file)
            kept = [r for r in rows if r.get("id") not in ids]
            removed = len(rows) - len(kept)
            if removed > 0:
                self._write_jsonl(self.outbox_file, kept)
                self._outbox_emails = {
                    str(r.get("account_key", "")).strip()
                    or extract_account_key_from_row({"account": r.get("account", "") or r.get("email", "")})
                    for r in kept
                    if r.get("account_key") or r.get("account") or r.get("email")
                }
            self._compact_pending_locked()
            return removed

    def counts(self) -> Dict[str, int]:
        with self._lock:
            return {
                "pending_tokens": len(self._pending_emails),
                "outbox_classified": len(self._outbox_emails),
                "seen_total": len(self.seen_emails),
            }

    @staticmethod
    def _read_jsonl(path: str, limit: int = 0) -> List[Dict[str, Any]]:
        if not os.path.exists(path):
            return []
        rows: List[Dict[str, Any]] = []
        try:
            with open(path, "r", encoding="utf-8", errors="replace") as f:
                for line in f:
                    s = line.strip()
                    if not s:
                        continue
                    try:
                        obj = json.loads(s)
                        if isinstance(obj, dict):
                            rows.append(obj)
                            if limit and len(rows) >= limit:
                                break
                    except Exception:
                        pass
        except Exception:
            pass
        return rows

    @staticmethod
    def _write_jsonl(path: str, rows: List[Dict[str, Any]]) -> None:
        with open(path, "w", encoding="utf-8") as f:
            for r in rows:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
            f.flush()
            _fsync_file(f)
