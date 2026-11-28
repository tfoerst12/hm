"""
Quan ly outbox va trang thai luu tru ben vung cho worker_check.
- Ghi ngay lap tuc ket qua check duoc ra file tren o dia.
- Xoa ngay lap tuc sau khi gui thanh cong hoac nhan ACK tu manager de chong trung lap.
- Luu danh sach tai khoan pending de tu dong chay tiep khi docker thuc day sau khi sleep.
"""

from __future__ import annotations
import json
import logging
import os
import re
import threading
import uuid
from typing import Any, Dict, List, Optional, Set

logger = logging.getLogger("WorkerCheckOutbox")

_EMAIL_RE = re.compile(r"([a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+)")


def extract_email(raw_line: str) -> Optional[str]:
    """Tach dia chi email tu dong text hoac JSON."""
    text = str(raw_line or "").strip()
    if not text:
        return None
    if text.startswith("{") and text.endswith("}"):
        try:
            obj = json.loads(text)
            candidate = obj.get("account") or obj.get("email") or ""
            if candidate:
                text = str(candidate).strip()
        except Exception:
            pass
    for sep in ("|", ":", "\t", ","):
        if sep in text:
            m = _EMAIL_RE.search(text.split(sep)[0].strip())
            if m:
                return m.group(1).lower()
    m = _EMAIL_RE.search(text)
    return m.group(1).lower() if m else None


def extract_account_key(raw_line: str) -> Optional[str]:
    """Tach khoa duy nhat email:password (trung ca email va pass moi xem la trung)."""
    text = str(raw_line or "").strip()
    if not text:
        return None
    if text.startswith("{") and text.endswith("}"):
        try:
            obj = json.loads(text)
            candidate = obj.get("account") or obj.get("email") or ""
            if candidate:
                text = str(candidate).strip()
        except Exception:
            pass
    head = text.split(" | ", 1)[0].strip()
    for sep in (":", "|", "\t"):
        if sep in head:
            left, right = head.split(sep, 1)
            m = _EMAIL_RE.search(left.strip())
            pwd = right.strip()
            if m and pwd:
                return f"{m.group(1).lower()}:{pwd}"
    return extract_email(head)


def _fsync_file(f) -> None:
    try:
        os.fsync(f.fileno())
    except Exception:
        pass


class WorkerCheckOutbox:
    """Quan ly 3 file ben vung: pending_accounts.txt, outbox_ok_tokens.jsonl, outbox_non_ok.jsonl."""

    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        os.makedirs(self.data_dir, exist_ok=True)
        self.pending_file = os.path.join(self.data_dir, "pending_accounts.txt")
        self.ok_outbox_file = os.path.join(self.data_dir, "outbox_ok_tokens.jsonl")
        self.non_ok_outbox_file = os.path.join(self.data_dir, "outbox_non_ok.jsonl")
        self.config_file = os.path.join(self.data_dir, "last_run_config.json")
        self._lock = threading.RLock()

    def save_run_config(self, cfg: Dict[str, Any]) -> None:
        with self._lock:
            try:
                with open(self.config_file, "w", encoding="utf-8") as f:
                    json.dump(cfg, f, ensure_ascii=False)
            except Exception as exc:
                logger.warning("Loi luu last_run_config: %s", exc)

    def load_run_config(self) -> Dict[str, Any]:
        with self._lock:
            if not os.path.exists(self.config_file):
                return {}
            try:
                with open(self.config_file, "r", encoding="utf-8") as f:
                    data = json.load(f)
                    return data if isinstance(data, dict) else {}
            except Exception:
                return {}

    def add_pending_accounts(self, accounts: List[str]) -> int:
        """Them tai khoan vao pending_accounts.txt ngay khi nhan lenh /start."""
        clean = [a.strip() for a in accounts if str(a).strip()]
        if not clean:
            return 0
        with self._lock:
            existing = self.load_pending_accounts()
            merged = list(dict.fromkeys(existing + clean))
            self._write_lines(self.pending_file, merged)
            return len(merged)

    def load_pending_accounts(self) -> List[str]:
        with self._lock:
            if not os.path.exists(self.pending_file):
                return []
            try:
                with open(self.pending_file, "r", encoding="utf-8", errors="replace") as f:
                    return [ln.strip() for ln in f if ln.strip()]
            except Exception:
                return []

    def remove_pending_emails(self, completed_keys: Set[str]) -> None:
        """Xoa cac tai khoan da check xong (khop theo email:password hoac email) khoi pending_accounts.txt."""
        if not completed_keys:
            return
        with self._lock:
            current = self.load_pending_accounts()
            if not current:
                return
            remaining = [
                ln for ln in current
                if (extract_account_key(ln) or "") not in completed_keys
                and (extract_email(ln) or "") not in completed_keys
            ]
            self._write_lines(self.pending_file, remaining)

    def append_ok_tokens(self, items: List[Dict[str, Any]]) -> int:
        """Ghi ngay cac tai khoan OK + token vao outbox_ok_tokens.jsonl."""
        if not items:
            return 0
        with self._lock:
            existing_rows = self._read_jsonl(self.ok_outbox_file)
            existing_keys = {
                extract_account_key(r.get("account", "") or r.get("email", "")) for r in existing_rows
            }
            added = 0
            with open(self.ok_outbox_file, "a", encoding="utf-8") as f:
                for item in items:
                    key = extract_account_key(item.get("account", "") or item.get("email", ""))
                    if key and key in existing_keys:
                        continue
                    row = dict(item)
                    row.setdefault("id", str(uuid.uuid4()))
                    f.write(json.dumps(row, ensure_ascii=False) + "\n")
                    if key:
                        existing_keys.add(key)
                    added += 1
                f.flush()
                _fsync_file(f)
            return added

    def append_non_ok(self, records: List[Dict[str, str]]) -> int:
        """Ghi ngay cac tai khoan khong OK vao outbox_non_ok.jsonl."""
        if not records:
            return 0
        with self._lock:
            existing_rows = self._read_jsonl(self.non_ok_outbox_file)
            existing_keys = {
                extract_account_key(r.get("line", "") or r.get("email", ""))
                for r in existing_rows
                if r.get("line") or r.get("email")
            }
            added = 0
            with open(self.non_ok_outbox_file, "a", encoding="utf-8") as f:
                for rec in records:
                    em = (rec.get("email") or "").lower()
                    line = rec.get("line", "")
                    key = extract_account_key(line or em)
                    if key and key in existing_keys:
                        continue
                    row = {
                        "id": str(uuid.uuid4()),
                        "email": em,
                        "category": rec.get("category", "error"),
                        "line": line,
                    }
                    f.write(json.dumps(row, ensure_ascii=False) + "\n")
                    if key:
                        existing_keys.add(key)
                    added += 1
                f.flush()
                _fsync_file(f)
            return added

    def peek_ok_tokens(self, limit: int = 100) -> List[Dict[str, Any]]:
        with self._lock:
            return self._read_jsonl(self.ok_outbox_file)[:limit]

    def delete_ok_tokens_by_ids(self, ids: Set[str]) -> int:
        """Xoa ngay cac token da gui thanh cong cho worker_service."""
        if not ids:
            return 0
        with self._lock:
            rows = self._read_jsonl(self.ok_outbox_file)
            kept = [r for r in rows if r.get("id") not in ids]
            removed = len(rows) - len(kept)
            if removed > 0:
                self._write_jsonl(self.ok_outbox_file, kept)
            return removed

    def pull_non_ok(self, limit: int = 500) -> List[Dict[str, Any]]:
        with self._lock:
            return self._read_jsonl(self.non_ok_outbox_file)[:limit]

    def ack_non_ok_by_ids(self, ids: Set[str]) -> int:
        """Xoa ngay cac ket qua non-OK sau khi manager da xac nhan luu."""
        if not ids:
            return 0
        with self._lock:
            rows = self._read_jsonl(self.non_ok_outbox_file)
            kept = [r for r in rows if r.get("id") not in ids]
            removed = len(rows) - len(kept)
            if removed > 0:
                self._write_jsonl(self.non_ok_outbox_file, kept)
            return removed

    def counts(self) -> Dict[str, int]:
        with self._lock:
            return {
                "pending_accounts": len(self.load_pending_accounts()),
                "outbox_ok": len(self._read_jsonl(self.ok_outbox_file)),
                "outbox_non_ok": len(self._read_jsonl(self.non_ok_outbox_file)),
            }

    @staticmethod
    def _read_jsonl(path: str) -> List[Dict[str, Any]]:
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

    @staticmethod
    def _write_lines(path: str, lines: List[str]) -> None:
        with open(path, "w", encoding="utf-8") as f:
            if lines:
                f.write("\n".join(lines) + "\n")
            f.flush()
            _fsync_file(f)
