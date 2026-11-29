"""
So cai trung tam & Outbox cho Docker Manager (toi uu cho 512MB RAM):
- Luu trang thai tung tai khoan (pending / dispatched / done) xuong data/job_ledger.json.
- Ghi moi ket qua hoan thanh (non-OK tu worker_check & OK da phan loai tu worker_service)
  vao data/outbox_to_client.jsonl de cho Windows client keo ve.
- Xoa ngay khoi outbox va don dep ledger sau khi Windows client gui ACK xac nhan da luu.
"""

from __future__ import annotations
import json
import logging
import os
import re
import threading
import time
import uuid
from typing import Any, Dict, List, Set

logger = logging.getLogger("DockerManagerLedger")
_EMAIL_RE = re.compile(r"([a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+)")


def extract_email(raw: str) -> str:
    text = str(raw or "").strip()
    if not text:
        return ""
    for sep in ("|", ":", "\t", ","):
        if sep in text:
            m = _EMAIL_RE.search(text.split(sep)[0].strip())
            if m:
                return m.group(1).lower()
    m = _EMAIL_RE.search(text)
    return m.group(1).lower() if m else ""


def extract_account_key(raw: str) -> str:
    """Trich xuat khoa duy nhat email:password (bo qua phan mo ta sau ' | ')."""
    text = str(raw or "").strip()
    if not text:
        return ""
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


class DockerManagerLedger:
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        os.makedirs(self.data_dir, exist_ok=True)
        self.ledger_file = os.path.join(self.data_dir, "job_ledger.json")
        self.outbox_file = os.path.join(self.data_dir, "outbox_to_client.jsonl")
        self._lock = threading.RLock()
        self.entries: Dict[str, Dict[str, Any]] = {}
        self._outbox_emails: Set[str] = set()
        self._load()

    def _load(self) -> None:
        if os.path.exists(self.ledger_file):
            try:
                with open(self.ledger_file, "r", encoding="utf-8", errors="replace") as f:
                    data = json.load(f)
                    if isinstance(data, dict):
                        self.entries = data
                recovered = 0
                for rec in self.entries.values():
                    if rec.get("status") == "dispatched":
                        rec["status"] = "pending"
                        rec["worker"] = ""
                        rec["dispatched_at"] = 0.0
                        recovered += 1
                if recovered:
                    self._save_ledger()
                    logger.info("Phuc hoi %d tai khoan dang check do sau khi restart", recovered)
            except Exception as exc:
                logger.warning("Loi doc job_ledger.json: %s", exc)

        if os.path.exists(self.outbox_file):
            for row in self._read_jsonl(self.outbox_file):
                key = str(row.get("account_key", "") or "").strip()
                if not key:
                    key = extract_account_key(row.get("line") or row.get("account") or row.get("email") or "")
                if key:
                    self._outbox_emails.add(key)

    def _save_ledger(self) -> None:
        try:
            tmp = self.ledger_file + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self.entries, f, ensure_ascii=False)
            os.replace(tmp, self.ledger_file)
        except Exception as exc:
            logger.error("Loi ghi job_ledger.json: %s", exc)

    def _resolve_entry_key(self, raw_acc: str, email_fallback: str = "") -> str:
        k = extract_account_key(raw_acc)
        if k and k in self.entries:
            return k
        em = (email_fallback or extract_email(raw_acc)).strip().lower()
        if em and em in self.entries:
            return em
        return k or em

    def enqueue_accounts(self, accounts: List[str], *, force_requeue: bool = False) -> int:
        added = 0
        with self._lock:
            for acc in accounts:
                clean = str(acc).strip()
                key = extract_account_key(clean)
                if not key:
                    continue
                if key in self.entries:
                    status = self.entries[key].get("status")
                    if status != "done" and not (force_requeue and status == "dispatched"):
                        continue
                    self.entries[key]["account"] = clean
                    self.entries[key]["status"] = "pending"
                    self.entries[key]["worker"] = ""
                    self.entries[key]["dispatched_at"] = 0.0
                    self._outbox_emails.discard(key)
                    added += 1
                    continue
                self.entries[key] = {
                    "account": clean,
                    "status": "pending",
                    "worker": "",
                    "dispatched_at": 0.0,
                }
                added += 1
            if added:
                self._save_ledger()
        return added

    def requeue_unreturned(self) -> int:
        """Đưa lại toàn bộ tài khoản chưa xong trên manager về pending."""
        changed = False
        total_unreturned = 0
        with self._lock:
            for entry in self.entries.values():
                status = entry.get("status")
                if status == "done":
                    continue
                total_unreturned += 1
                if status != "pending" or entry.get("worker"):
                    entry["status"] = "pending"
                    entry["worker"] = ""
                    entry["dispatched_at"] = 0.0
                    changed = True
            if changed:
                self._save_ledger()
        return total_unreturned

    def get_pending_accounts(self) -> List[str]:
        with self._lock:
            return [r["account"] for r in self.entries.values() if r.get("status") == "pending"]

    def mark_dispatched(self, worker_url: str, accounts: List[str]) -> None:
        now = time.time()
        with self._lock:
            for acc in accounts:
                key = self._resolve_entry_key(acc)
                if key in self.entries and self.entries[key].get("status") != "done":
                    self.entries[key]["status"] = "dispatched"
                    self.entries[key]["worker"] = worker_url
                    self.entries[key]["dispatched_at"] = now
            self._save_ledger()

    def reclaim_from_worker(self, worker_url: str) -> int:
        reclaimed = 0
        with self._lock:
            for rec in self.entries.values():
                if rec.get("status") == "dispatched" and rec.get("worker") == worker_url:
                    rec["status"] = "pending"
                    rec["worker"] = ""
                    rec["dispatched_at"] = 0.0
                    reclaimed += 1
            if reclaimed:
                self._save_ledger()
        return reclaimed

    def record_worker_results(self, items: List[Dict[str, Any]], result_type: str) -> List[str]:
        """Luu ket qua tu worker_check (non_ok) hoac worker_service (classified) vao outbox_to_client."""
        if not items:
            return []
        ack_ids: List[str] = []
        with self._lock:
            with open(self.outbox_file, "a", encoding="utf-8") as f:
                for item in items:
                    src_id = str(item.get("id", "")).strip()
                    em = str(item.get("email", "")).strip().lower()
                    raw_acc = str(item.get("line") or item.get("account") or em).strip()
                    acct_key = self._resolve_entry_key(raw_acc, em)
                    cat = str(item.get("category", "")).strip().lower()
                    if src_id:
                        ack_ids.append(src_id)
                    if result_type == "non_ok" and cat == "stop":
                        # Tai khoan bi dung giua chung khong duoc danh dau xong, tra ve pending de check lai
                        if acct_key in self.entries and self.entries[acct_key].get("status") != "done":
                            self.entries[acct_key]["status"] = "pending"
                            self.entries[acct_key]["worker"] = ""
                            self.entries[acct_key]["dispatched_at"] = 0.0
                        continue
                    if acct_key and acct_key not in self._outbox_emails:
                        row = dict(item)
                        row["id"] = str(uuid.uuid4())
                        row["account_key"] = acct_key
                        row["result_type"] = result_type
                        f.write(json.dumps(row, ensure_ascii=False) + "\n")
                        self._outbox_emails.add(acct_key)
                    if acct_key in self.entries:
                        self.entries[acct_key]["status"] = "done"
                f.flush()
                _fsync_file(f)
            self._save_ledger()
        return ack_ids

    def pull_client_results(self, limit: int = 500) -> List[Dict[str, Any]]:
        with self._lock:
            return self._read_jsonl(self.outbox_file, limit=limit)

    def ack_client_results(self, ids: Set[str]) -> int:
        """Xoa ngay ket qua khoi outbox va don dep ledger sau khi Windows app da luu."""
        if not ids:
            return 0
        with self._lock:
            rows = self._read_jsonl(self.outbox_file)
            kept: List[Dict[str, Any]] = []
            acked_keys: Set[str] = set()
            for r in rows:
                k = str(r.get("account_key", "") or "").strip() or extract_account_key(
                    r.get("line") or r.get("account") or r.get("email") or ""
                )
                if r.get("id") in ids:
                    if k:
                        acked_keys.add(k)
                else:
                    kept.append(r)
            removed = len(rows) - len(kept)
            if removed > 0:
                self._write_jsonl(self.outbox_file, kept)
                self._outbox_emails = {
                    str(r.get("account_key", "") or "").strip()
                    or extract_account_key(r.get("line") or r.get("account") or r.get("email") or "")
                    for r in kept
                    if r.get("account_key") or r.get("email") or r.get("account")
                }
                for k in acked_keys:
                    self.entries.pop(k, None)
                self._save_ledger()
            return removed

    def has_active_work(self) -> bool:
        with self._lock:
            return any(r.get("status") != "done" for r in self.entries.values())

    def get_stats(self) -> Dict[str, int]:
        with self._lock:
            total = len(self.entries)
            pending = sum(1 for r in self.entries.values() if r.get("status") == "pending")
            dispatched = sum(1 for r in self.entries.values() if r.get("status") == "dispatched")
            done = sum(1 for r in self.entries.values() if r.get("status") == "done")
            return {
                "total": total,
                "pending": pending,
                "dispatched": dispatched,
                "done": done,
                "outbox_to_client": len(self._outbox_emails),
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
