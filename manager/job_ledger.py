"""
So cai quan ly toan bo tai khoan dau vao va ket qua tra ve cho Manager.
Dam bao 100% du lieu dau vao (vi du 1000 valid) phai ra du 1000 ket qua:
- Luu tru trang thai tung tai khoan (pending / dispatched / done) xuong o dia.
- Ghi ngay ket qua nhan tu worker_check (non-OK) va worker_service (OK + dich vu) ra file theo ngay.
- Tu dong thu hoi tai khoan neu worker bi sleep/restart hoac qua han ma chua co ket qua.
"""

from __future__ import annotations
from datetime import datetime
import json
import logging
import os
import re
import threading
import time
from typing import Any, Dict, List, Optional, Set, Tuple

logger = logging.getLogger("JobLedger")
_EMAIL_RE = re.compile(r"([a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+)")

RECHECK_CATEGORY_FILES: Tuple[Tuple[str, str, str], ...] = (
    ("error", "error.txt", "Error"),
    ("not_access_token", "not_access_token.txt", "Not Access Token"),
    ("too_many_requests", "too_many_requests.txt", "Too Many Requests"),
    ("help_us", "help_us.txt", "Help Us"),
)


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


class JobLedger:
    """Quan ly vong doi 100% tai khoan tu luc nhap vao den khi co ket qua cuoi cung."""

    def __init__(self, data_dir: str, output_dir: str):
        self.data_dir = data_dir
        self.output_dir = output_dir
        self.ledger_file = os.path.join(self.data_dir, "job_ledger.json")
        os.makedirs(self.data_dir, exist_ok=True)
        os.makedirs(self.output_dir, exist_ok=True)
        self._lock = threading.RLock()

        # entries: email -> {"account": str, "status": "pending"|"dispatched"|"done", "worker": str, "dispatched_at": float}
        self.entries: Dict[str, Dict[str, Any]] = {}
        self._load()

    def _load(self) -> None:
        if not os.path.exists(self.ledger_file):
            return
        try:
            with open(self.ledger_file, "r", encoding="utf-8", errors="replace") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    self.entries = data
            # Khi khoi dong lai app, chuyen cac tai khoan dang dispatched ve pending neu chua done
            recovered = 0
            for rec in self.entries.values():
                if rec.get("status") == "dispatched":
                    rec["status"] = "pending"
                    rec["worker"] = ""
                    rec["dispatched_at"] = 0.0
                    recovered += 1
            if recovered:
                self._save()
                logger.info("Phuc hoi %d tai khoan dang check do tu phien truoc", recovered)
        except Exception as exc:
            logger.warning("Loi doc job_ledger.json: %s", exc)

    def _save(self) -> None:
        try:
            tmp = self.ledger_file + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self.entries, f, ensure_ascii=False)
            os.replace(tmp, self.ledger_file)
        except Exception as exc:
            logger.error("Loi ghi job_ledger.json: %s", exc)

    def set_output_dir(self, new_dir: str) -> None:
        with self._lock:
            self.output_dir = new_dir
            os.makedirs(self.output_dir, exist_ok=True)

    def _resolve_entry_key(self, raw_account: str, email_fallback: str = "") -> str:
        k = extract_account_key(raw_account)
        if k and k in self.entries:
            return k
        em = (email_fallback or extract_email(raw_account)).strip().lower()
        if em and em in self.entries:
            return em
        return k or em

    def enqueue_valid_accounts(self, accounts: List[str]) -> int:
        """Them cac tai khoan valid vao so cai voi trang thai pending (reset done neu check lai)."""
        added = 0
        with self._lock:
            for acc in accounts:
                clean = str(acc).strip()
                key = extract_account_key(clean)
                if not key:
                    continue
                if key in self.entries:
                    if self.entries[key].get("status") == "done":
                        self.entries[key]["account"] = clean
                        self.entries[key]["status"] = "pending"
                        self.entries[key]["worker"] = ""
                        self.entries[key]["dispatched_at"] = 0.0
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
                self._save()
        return added

    def get_unreturned_accounts(self) -> List[str]:
        """Tra ve tat ca tai khoan da gui len he thong nhung chua co ket qua cuoi cung (status != done)."""
        with self._lock:
            return [
                rec["account"]
                for rec in self.entries.values()
                if rec.get("status") != "done" and str(rec.get("account", "")).strip()
            ]

    def get_pending_accounts(self) -> List[str]:
        with self._lock:
            return [
                rec["account"]
                for rec in self.entries.values()
                if rec.get("status") == "pending"
            ]

    def mark_dispatched(self, worker_url: str, accounts: List[str]) -> None:
        now = time.time()
        with self._lock:
            for acc in accounts:
                key = self._resolve_entry_key(acc)
                if key in self.entries and self.entries[key].get("status") != "done":
                    self.entries[key]["status"] = "dispatched"
                    self.entries[key]["worker"] = worker_url
                    self.entries[key]["dispatched_at"] = now
            self._save()

    def reclaim_from_worker(self, worker_url: str) -> int:
        """Thu hoi tat ca tai khoan chua done cua mot worker bi chet/restart ve pending."""
        reclaimed = 0
        with self._lock:
            for rec in self.entries.values():
                if rec.get("status") == "dispatched" and rec.get("worker") == worker_url:
                    rec["status"] = "pending"
                    rec["worker"] = ""
                    rec["dispatched_at"] = 0.0
                    reclaimed += 1
            if reclaimed:
                self._save()
        return reclaimed

    def save_non_ok_results(self, items: List[Dict[str, Any]]) -> List[str]:
        """Luu ket qua non-OK tu worker_check xuong o dia Windows va tra ve danh sach ID de ACK."""
        if not items:
            return []
        date_str = datetime.now().strftime("%d%m%Y")
        day_dir = os.path.join(self.output_dir, date_str)
        os.makedirs(day_dir, exist_ok=True)

        grouped: Dict[str, List[str]] = {}
        ack_ids: List[str] = []

        with self._lock:
            for item in items:
                item_id = str(item.get("id", "")).strip()
                em = str(item.get("email", "")).strip().lower()
                cat = str(item.get("category", "error")).strip() or "error"
                line = str(item.get("line", "")).strip()
                if line:
                    grouped.setdefault(cat, []).append(line)
                key = self._resolve_entry_key(line, em)
                if key in self.entries:
                    self.entries[key]["status"] = "done"
                if item_id:
                    ack_ids.append(item_id)

            for cat, lines in grouped.items():
                self._append_unique_lines(os.path.join(day_dir, f"{cat}.txt"), lines)

            self._save()
        return ack_ids

    def save_classified_results(self, items: List[Dict[str, Any]]) -> List[str]:
        """Luu ket qua OK da phan loai 26 dich vu tu worker_service xuong o dia Windows."""
        if not items:
            return []
        date_str = datetime.now().strftime("%d%m%Y")
        day_dir = os.path.join(self.output_dir, date_str)
        svc_dir = os.path.join(day_dir, "Services")
        os.makedirs(svc_dir, exist_ok=True)

        ok_lines: List[str] = []
        token_lines: List[str] = []
        service_lines: Dict[str, List[str]] = {}
        no_service_lines: List[str] = []
        ack_ids: List[str] = []

        with self._lock:
            for item in items:
                item_id = str(item.get("id", "")).strip()
                em = str(item.get("email", "")).strip().lower()
                acc = str(item.get("account", "")).strip() or em
                services = item.get("services", [])
                token_data = item.get("token_data", {})

                ok_lines.append(acc)
                if isinstance(token_data, dict) and token_data:
                    token_lines.append(json.dumps(token_data, ensure_ascii=False))

                if isinstance(services, list) and services:
                    for svc_name in services:
                        safe_name = str(svc_name).strip()
                        if safe_name:
                            service_lines.setdefault(safe_name, []).append(acc)
                else:
                    no_service_lines.append(acc)

                key = self._resolve_entry_key(acc, em)
                if key in self.entries:
                    self.entries[key]["status"] = "done"
                if item_id:
                    ack_ids.append(item_id)

            self._append_unique_lines(os.path.join(day_dir, "ok.txt"), ok_lines)
            self._append_unique_lines(os.path.join(day_dir, "tokens.jsonl"), token_lines)
            for svc_name, lines in service_lines.items():
                self._append_unique_lines(os.path.join(svc_dir, f"{svc_name}.txt"), lines)
            if no_service_lines:
                self._append_unique_lines(os.path.join(svc_dir, "No_Service.txt"), no_service_lines)

            self._save()
        return ack_ids

    def has_active_work(self) -> bool:
        """Tra ve True neu van con tai khoan chua done (dang pending hoac dispatched)."""
        with self._lock:
            return any(rec.get("status") != "done" for rec in self.entries.values())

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
            }

    def clear_completed(self) -> None:
        with self._lock:
            self.entries = {k: v for k, v in self.entries.items() if v.get("status") != "done"}
            self._save()

    def _find_recheck_day_dir(self, filenames: List[str]) -> Optional[str]:
        today_dir = os.path.join(self.output_dir, datetime.now().strftime("%d%m%Y"))
        for fname in filenames:
            fpath = os.path.join(today_dir, fname)
            if os.path.exists(fpath) and os.path.getsize(fpath) > 0:
                return today_dir
        if not os.path.exists(self.output_dir):
            return None
        dated_dirs: List[Tuple[datetime, str]] = []
        for entry in os.listdir(self.output_dir):
            full = os.path.join(self.output_dir, entry)
            if not os.path.isdir(full) or len(entry) != 8 or not entry.isdigit():
                continue
            try:
                dt = datetime.strptime(entry, "%d%m%Y")
                dated_dirs.append((dt, full))
            except ValueError:
                continue
        dated_dirs.sort(key=lambda item: item[0], reverse=True)
        for _dt, folder in dated_dirs:
            for fname in filenames:
                fpath = os.path.join(folder, fname)
                if os.path.exists(fpath) and os.path.getsize(fpath) > 0:
                    return folder
        return None

    def collect_recheck_accounts(self, categories: List[str], *, remove_from_files: bool = True) -> List[str]:
        """Lay danh sach email:password tu cac file non-OK da chon va xoa khoi file cu de check lai."""
        selected = {str(c).strip() for c in (categories or []) if str(c).strip()}
        cat_files = [fname for cat_id, fname, _lbl in RECHECK_CATEGORY_FILES if cat_id in selected]
        if not cat_files:
            return []

        with self._lock:
            day_dir = self._find_recheck_day_dir(cat_files)
            if not day_dir:
                return []

            collected: List[str] = []
            seen_keys: Set[str] = set()
            for fname in cat_files:
                fpath = os.path.join(day_dir, fname)
                if not os.path.exists(fpath):
                    continue
                try:
                    with open(fpath, "r", encoding="utf-8", errors="replace") as f:
                        raw_lines = [ln.strip() for ln in f if ln.strip()]
                except Exception:
                    continue

                kept_lines: List[str] = []
                for ln in raw_lines:
                    acc = ln.split(" | ", 1)[0].strip()
                    key = extract_account_key(acc)
                    if not key:
                        kept_lines.append(ln)
                        continue
                    if key not in seen_keys:
                        seen_keys.add(key)
                        collected.append(acc)
                    if key in self.entries:
                        self.entries[key]["status"] = "pending"
                        self.entries[key]["worker"] = ""
                        self.entries[key]["dispatched_at"] = 0.0

                if remove_from_files:
                    try:
                        with open(fpath, "w", encoding="utf-8") as f:
                            if kept_lines:
                                f.write("\n".join(kept_lines) + "\n")
                            f.flush()
                    except Exception:
                        pass

            if collected:
                self._save()
            return collected

    @staticmethod
    def _append_unique_lines(path: str, new_lines: List[str]) -> None:
        if not new_lines:
            return
        existing: List[str] = []
        if os.path.exists(path):
            try:
                with open(path, "r", encoding="utf-8", errors="replace") as f:
                    existing = [ln.strip() for ln in f if ln.strip()]
            except Exception:
                pass
        merged = list(dict.fromkeys(existing + new_lines))
        with open(path, "w", encoding="utf-8") as f:
            f.write("\n".join(merged) + "\n")
            f.flush()
            try:
                os.fsync(f.fileno())
            except Exception:
                pass
