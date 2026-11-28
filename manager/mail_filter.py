"""
Module loc, chuan hoa va phan loai email theo ten mien cho app_client.
Tich hop bo loc chat loc sieu nghiem ngat va ho tro da luong:
- Loai bo 100% email gia, username < 3 ky tu, chu don gach noi (j-u-y-f-a).
- Loai bo 100% password chua emoji, unicode la, password < 6 ky tu hoac placeholder.
- Chong trung lap xuyen suot qua seen_emails.txt.
"""

from concurrent.futures import ThreadPoolExecutor
import json
import os
import re
import sys
import threading
from typing import Dict, List, Optional, Set, Tuple

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(BASE_DIR)
for p in (BASE_DIR, PROJECT_ROOT):
    if p and p not in sys.path:
        sys.path.insert(0, p)

try:
    from manager.config import DATA_DIR, MICROSOFT_DOMAINS, TARGET_MAIL_GROUPS
except ImportError:
    from config import DATA_DIR, MICROSOFT_DOMAINS, TARGET_MAIL_GROUPS

_JUNK_DOMAINS = {
    "example.com",
    "test.com",
    "domain.com",
    "email.com",
    "sample.com",
    "none.com",
    "temp.com",
    "mailinator.com",
}

_BLACKLIST_PASSWORDS = {
    "not_used",
    "password",
    "pass",
    "123456",
    "12345678",
    "123456789",
    "qwerty",
    "admin",
    "default",
    "null",
    "none",
    "unknown",
    "changeme",
    "temp",
    "tester",
}

_SINGLE_CHAR_HYPHEN_REGEX = re.compile(r"^[a-zA-Z0-9](-[a-zA-Z0-9]){2,}$")
_SINGLE_CHAR_DOT_REGEX = re.compile(r"^[a-zA-Z0-9](\.[a-zA-Z0-9]){3,}$")


class MailFilter:
    def __init__(self, persistence_file: Optional[str] = None):
        self.persistence_file = persistence_file or os.path.join(
            DATA_DIR, "seen_emails.txt"
        )
        self.seen_emails: Set[str] = set()
        self._lock = threading.Lock()
        self._load_seen_cache()

    def _load_seen_cache(self) -> None:
        """Doc danh sach email da tung xu ly tu file cache de chong trung lap."""
        if os.path.exists(self.persistence_file):
            try:
                with open(self.persistence_file, "r", encoding="utf-8", errors="replace") as f:
                    for line in f:
                        email = line.strip().lower()
                        if email:
                            self.seen_emails.add(email)
            except Exception:
                pass

    def _save_seen_cache(self, new_emails: List[str]) -> None:
        """Luu them email moi vao file cache cuc bo."""
        if not new_emails:
            return
        os.makedirs(os.path.dirname(self.persistence_file), exist_ok=True)
        try:
            with open(self.persistence_file, "a", encoding="utf-8") as f:
                for email in new_emails:
                    f.write(f"{email}\n")
        except Exception:
            pass

    @staticmethod
    def is_valid_password(pwd: str, username: str, email: str) -> bool:
        """Kiem tra mat khau co phai la mat khau thuc hop le khong."""
        if not pwd or len(pwd) < 6 or len(pwd) > 128:
            return False

        # Chi chap nhan 100% ky tu ASCII in duoc (32-126). Loai bo hoan toan emoji va unicode la
        if not all(32 <= ord(c) <= 126 for c in pwd):
            return False

        pwd_lower = pwd.lower()
        if pwd_lower in _BLACKLIST_PASSWORDS:
            return False

        # Mat khau trung hoan toan voi username hoac email la du lieu rac
        if pwd_lower == username.lower() or pwd_lower == email.lower():
            return False

        # Mat khau chi gom 1 ky tu lap lai (vi du: '111111', 'aaaaaa')
        if len(set(pwd)) <= 1:
            return False

        return True

    @staticmethod
    def is_valid_email(raw_email: str) -> Optional[Tuple[str, str]]:
        """Kiem tra va xac thuc username va domain email co chuan xac khong."""
        if not raw_email or "@" not in raw_email:
            return None

        parts = raw_email.split("@")
        if len(parts) != 2:
            return None

        user, domain = parts[0].strip().lower(), parts[1].strip().lower()

        # 1. Kiem tra do dai username (toi thieu 3 ky tu, toi da 64)
        if len(user) < 3 or len(user) > 64:
            return None

        # 2. Bat buoc bat dau va ket thuc bang chu cai hoac chu so
        if not user[0].isalnum() or not user[-1].isalnum():
            return None

        # 3. Loai bo ky tu dac biet lien tiep
        for s in ("..", "--", "__", ".-", "-.", "._", "_."):
            if s in user:
                return None

        # 4. Loai bo mau spam chu cai don gach noi: j-u-y-f-a
        if _SINGLE_CHAR_HYPHEN_REGEX.match(user) or _SINGLE_CHAR_DOT_REGEX.match(user):
            return None

        # 5. Khong chap nhan username chi gom 1 ky tu lap lai
        if len(set(user)) <= 1:
            return None

        # 6. Kiem tra domain
        if domain in _JUNK_DOMAINS:
            return None

        if domain.endswith(".co") and any(m in domain for m in ("hotmail", "outlook", "live", "yahoo", "gmail")):
            return None

        if not re.match(r"^[a-zA-Z0-9-]+\.[a-zA-Z]{2,}(?:\.[a-zA-Z]{2,})?$", domain):
            return None

        return user, domain

    @classmethod
    def parse_line(cls, line: str) -> Optional[Tuple[str, str, str]]:
        """
        Tu dong phat hien email va mat khau tu mot dong du lieu bat ky.
        Ho tro moi loai phan cach: ':', '|', ';', tab, dau cach, dau phay.
        Tu dong bo qua cac truong du lieu thua phia sau (2FA, recovery mail, IP, User-Agent...).
        Loai bo 100% email va mat khau rac.
        """
        raw = line.strip().lstrip("\ufeff\u200b\u200c\u200d\u200e\u200f")
        if not raw or len(raw) < 10:
            return None

        # 1. Kiem tra dong co phai json khong
        if raw.startswith("{") and raw.endswith("}"):
            try:
                data = json.loads(raw)
                if isinstance(data, dict):
                    cand_email = None
                    for k in ("email", "mail", "user", "username", "account"):
                        if k in data and isinstance(data[k], str) and "@" in data[k]:
                            cand_email = data[k]
                            break
                    cand_pass = None
                    for k in ("password", "pass", "pwd", "matkhau"):
                        if k in data and isinstance(data[k], str) and data[k]:
                            cand_pass = data[k]
                            break
                    if cand_email and cand_pass:
                        email_info = cls.is_valid_email(cand_email)
                        if email_info:
                            user, domain = email_info
                            clean_email = f"{user}@{domain}"
                            clean_pass = cand_pass.strip().strip("\"'")
                            if cls.is_valid_password(clean_pass, user, clean_email):
                                return clean_email, clean_pass, domain
            except Exception:
                pass

        # 2. Tu dong tim email bang bieu thuc chinh quy trong dong
        matches = list(re.finditer(r"([a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+)", raw))
        if not matches:
            return None

        for match in matches:
            matched_email = match.group(1)
            email_info = cls.is_valid_email(matched_email)
            if not email_info:
                continue

            user, domain = email_info
            clean_email = f"{user}@{domain}"

            # Trich xuat phan chuoi ngay sau email
            after_part = raw[match.end():]
            if after_part:
                # Cat bo ky tu phan tach dau tien giua email va password (: | ; tab dau cach dau phay)
                start_idx = 0
                for idx, ch in enumerate(after_part):
                    if ch in (":", "|", ";", "\t", ",", " ", "-"):
                        start_idx = idx + 1
                    else:
                        break

                rest_after = after_part[start_idx:].strip()
                if rest_after:
                    # Thu cac ung vien password:
                    # Uu tien 1: Cat theo cac ky tu phan cach truong (vi co nhieu truong du lieu dang sau)
                    candidates = []
                    earliest_idx = len(rest_after)
                    for sep in (":", "|", ";", "\t", ",", " "):
                        pos = rest_after.find(sep)
                        if 0 <= pos < earliest_idx:
                            earliest_idx = pos

                    if earliest_idx < len(rest_after):
                        cand_token = rest_after[:earliest_idx].strip().strip("\"'")
                        if cand_token:
                            candidates.append(cand_token)

                    # Uu tien 2: Toan bo chuoi rest_after (truong hop khong co truong bo sung dang sau)
                    whole_cand = rest_after.strip().strip("\"'")
                    if whole_cand not in candidates:
                        candidates.append(whole_cand)

                    for cand in candidates:
                        if cls.is_valid_password(cand, user, clean_email):
                            return clean_email, cand, domain

            # Neu khong co password o phia sau, kiem tra phan chuoi truoc email (vi du: pass:email)
            before_part = raw[:match.start()].strip()
            if before_part:
                cand_before = re.split(r"[:|;\t, ]+", before_part)[-1].strip().strip("\"'")
                if cand_before and cls.is_valid_password(cand_before, user, clean_email):
                    return clean_email, cand_before, domain

        return None

    @staticmethod
    def resolve_domain_folder(domain: str) -> str:
        """Phan loai vao 4 nhom ten mien muc tieu (hotmail, outlook, yahoo, gmail) hoac other."""
        dl = str(domain or "").lower().strip()
        prefix = dl.split(".", 1)[0] if "." in dl else dl
        if prefix in ("hotmail", "live", "msn", "windowslive") or dl in MICROSOFT_DOMAINS:
            if "outlook" in prefix:
                return "outlook"
            return "hotmail"
        if prefix == "outlook":
            return "outlook"
        if prefix in ("yahoo", "ymail", "rocketmail"):
            return "yahoo"
        if prefix in ("gmail", "googlemail"):
            return "gmail"
        return "other"

    @classmethod
    def _parse_lines_chunk(
        cls, chunk: List[str]
    ) -> Tuple[List[Tuple[str, str, str]], List[str]]:
        """Phan tich hop le va phan loai data rac cho mot tap dong."""
        parsed_list: List[Tuple[str, str, str]] = []
        rac_list: List[str] = []
        for line in chunk:
            clean_line = line.strip()
            if not clean_line:
                continue
            item = cls.parse_line(clean_line)
            if item:
                parsed_list.append(item)
            else:
                rac_list.append(clean_line)
        return parsed_list, rac_list

    def filter_and_categorize(
        self, text_content: str, max_workers: int = 4
    ) -> Tuple[Dict[str, List[str]], List[str], List[str], int, int, int]:
        """
        Loc toan bo noi dung van ban:
        - Tu dong phat hien email:pass va loai bo cac truong du lieu phia sau.
        - Loai bo va gom toan bo data rac vao danh sach data_rac_lines.
        - Chong trung lap thread-safe qua seen_emails.txt.
        Tra ve: (domain_groups, microsoft_accounts, data_rac_lines, total_valid, total_duplicate, total_rac)
        """
        lines = text_content.splitlines()
        if not lines:
            return {}, [], [], 0, 0, 0

        parsed_results: List[Tuple[str, str, str]] = []
        data_rac_lines: List[str] = []

        if len(lines) >= 1000 and max_workers > 1:
            chunk_size = max(500, len(lines) // max_workers)
            chunks = [lines[i:i + chunk_size] for i in range(0, len(lines), chunk_size)]
            with ThreadPoolExecutor(max_workers=min(max_workers, len(chunks))) as executor:
                for chunk_parsed, chunk_rac in executor.map(self._parse_lines_chunk, chunks):
                    parsed_results.extend(chunk_parsed)
                    data_rac_lines.extend(chunk_rac)
        else:
            parsed_results, data_rac_lines = self._parse_lines_chunk(lines)

        domain_groups: Dict[str, List[str]] = {}
        target_accounts: List[str] = []
        newly_seen: List[str] = []

        total_valid = 0
        total_duplicate = 0

        with self._lock:
            for email, password, domain in parsed_results:
                folder_name = self.resolve_domain_folder(domain)
                if folder_name not in TARGET_MAIL_GROUPS and domain not in MICROSOFT_DOMAINS:
                    # Chi giu lai 4 nhom hotmail, outlook, yahoo, gmail; domain khac dua vao data rac
                    data_rac_lines.append(f"{email}:{password}")
                    continue

                if email in self.seen_emails:
                    total_duplicate += 1
                    continue

                self.seen_emails.add(email)
                newly_seen.append(email)
                total_valid += 1

                # Chi trich xuat dung chuan email:password de check, loai bo toan bo du thua
                clean_entry = f"{email}:{password}"
                group_key = folder_name if folder_name in TARGET_MAIL_GROUPS else "hotmail"

                if group_key not in domain_groups:
                    domain_groups[group_key] = []
                domain_groups[group_key].append(clean_entry)
                target_accounts.append(clean_entry)

            if newly_seen:
                self._save_seen_cache(newly_seen)

        total_rac = len(data_rac_lines)
        return domain_groups, target_accounts, data_rac_lines, total_valid, total_duplicate, total_rac

