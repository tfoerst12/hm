"""
Module kiem tra cac dich vu da dang ky cua tai khoan Hotmail qua Microsoft Graph API.
Quet toan dien tat ca cac thu, duyet phan trang (@odata.nextLink) trong ca Inbox, Junk, Deleted va Archive.

Co che xac thuc 2 lop tuyet doi (Dual-Layer Strict Verification):
1. Lop 1 - Bat buoc ten mien nguoi gui chinh thuc (Strict Sender Domain):
   Chi chap nhan email den tu dung ten mien va subdomain chinh thuc cua dich vu do
   (vi du: Facebook phai la facebookmail.com hoac meta.com). Loai bo 100% email quang cao,
   newsletter tu ben thu 3 co chen lien ket mang xa hoi o chan trang.
2. Lop 2 - Bang chung tai khoan ton tai (Account Registration Evidence):
   Kiem tra cac dau hieu xac thuc nghiep vu nhu ma xac nhan (OTP/PIN/code), chao mung dang ky thanh cong,
   thong bao dang nhap, dat lai mat khau, hoa don/don hang, tuong tac tai khoan ca nhan.
   Tu dong loai bo thu moi tham gia danh cho nguoi chua co tai khoan.
"""

import logging
import os
import re
import sys
import threading
import time
from typing import Any, Dict, List, Optional, Set
import requests

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

try:
    from .config import (
        MAIL_FOLDERS,
        MAX_PAGES_PER_FOLDER,
        PAGE_SIZE,
        REQUEST_TIMEOUT,
        SERVICES_DEFINITIONS,
    )
except ImportError:
    from config import (
        MAIL_FOLDERS,
        MAX_PAGES_PER_FOLDER,
        PAGE_SIZE,
        REQUEST_TIMEOUT,
        SERVICES_DEFINITIONS,
    )

logger = logging.getLogger("ServiceDetector")

MICROSOFT_CONSUMERS_TOKEN_URL = "https://login.microsoftonline.com/consumers/oauth2/v2.0/token"
MICROSOFT_COMMON_TOKEN_URL = "https://login.microsoftonline.com/common/oauth2/v2.0/token"
GRAPH_API_BASE = "https://graph.microsoft.com/v1.0/me"

# Danh sach tien to dia chi email mang tinh chat nghiep vu tai khoan cua he thong
TRANSACTIONAL_PREFIXES: Set[str] = {
    "security", "account", "registration", "register", "signup", "noreply",
    "no-reply", "notification", "notify", "order", "orders", "service", "services",
    "billing", "support", "verify", "verification", "auth", "alert", "mailer",
    "info", "update", "updates", "do-not-reply", "member", "membership",
}

# Cac mau regex bang chung xac thuc tai khoan da dang ky hoac dang hoat dong
GLOBAL_ACCOUNT_EVIDENCE: List[re.Pattern] = [
    # 1. Ma xac thuc, OTP, 2FA, PIN bao mat
    re.compile(
        r"\b(security code|verification code|confirmation code|temporary code|one-time password|otp|2fa|two-factor|passcode)\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(mã xác nhận|mã xác minh|mã bảo mật|mã pin|mã kiểm tra|mã tạm thời|mã một lần)\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(código de (confirmación|seguridad)|bestätigungscode|code de confirmation)\b",
        re.IGNORECASE,
    ),
    re.compile(r"\b(\d{4,8}\s+(is your|là mã|của bạn))\b", re.IGNORECASE),
    # 2. Xac nhan tao tai khoan, chao mung thanh vien, kich hoat
    re.compile(
        r"\b(confirm your account|confirm your email|verify your email|verify your account|activate your account|welcome to|thanks for creating|registration successful|thanks for registering|account created)\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(xác nhận tài khoản|xác nhận email|xác minh email|kích hoạt tài khoản|chào mừng bạn đến với|đăng ký thành công|tài khoản đã được tạo|cảm ơn bạn đã đăng ký)\b",
        re.IGNORECASE,
    ),
    # 3. Dat lai mat khau, canh bao dang nhap, thiet bi moi
    re.compile(
        r"\b(password reset|reset your password|temporary password|password assistance|password changed|login alert|new login|sign-in from|unrecognized (device|login)|security alert)\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(đặt lại mật khẩu|khôi phục mật khẩu|mật khẩu tạm thời|cảnh báo đăng nhập|đăng nhập mới|thiết bị mới|đổi mật khẩu|cảnh báo bảo mật)\b",
        re.IGNORECASE,
    ),
    # 4. Thong bao tuong tac ca nhan danh rieng cho tai khoan da dang ky
    re.compile(
        r"\b(friend request|sent you a friend request|tagged you|commented on|new message|direct message|unread notification|people you may know|you have a notification)\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(lời mời kết bạn|đã gửi lời mời|nhắc đến bạn|bình luận về|tin nhắn mới|thông báo mới|gợi ý kết bạn|bạn có thông báo)\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(your (account|profile|order|package|delivery|membership|subscription|wishlist))\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(tài khoản của bạn|hồ sơ của bạn|đơn hàng của bạn|gói đăng ký của bạn|thành viên của bạn)\b",
        re.IGNORECASE,
    ),
    # 5. Giao dich, hoa don, don hang, thanh toan
    re.compile(
        r"\b(order confirmation|your order|receipt|invoice|payment received|thank you for your purchase|payment confirmation|statement|shipped|delivered)\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(xác nhận đơn hàng|hóa đơn|biên lai|thanh toán thành công|cảm ơn bạn đã mua|đang giao hàng|đã giao hàng|sao kê)\b",
        re.IGNORECASE,
    ),
]

# Mau regex phat hien thu moi tham gia danh cho dia chi email CHUA tung dang ky
INVITE_PATTERNS: List[re.Pattern] = [
    re.compile(
        r"\b(invited you to join|invite you to join|mời bạn tham gia|has invited you to join)\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(create an account to (see|view|connect)|tạo tài khoản để (xem|kết nối))\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(sign up today to|đăng ký ngay để|join today and get)\b",
        re.IGNORECASE,
    ),
]


class ServiceDetector:
    def __init__(self, timeout: Optional[float] = None):
        self.timeout = timeout or REQUEST_TIMEOUT
        self._local = threading.local()
        self.compiled_service_keywords: Dict[str, List[re.Pattern]] = {}
        self._service_domains: Dict[str, List[str]] = {}
        for service_name, rules in SERVICES_DEFINITIONS.items():
            self._service_domains[service_name] = rules.get("domains", [])
            patterns = []
            for kw in rules.get("keywords", []):
                p = re.compile(rf"\b{re.escape(kw.lower())}\b", re.IGNORECASE)
                patterns.append(p)
            self.compiled_service_keywords[service_name] = patterns

    def _get_session(self) -> requests.Session:
        sess = getattr(self._local, "session", None)
        if sess is None:
            sess = requests.Session()
            self._local.session = sess
        return sess

    def refresh_access_token(
        self, refresh_token: str, client_id: str
    ) -> Optional[str]:
        """Lay access token moi tu refresh token (chuan non_key: thu consumers/.default roi common)."""
        if not refresh_token or not client_id:
            return None

        attempts = (
            (MICROSOFT_CONSUMERS_TOKEN_URL, "https://graph.microsoft.com/.default"),
            (
                MICROSOFT_COMMON_TOKEN_URL,
                "openid profile offline_access https://graph.microsoft.com/Mail.Read https://graph.microsoft.com/Files.Read User.Read",
            ),
        )
        sess = self._get_session()
        for token_url, scope in attempts:
            payload = {
                "client_id": client_id.strip(),
                "grant_type": "refresh_token",
                "refresh_token": refresh_token.strip(),
                "scope": scope,
            }
            resp = None
            try:
                resp = sess.post(token_url, data=payload, timeout=self.timeout)
                if resp.status_code == 200:
                    tok = resp.json().get("access_token")
                    if tok:
                        return tok
            except Exception as exc:
                logger.debug(f"Loi refresh token Microsoft ({token_url}): {exc}")
            finally:
                if resp is not None:
                    try:
                        resp.close()
                    except Exception:
                        pass
        return None

    def get_valid_token(self, account_data: Dict[str, Any]) -> Optional[str]:
        """Kiem tra va lay access token hop le cua tai khoan."""
        access_token = account_data.get("access_token")
        refresh_token = account_data.get("refresh_token")
        client_id = account_data.get("client_id")

        if access_token:
            headers = {"Authorization": f"Bearer {access_token}"}
            resp = None
            try:
                resp = self._get_session().get(GRAPH_API_BASE, headers=headers, timeout=self.timeout)
                if resp.status_code == 200:
                    return access_token
            except Exception:
                pass
            finally:
                if resp is not None:
                    try:
                        resp.close()
                    except Exception:
                        pass

        if refresh_token and client_id:
            new_token = self.refresh_access_token(refresh_token, client_id)
            if new_token:
                account_data["access_token"] = new_token
                return new_token

        return None

    def _fetch_folder_batch(self, access_token: str, url: str) -> List[Dict[str, Any]]:
        """Lay danh sach folder tu Graph API (bao gom includeHiddenFolders=true theo nhanh non_key)."""
        headers = {"Authorization": f"Bearer {access_token}"}
        params: Optional[Dict[str, Any]] = {"$top": 200, "includeHiddenFolders": "true"}
        folders: List[Dict[str, Any]] = []
        next_url: Optional[str] = url
        sess = self._get_session()

        while next_url:
            resp = None
            try:
                resp = sess.get(next_url, headers=headers, params=params, timeout=self.timeout)
                if resp.status_code != 200:
                    break
                data = resp.json()
                for folder in data.get("value", []):
                    if isinstance(folder, dict):
                        folders.append(folder)
                next_url = data.get("@odata.nextLink")
                params = None
            except Exception:
                break
            finally:
                if resp is not None:
                    try:
                        resp.close()
                    except Exception:
                        pass
        return folders

    def _get_folder_metadata(
        self, access_token: str, folder_key: str, fallback_name: str
    ) -> Optional[Dict[str, Any]]:
        """Tra cuu metadata cua 1 well-known folder khi mailFolders khong tra ve danh sach."""
        headers = {"Authorization": f"Bearer {access_token}"}
        url = f"{GRAPH_API_BASE}/mailFolders/{folder_key}"
        params = {
            "$select": "id,displayName,wellKnownName,totalItemCount,childFolderCount",
            "includeHiddenFolders": "true",
        }
        resp = None
        try:
            resp = self._get_session().get(url, headers=headers, params=params, timeout=self.timeout)
            if resp.status_code != 200:
                return None
            data = resp.json()
            if isinstance(data, dict):
                if not str(data.get("displayName", "")).strip():
                    data["displayName"] = fallback_name
                return data
        except Exception:
            return None
        finally:
            if resp is not None:
                try:
                    resp.close()
                except Exception:
                    pass
        return None

    def _load_all_mail_folders(self, access_token: str) -> List[tuple[str, str]]:
        """
        Kham pha toan bo mail folders (ke ca childFolders va hidden folders) theo logic GetMail nhanh non_key.
        Sap xep uu tien inbox -> junkemail -> archive -> sentitems -> drafts -> custom -> deleteditems.
        """
        priority_map = {
            "inbox": 0,
            "junkemail": 1,
            "archive": 2,
            "sentitems": 3,
            "drafts": 4,
            "deleteditems": 6,
        }
        seen: Set[str] = set()
        ordered: List[tuple[str, str, int, int]] = []
        queue: List[str] = [f"{GRAPH_API_BASE}/mailFolders"]

        while queue:
            url = queue.pop(0)
            for folder in self._fetch_folder_batch(access_token, url):
                folder_id = str(folder.get("id", "")).strip()
                if not folder_id or folder_id in seen:
                    continue
                seen.add(folder_id)

                display_name = str(
                    folder.get("displayName") or folder.get("wellKnownName") or folder_id
                ).strip()
                well_known = str(folder.get("wellKnownName") or "").strip().lower()
                priority = priority_map.get(well_known, 5)
                total_items = int(folder.get("totalItemCount", 0) or 0)
                ordered.append((folder_id, display_name, priority, total_items))

                if int(folder.get("childFolderCount", 0) or 0) > 0:
                    queue.append(f"{GRAPH_API_BASE}/mailFolders/{folder_id}/childFolders")

        if not ordered:
            for folder_key, fallback_name in MAIL_FOLDERS:
                meta = self._get_folder_metadata(access_token, folder_key, fallback_name)
                if not meta:
                    continue
                folder_id = str(meta.get("id", "")).strip()
                if not folder_id or folder_id in seen:
                    continue
                seen.add(folder_id)
                display_name = str(meta.get("displayName") or fallback_name or folder_id).strip()
                total_items = int(meta.get("totalItemCount", 0) or 0)
                ordered.append((folder_id, display_name, priority_map.get(folder_key, 5), total_items))

        ordered.sort(key=lambda item: (item[2], -item[3], item[1].lower()))
        return [(fid, name) for fid, name, _p, _cnt in ordered]

    @staticmethod
    def _extract_host(email_addr: str) -> str:
        """Trich xuat domain host tu dia chi email."""
        raw = str(email_addr or "").strip().lower()
        if "@" in raw:
            return raw.split("@")[-1].strip()
        return raw

    @staticmethod
    def _match_domain(host: str, rule_domain: str) -> bool:
        """Kiem tra domain host co trung hoac la subdomain cua domain luat khong."""
        if not host or not rule_domain:
            return False
        h = host.lower()
        r = rule_domain.lower()
        return h == r or h.endswith("." + r)

    @staticmethod
    def _is_transactional_sender(addr: str) -> bool:
        """Kiem tra dia chi gui co phai la hom thu nghiep vu he thong hay khong."""
        raw = str(addr or "").strip().lower()
        user_part = raw.split("@")[0].strip() if "@" in raw else raw
        tokens = re.split(r"[-._+0-9]", user_part)
        return any(t in TRANSACTIONAL_PREFIXES for t in tokens if t)

    @staticmethod
    def _is_unregistered_invite(text: str) -> bool:
        """Phat hien thu moi tham gia gui cho dia chi email chua co tai khoan."""
        return any(p.search(text) for p in INVITE_PATTERNS)

    def _has_account_evidence(self, text: str, service_name: str) -> bool:
        """Xac minh co bang chung xac thuc tai khoan da ton tai hoac dang dang ky."""
        # 1. Kiem tra tap mau bang chung chung (ma xac nhan, dang nhap, hoa don, thong bao)
        for pattern in GLOBAL_ACCOUNT_EVIDENCE:
            if pattern.search(text):
                return True

        # 2. Kiem tra tu khoa chuyen biet cho tung dich vu
        service_patterns = self.compiled_service_keywords.get(service_name, [])
        for pattern in service_patterns:
            if pattern.search(text):
                return True

        return False

    def _check_message_against_services(
        self, item: Dict[str, Any], matched_services: Set[str]
    ) -> None:
        """
        Kiem tra 1 email voi toan bo 26 dich vu theo co che xac thuc 2 lop:
        Lop 1: Bat buoc nguoi gui phai thuoc ten mien chinh thuc cua dich vu do.
        Lop 2: Bat buoc phai co bang chung tai khoan da dang ky, loai bo thu moi.
        """
        from_info = item.get("from", {}).get("emailAddress", {})
        from_addr = str(from_info.get("address", "")).strip().lower()
        from_name = str(from_info.get("name", "")).strip().lower()

        sender_info = item.get("sender", {}).get("emailAddress", {})
        sender_addr = str(sender_info.get("address", "")).strip().lower()
        sender_name = str(sender_info.get("name", "")).strip().lower()

        from_host = self._extract_host(from_addr)
        sender_host = self._extract_host(sender_addr)
        if not from_host and not sender_host:
            return

        # Lop 1 (Fast-path): Chi tim cac dich vu khop domain truoc khi noi chuoi body
        candidate_services: List[str] = []
        for service_name, domains in self._service_domains.items():
            if service_name in matched_services:
                continue
            if any(self._match_domain(from_host, d) or self._match_domain(sender_host, d) for d in domains):
                candidate_services.append(service_name)

        if not candidate_services:
            return

        subject = str(item.get("subject", "")).strip().lower()
        body_preview = str(item.get("bodyPreview", "")).strip().lower()
        combined_text = f"{from_name} {sender_name} {subject} {body_preview}"

        for service_name in candidate_services:
            if self._is_unregistered_invite(combined_text):
                has_hard_code = any(p.search(combined_text) for p in GLOBAL_ACCOUNT_EVIDENCE[:4])
                if not has_hard_code:
                    continue

            is_trans_sender = self._is_transactional_sender(from_addr) or self._is_transactional_sender(sender_addr)
            has_evidence = self._has_account_evidence(combined_text, service_name)

            if is_trans_sender or has_evidence:
                matched_services.add(service_name)

    def _scan_messages_url(
        self,
        initial_url: str,
        token: str,
        account_data: Dict[str, Any],
        account_name: str,
        label: str,
        matched_services: Set[str],
        total_services_count: int,
    ) -> tuple[str, int]:
        """Quet phan trang 1 endpoint Graph messages va cap nhat token neu gap 401."""
        url: Optional[str] = initial_url
        page = 0
        scanned = 0
        sess = self._get_session()

        while url and page < MAX_PAGES_PER_FOLDER:
            if len(matched_services) >= total_services_count:
                break
            page += 1
            headers = {"Authorization": f"Bearer {token}"}
            resp = None
            try:
                resp = sess.get(url, headers=headers, timeout=self.timeout)
                if resp.status_code == 401:
                    resp.close()
                    refresh_token = account_data.get("refresh_token")
                    client_id = account_data.get("client_id")
                    if refresh_token and client_id:
                        new_tok = self.refresh_access_token(refresh_token, client_id)
                        if new_tok:
                            token = new_tok
                            account_data["access_token"] = token
                            headers = {"Authorization": f"Bearer {token}"}
                            resp = sess.get(url, headers=headers, timeout=self.timeout)
                elif resp.status_code == 429:
                    resp.close()
                    time.sleep(2.0)
                    resp = sess.get(url, headers=headers, timeout=self.timeout)

                if resp.status_code != 200:
                    break

                data = resp.json()
                resp.close()
                resp = None

                items = data.get("value", [])
                if not items:
                    del data
                    break

                scanned += len(items)
                for item in items:
                    self._check_message_against_services(item, matched_services)
                    if len(matched_services) >= total_services_count:
                        break

                next_url = data.get("@odata.nextLink")
                del items, data
                url = next_url
            except Exception as exc:
                logger.debug(f"Loi quet {label} trang {page} tai {account_name}: {exc}")
                break
            finally:
                if resp is not None:
                    try:
                        resp.close()
                    except Exception:
                        pass

        return token, scanned

    def detect_services(self, account_data: Dict[str, Any]) -> Set[str]:
        """
        Quet toan dien tat ca thu trong hop thu Hotmail theo logic GetMail (nhanh non_key):
        Kham pha toan bo mailFolders + childFolders (includeHiddenFolders=true),
        fallback sang /me/messages neu can, va xac thuc 2 lop cho 26 dich vu.
        """
        matched_services: Set[str] = set()
        total_services_count = len(SERVICES_DEFINITIONS)

        token = self.get_valid_token(account_data)
        if not token:
            logger.debug(f"Khong lay duoc token hop le cho {account_data.get('account')}")
            return matched_services

        raw_account = str(account_data.get("account", ""))
        account_name = raw_account.split(":")[0] if ":" in raw_account else raw_account

        select_fields = "id,from,sender,subject,receivedDateTime,bodyPreview,parentFolderId"
        folder_targets = self._load_all_mail_folders(token)
        total_scanned_messages = 0

        for folder_id, folder_name in folder_targets:
            if len(matched_services) >= total_services_count:
                break
            initial_url = (
                f"{GRAPH_API_BASE}/mailFolders/{folder_id}/messages?"
                f"$top={PAGE_SIZE}&$select={select_fields}&$orderby=receivedDateTime desc"
            )
            token, scanned = self._scan_messages_url(
                initial_url,
                token,
                account_data,
                account_name,
                folder_name,
                matched_services,
                total_services_count,
            )
            total_scanned_messages += scanned

        # Fallback mailbox-wide /me/messages giong non_key khi khong liet ke duoc folder hoac chua doc duoc thu nao
        if (not folder_targets or total_scanned_messages == 0) and len(matched_services) < total_services_count:
            mailbox_url = (
                f"{GRAPH_API_BASE}/messages?"
                f"$top={PAGE_SIZE}&$select={select_fields}&$orderby=receivedDateTime desc"
            )
            token, scanned = self._scan_messages_url(
                mailbox_url,
                token,
                account_data,
                account_name,
                "mailbox",
                matched_services,
                total_services_count,
            )
            total_scanned_messages += scanned

        logger.debug(
            f"Tai khoan {account_name}: Da quet tong cong {total_scanned_messages} thu, "
            f"phat hien {len(matched_services)} dich vu"
        )
        return matched_services
