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
from typing import Any, Dict, List, Optional, Set

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

try:
    from .config import REQUEST_TIMEOUT, SERVICES_DEFINITIONS
    from .mail_fetcher import MailFetcher
    from .mail_store import MailArchiveStore
except ImportError:
    from config import REQUEST_TIMEOUT, SERVICES_DEFINITIONS
    from mail_fetcher import MailFetcher
    from mail_store import MailArchiveStore

logger = logging.getLogger("ServiceDetector")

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
    def __init__(self, timeout: Optional[float] = None, mail_fetcher: Optional[MailFetcher] = None):
        self.timeout = timeout or REQUEST_TIMEOUT
        self.fetcher = mail_fetcher or MailFetcher(timeout=self.timeout)
        self.compiled_service_keywords: Dict[str, List[re.Pattern]] = {}
        self._service_domains: Dict[str, List[str]] = {}
        for service_name, rules in SERVICES_DEFINITIONS.items():
            self._service_domains[service_name] = rules.get("domains", [])
            patterns = []
            for kw in rules.get("keywords", []):
                p = re.compile(rf"\b{re.escape(kw.lower())}\b", re.IGNORECASE)
                patterns.append(p)
            self.compiled_service_keywords[service_name] = patterns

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

    def detect_services(
        self,
        account_data: Dict[str, Any],
        mail_store: Optional[MailArchiveStore] = None,
        account_key: str = "",
    ) -> Set[str]:
        """
        Tải toàn bộ thư mục + nội dung thư đầy đủ về MailArchiveStore (nếu truyền vào)
        và quét xác thực 2 lớp cho 26 dịch vụ trong cùng một lượt gọi Graph API.
        """
        matched_services: Set[str] = set()
        total_services_count = len(SERVICES_DEFINITIONS)

        def _on_msg(item: Dict[str, Any]) -> None:
            if len(matched_services) < total_services_count:
                self._check_message_against_services(item, matched_services)

        acct_k = account_key or str(account_data.get("account") or account_data.get("email") or "").strip().lower()
        res = self.fetcher.download_full_mailbox(
            account_key=acct_k,
            account_data=account_data,
            mail_store=mail_store,
            on_message_cb=_on_msg,
        )
        services_sorted = sorted(matched_services)
        if mail_store is not None and acct_k:
            mail_store.finalize_account_download(
                account_key=acct_k,
                services=services_sorted,
                token_status="live" if res.get("alive") else "dead",
                token_error=str(res.get("error") or ""),
            )
        logger.debug(
            "Tai khoan %s: tai %d thu, phat hien %d dich vu",
            acct_k,
            int(res.get("downloaded", 0) or 0),
            len(matched_services),
        )
        return matched_services
