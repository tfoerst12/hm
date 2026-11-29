"""
Module gọi Microsoft Graph API để:
1. Kiểm tra trạng thái sống/chết và làm mới access_token / refresh_token.
2. Tải toàn bộ thư mục + nội dung thư đầy đủ (kèm tệp đính kèm inline) về MailArchiveStore.
3. Tải file đính kèm theo yêu cầu khi người dùng mở đọc thư trên Web UI.
"""

from __future__ import annotations

import base64
import gc
import logging
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
import requests

try:
    from .config import MAIL_FOLDERS, MAX_PAGES_PER_FOLDER, REQUEST_TIMEOUT
    from .mail_store import MailArchiveStore
except ImportError:
    from config import MAIL_FOLDERS, MAX_PAGES_PER_FOLDER, REQUEST_TIMEOUT
    from mail_store import MailArchiveStore

logger = logging.getLogger("WorkerServiceMailFetcher")

MICROSOFT_CONSUMERS_TOKEN_URL = "https://login.microsoftonline.com/consumers/oauth2/v2.0/token"
MICROSOFT_COMMON_TOKEN_URL = "https://login.microsoftonline.com/common/oauth2/v2.0/token"
GRAPH_API_BASE = "https://graph.microsoft.com/v1.0/me"

DOWNLOAD_PAGE_SIZE = 50
DOWNLOAD_MAX_PAGES = max(MAX_PAGES_PER_FOLDER, 100)
INLINE_ATTACHMENT_MAX_BYTES = 262144
MESSAGE_SELECT_FIELDS = (
    "id,from,sender,toRecipients,ccRecipients,replyTo,subject,"
    "receivedDateTime,sentDateTime,isRead,hasAttachments,importance,"
    "bodyPreview,body,parentFolderId"
)


class MailFetcher:
    """Xử lý xác thực token và tải toàn bộ hộp thư qua Microsoft Graph API."""

    def __init__(
        self,
        timeout: Optional[float] = None,
        graph_base: Optional[str] = None,
        consumers_token_url: Optional[str] = None,
        common_token_url: Optional[str] = None,
    ):
        self.timeout = timeout or REQUEST_TIMEOUT
        self.graph_base = (graph_base or GRAPH_API_BASE).rstrip("/")
        self.consumers_token_url = consumers_token_url or MICROSOFT_CONSUMERS_TOKEN_URL
        self.common_token_url = common_token_url or MICROSOFT_COMMON_TOKEN_URL
        self._local = threading.local()

    def _get_session(self) -> requests.Session:
        sess = getattr(self._local, "session", None)
        if sess is None:
            sess = requests.Session()
            self._local.session = sess
        return sess

    def refresh_token_pair(self, refresh_token: str, client_id: str) -> Tuple[Optional[str], Optional[str], str]:
        """Làm mới access_token từ refresh_token; trả về (access_token, refresh_token_mới, lỗi)."""
        if not refresh_token or not client_id:
            return None, None, "Thiếu refresh_token hoặc client_id"

        attempts = (
            (self.consumers_token_url, "https://graph.microsoft.com/.default"),
            (
                self.common_token_url,
                "openid profile offline_access https://graph.microsoft.com/Mail.Read https://graph.microsoft.com/Files.Read User.Read",
            ),
        )
        sess = self._get_session()
        last_err = "Không làm mới được token"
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
                    data = resp.json()
                    tok = str(data.get("access_token") or "").strip()
                    new_rt = str(data.get("refresh_token") or "").strip()
                    if tok:
                        return tok, (new_rt or refresh_token.strip()), ""
                else:
                    try:
                        err_json = resp.json()
                        last_err = str(err_json.get("error_description") or err_json.get("error") or f"HTTP {resp.status_code}")[:160]
                    except Exception:
                        last_err = f"HTTP {resp.status_code}"
            except Exception as exc:
                last_err = str(exc)[:160]
            finally:
                if resp is not None:
                    try:
                        resp.close()
                    except Exception:
                        pass
        return None, None, last_err

    def verify_or_refresh_token(self, account_data: Dict[str, Any]) -> Dict[str, Any]:
        """Kiểm tra token còn sống không; tự làm mới qua refresh_token nếu access_token hết hạn."""
        access_token = str(account_data.get("access_token") or "").strip()
        refresh_token = str(account_data.get("refresh_token") or "").strip()
        client_id = str(account_data.get("client_id") or "").strip()
        sess = self._get_session()

        def _probe_me(tok: str) -> Tuple[bool, str]:
            if not tok:
                return False, "Không có access_token"
            resp = None
            try:
                resp = sess.get(self.graph_base, headers={"Authorization": f"Bearer {tok}"}, timeout=self.timeout)
                if resp.status_code == 200:
                    return True, ""
                return False, f"Graph API HTTP {resp.status_code}"
            except Exception as exc:
                return False, str(exc)[:160]
            finally:
                if resp is not None:
                    try:
                        resp.close()
                    except Exception:
                        pass

        ok, probe_err = _probe_me(access_token)
        if ok:
            return {
                "alive": True,
                "access_token": access_token,
                "refresh_token": refresh_token,
                "error": "",
            }

        if refresh_token and client_id:
            new_at, new_rt, ref_err = self.refresh_token_pair(refresh_token, client_id)
            if new_at:
                ok2, probe_err2 = _probe_me(new_at)
                if ok2:
                    account_data["access_token"] = new_at
                    if new_rt:
                        account_data["refresh_token"] = new_rt
                    return {
                        "alive": True,
                        "access_token": new_at,
                        "refresh_token": new_rt or refresh_token,
                        "error": "",
                    }
                probe_err = probe_err2
            elif ref_err:
                probe_err = ref_err

        return {
            "alive": False,
            "access_token": access_token,
            "refresh_token": refresh_token,
            "error": probe_err or "Token không còn hiệu lực",
        }

    def _fetch_folder_batch(self, access_token: str, url: str) -> List[Dict[str, Any]]:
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

    def _get_folder_metadata(self, access_token: str, folder_key: str, fallback_name: str) -> Optional[Dict[str, Any]]:
        headers = {"Authorization": f"Bearer {access_token}"}
        url = f"{self.graph_base}/mailFolders/{folder_key}"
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
                if not str(data.get("wellKnownName", "")).strip():
                    data["wellKnownName"] = folder_key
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

    def load_all_mail_folders(self, access_token: str) -> List[Dict[str, Any]]:
        """Khám phá toàn bộ thư mục hộp thư kèm thứ tự ưu tiên."""
        priority_map = {
            "inbox": 0,
            "junkemail": 1,
            "archive": 2,
            "sentitems": 3,
            "drafts": 4,
            "deleteditems": 6,
        }
        seen: Set[str] = set()
        ordered: List[Dict[str, Any]] = []
        queue_urls: List[str] = [f"{self.graph_base}/mailFolders"]

        while queue_urls:
            url = queue_urls.pop(0)
            for folder in self._fetch_folder_batch(access_token, url):
                folder_id = str(folder.get("id", "")).strip()
                if not folder_id or folder_id in seen:
                    continue
                seen.add(folder_id)
                display_name = str(folder.get("displayName") or folder.get("wellKnownName") or folder_id).strip()
                well_known = str(folder.get("wellKnownName") or "").strip().lower()
                priority = priority_map.get(well_known, 5)
                total_items = int(folder.get("totalItemCount", 0) or 0)
                ordered.append({
                    "id": folder_id,
                    "displayName": display_name,
                    "wellKnownName": well_known,
                    "totalItemCount": total_items,
                    "sort_order": priority,
                })
                if int(folder.get("childFolderCount", 0) or 0) > 0:
                    queue_urls.append(f"{self.graph_base}/mailFolders/{folder_id}/childFolders")

        if not ordered:
            for folder_key, fallback_name in MAIL_FOLDERS:
                meta = self._get_folder_metadata(access_token, folder_key, fallback_name)
                if not meta:
                    continue
                folder_id = str(meta.get("id", "")).strip()
                if not folder_id or folder_id in seen:
                    continue
                seen.add(folder_id)
                ordered.append({
                    "id": folder_id,
                    "displayName": str(meta.get("displayName") or fallback_name or folder_id).strip(),
                    "wellKnownName": str(meta.get("wellKnownName") or folder_key).strip().lower(),
                    "totalItemCount": int(meta.get("totalItemCount", 0) or 0),
                    "sort_order": priority_map.get(folder_key, 5),
                })

        ordered.sort(key=lambda item: (item["sort_order"], -item["totalItemCount"], item["displayName"].lower()))
        return ordered

    def _fetch_message_attachments(self, access_token: str, graph_msg_id: str) -> List[Dict[str, Any]]:
        """Lấy metadata tệp đính kèm và nội dung ảnh inline nhỏ để hiển thị offline."""
        headers = {"Authorization": f"Bearer {access_token}"}
        url = f"{self.graph_base}/messages/{graph_msg_id}/attachments"
        params = {"$select": "id,name,contentType,size,isInline"}
        sess = self._get_session()
        resp = None
        attachments_out: List[Dict[str, Any]] = []
        try:
            resp = sess.get(url, headers=headers, params=params, timeout=self.timeout)
            if resp.status_code != 200:
                return []
            items = resp.json().get("value", []) or []
        except Exception:
            return []
        finally:
            if resp is not None:
                try:
                    resp.close()
                except Exception:
                    pass

        for att in items:
            if not isinstance(att, dict):
                continue
            att_id = str(att.get("id", "")).strip()
            size = int(att.get("size", 0) or 0)
            is_inline = bool(att.get("isInline", False))
            record: Dict[str, Any] = {
                "id": att_id,
                "name": str(att.get("name", "attachment") or "attachment"),
                "contentType": str(att.get("contentType", "application/octet-stream") or "application/octet-stream"),
                "size": size,
                "isInline": is_inline,
                "contentId": str(att.get("contentId", "") or ""),
                "content_b64": "",
            }
            if is_inline and att_id and 0 < size <= INLINE_ATTACHMENT_MAX_BYTES:
                det_resp = None
                try:
                    det_resp = sess.get(f"{url}/{att_id}", headers=headers, timeout=self.timeout)
                    if det_resp.status_code == 200:
                        det_json = det_resp.json()
                        record["contentId"] = str(det_json.get("contentId") or record["contentId"] or "")
                        record["content_b64"] = str(det_json.get("contentBytes") or "")
                except Exception:
                    pass
                finally:
                    if det_resp is not None:
                        try:
                            det_resp.close()
                        except Exception:
                            pass
            attachments_out.append(record)
        return attachments_out

    def _download_folder_messages(
        self,
        *,
        initial_url: str,
        token: str,
        account_data: Dict[str, Any],
        account_key: str,
        folder_id: str,
        folder_name: str,
        folder_key: str,
        mail_store: Optional[MailArchiveStore],
        on_message_cb: Optional[Callable[[Dict[str, Any]], None]],
    ) -> Tuple[str, int]:
        url: Optional[str] = initial_url
        page = 0
        downloaded = 0
        sess = self._get_session()

        while url and page < DOWNLOAD_MAX_PAGES:
            page += 1
            headers = {"Authorization": f"Bearer {token}"}
            resp = None
            try:
                resp = sess.get(url, headers=headers, timeout=self.timeout)
                if resp.status_code == 401:
                    resp.close()
                    ref_res = self.verify_or_refresh_token(account_data)
                    if ref_res["alive"] and ref_res["access_token"]:
                        token = ref_res["access_token"]
                        if mail_store is not None:
                            mail_store.update_account_token(
                                account_key,
                                access_token=token,
                                refresh_token=ref_res.get("refresh_token"),
                                token_status="live",
                            )
                        headers = {"Authorization": f"Bearer {token}"}
                        resp = sess.get(url, headers=headers, timeout=self.timeout)
                elif resp.status_code == 429:
                    resp.close()
                    time.sleep(2.0)
                    resp = sess.get(url, headers=headers, timeout=self.timeout)

                if resp is None or resp.status_code != 200:
                    break

                data = resp.json()
                resp.close()
                resp = None

                items = data.get("value", []) or []
                if not items:
                    del data
                    break

                for item in items:
                    if not isinstance(item, dict):
                        continue
                    item["_folder_id"] = str(item.get("parentFolderId") or folder_id or "")
                    item["_folder_name"] = folder_name
                    item["_folder_key"] = folder_key
                    if item.get("hasAttachments") and item.get("id"):
                        item["_attachments"] = self._fetch_message_attachments(token, str(item["id"]))
                    if on_message_cb is not None:
                        on_message_cb(item)

                if mail_store is not None:
                    mail_store.upsert_messages_batch(account_key, items)

                downloaded += len(items)
                next_url = data.get("@odata.nextLink")
                del items, data
                gc.collect()
                url = next_url
            except Exception as exc:
                logger.debug("Loi tai thu %s (%s): %s", account_key, folder_name, exc)
                break
            finally:
                if resp is not None:
                    try:
                        resp.close()
                    except Exception:
                        pass

        return token, downloaded

    def download_full_mailbox(
        self,
        *,
        account_key: str,
        account_data: Dict[str, Any],
        mail_store: Optional[MailArchiveStore] = None,
        on_message_cb: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> Dict[str, Any]:
        """Tải toàn bộ thư của tài khoản xuống SQLite và trả về trạng thái token + số thư."""
        ver = self.verify_or_refresh_token(account_data)
        if not ver["alive"] or not ver["access_token"]:
            if mail_store is not None:
                mail_store.update_account_token(
                    account_key,
                    access_token=ver.get("access_token"),
                    refresh_token=ver.get("refresh_token"),
                    token_status="dead",
                    token_error=ver.get("error", ""),
                )
            return {"alive": False, "downloaded": 0, "error": ver.get("error", "")}

        token = ver["access_token"]
        if mail_store is not None:
            mail_store.update_account_token(
                account_key,
                access_token=token,
                refresh_token=ver.get("refresh_token"),
                token_status="live",
                token_error="",
            )

        folders = self.load_all_mail_folders(token)
        if mail_store is not None and folders:
            mail_store.upsert_folders(account_key, folders)

        total_downloaded = 0
        for folder in folders:
            fid = folder["id"]
            fname = folder["displayName"]
            fkey = folder["wellKnownName"]
            initial_url = (
                f"{self.graph_base}/mailFolders/{fid}/messages?"
                f"$top={DOWNLOAD_PAGE_SIZE}&$select={MESSAGE_SELECT_FIELDS}&$orderby=receivedDateTime desc"
            )
            token, cnt = self._download_folder_messages(
                initial_url=initial_url,
                token=token,
                account_data=account_data,
                account_key=account_key,
                folder_id=fid,
                folder_name=fname,
                folder_key=fkey,
                mail_store=mail_store,
                on_message_cb=on_message_cb,
            )
            total_downloaded += cnt

        if not folders or total_downloaded == 0:
            fallback_url = (
                f"{self.graph_base}/messages?"
                f"$top={DOWNLOAD_PAGE_SIZE}&$select={MESSAGE_SELECT_FIELDS}&$orderby=receivedDateTime desc"
            )
            token, cnt = self._download_folder_messages(
                initial_url=fallback_url,
                token=token,
                account_data=account_data,
                account_key=account_key,
                folder_id="inbox",
                folder_name="Inbox",
                folder_key="inbox",
                mail_store=mail_store,
                on_message_cb=on_message_cb,
            )
            total_downloaded += cnt

        return {"alive": True, "downloaded": total_downloaded, "error": ""}

    def fetch_attachment_bytes(
        self,
        account_data: Dict[str, Any],
        graph_message_id: str,
        attachment_id: str,
        mail_store: Optional[MailArchiveStore] = None,
        account_key: str = "",
    ) -> Optional[Dict[str, Any]]:
        """Tải nội dung file đính kèm trực tiếp từ Graph API khi người dùng tải xuống."""
        ver = self.verify_or_refresh_token(account_data)
        if not ver["alive"] or not ver["access_token"]:
            return None
        token = ver["access_token"]
        if mail_store is not None and account_key:
            mail_store.update_account_token(
                account_key,
                access_token=token,
                refresh_token=ver.get("refresh_token"),
                token_status="live",
            )
        url = f"{self.graph_base}/messages/{graph_message_id}/attachments/{attachment_id}"
        resp = None
        try:
            resp = self._get_session().get(url, headers={"Authorization": f"Bearer {token}"}, timeout=self.timeout)
            if resp.status_code != 200:
                return None
            data = resp.json()
            b64 = str(data.get("contentBytes") or "")
            raw_bytes = base64.b64decode(b64) if b64 else b""
            return {
                "name": str(data.get("name") or "attachment.bin"),
                "contentType": str(data.get("contentType") or "application/octet-stream"),
                "bytes": raw_bytes,
            }
        except Exception:
            return None
        finally:
            if resp is not None:
                try:
                    resp.close()
                except Exception:
                    pass
