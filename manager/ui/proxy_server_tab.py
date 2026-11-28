"""Tab CRUD quan ly danh sach Proxy Server (NordVPN hoac Proxy ngoai Tinh / Xoay)."""

from typing import Any, Dict, List

from PyQt5.QtCore import Qt
from PyQt5.QtWidgets import (
    QAbstractItemView,
    QComboBox,
    QDialog,
    QFormLayout,
    QHBoxLayout,
    QHeaderView,
    QInputDialog,
    QLabel,
    QLineEdit,
    QMessageBox,
    QPushButton,
    QTableWidget,
    QTableWidgetItem,
    QTextEdit,
    QVBoxLayout,
    QWidget,
)


def _norm_url(raw: str) -> str:
    s = str(raw or "").strip().rstrip("/")
    if not s:
        return ""
    if not s.startswith("http://") and not s.startswith("https://"):
        s = "https://" + s
    return s


def _norm_item(item: Any) -> Dict[str, Any]:
    if isinstance(item, dict):
        u = _norm_url(item.get("url", ""))
        mode = "manual" if str(item.get("mode", "vpn")).lower() == "manual" else "vpn"
        p_type = "rotating" if str(item.get("proxy_type", "static")).lower() == "rotating" else "static"
        m_proxies = [str(x).strip() for x in (item.get("manual_proxies") or []) if str(x).strip()]
        return {
            "url": u,
            "mode": mode,
            "proxy_type": p_type,
            "manual_proxies": m_proxies,
            "nord_username": str(item.get("nord_username", "") or "").strip(),
            "nord_password": str(item.get("nord_password", "") or "").strip(),
        }
    return {
        "url": _norm_url(str(item or "")),
        "mode": "vpn",
        "proxy_type": "static",
        "manual_proxies": [],
        "nord_username": "",
        "nord_password": "",
    }


def _parse_proxy_line(line: str) -> Dict[str, Any]:
    raw = str(line or "").strip()
    if not raw:
        return _norm_item("")
    parts = [p.strip() for p in (raw.split("|") if "|" in raw else raw.split("\t") if "\t" in raw else raw.split())]
    url = _norm_url(parts[0] if parts else "")
    if len(parts) >= 2 and parts[1].lower() in ("static", "rotating", "tinh", "xoay"):
        p_type = "rotating" if parts[1].lower() in ("rotating", "xoay") else "static"
        m_list = [p.strip() for p in ",".join(parts[2:]).split(",") if p.strip()]
        return _norm_item({"url": url, "mode": "manual", "proxy_type": p_type, "manual_proxies": m_list})
    nu = parts[1] if len(parts) > 1 else ""
    np = parts[2] if len(parts) > 2 else ""
    return _norm_item({"url": url, "mode": "vpn", "nord_username": nu, "nord_password": np})


class _ProxyEditDialog(QDialog):
    def __init__(self, item: Dict[str, Any], parent=None):
        super().__init__(parent)
        self.setWindowTitle("Cấu hình Proxy Server")
        self.resize(460, 320)
        layout = QVBoxLayout(self)
        form = QFormLayout()

        self.txt_url = QLineEdit(item.get("url", ""))
        form.addRow("URL:", self.txt_url)

        self.cmb_mode = QComboBox()
        self.cmb_mode.addItems(["NordVPN", "Proxy Tĩnh", "Proxy Xoay"])
        if item.get("mode") == "manual":
            self.cmb_mode.setCurrentIndex(2 if item.get("proxy_type") == "rotating" else 1)
        else:
            self.cmb_mode.setCurrentIndex(0)
        self.cmb_mode.currentIndexChanged.connect(self._on_mode_changed)
        form.addRow("Loại:", self.cmb_mode)

        self.lbl_user = QLabel("Nord User:")
        self.txt_user = QLineEdit(item.get("nord_username", ""))
        form.addRow(self.lbl_user, self.txt_user)

        self.lbl_pass = QLabel("Nord Pass:")
        self.txt_pass = QLineEdit(item.get("nord_password", ""))
        form.addRow(self.lbl_pass, self.txt_pass)

        self.lbl_manual = QLabel("Danh sách proxy:")
        self.txt_manual = QTextEdit()
        self.txt_manual.setPlaceholderText("ip:port:user:pass\nhttp://user:pass@ip:port")
        self.txt_manual.setPlainText("\n".join(item.get("manual_proxies") or []))
        form.addRow(self.lbl_manual, self.txt_manual)

        layout.addLayout(form)

        row = QHBoxLayout()
        row.addStretch()
        btn_cancel = QPushButton("Hủy")
        btn_cancel.clicked.connect(self.reject)
        btn_ok = QPushButton("Lưu")
        btn_ok.clicked.connect(self.accept)
        row.addWidget(btn_cancel)
        row.addWidget(btn_ok)
        layout.addLayout(row)
        self._on_mode_changed()

    def _on_mode_changed(self) -> None:
        is_vpn = self.cmb_mode.currentIndex() == 0
        self.lbl_user.setVisible(is_vpn)
        self.txt_user.setVisible(is_vpn)
        self.lbl_pass.setVisible(is_vpn)
        self.txt_pass.setVisible(is_vpn)
        self.lbl_manual.setVisible(not is_vpn)
        self.txt_manual.setVisible(not is_vpn)

    def get_item(self) -> Dict[str, Any]:
        idx = self.cmb_mode.currentIndex()
        mode = "vpn" if idx == 0 else "manual"
        p_type = "rotating" if idx == 2 else "static"
        manual_list = [ln.strip() for ln in self.txt_manual.toPlainText().splitlines() if ln.strip()]
        return {
            "url": _norm_url(self.txt_url.text()),
            "mode": mode,
            "proxy_type": p_type,
            "manual_proxies": manual_list if mode == "manual" else [],
            "nord_username": self.txt_user.text().strip() if mode == "vpn" else "",
            "nord_password": self.txt_pass.text().strip() if mode == "vpn" else "",
        }


class ProxyServerCrudTab(QWidget):
    """Tab CRUD danh sach docker_proxy va co che VPN / Proxy ngoai tuong ung."""

    def __init__(self, parent=None):
        super().__init__(parent)
        self._items: List[Dict[str, Any]] = []
        self._init_ui()

    def _init_ui(self) -> None:
        layout = QVBoxLayout(self)
        layout.setSpacing(8)

        add_row = QHBoxLayout()
        self.txt_url = QLineEdit()
        self.txt_url.setPlaceholderText("https://proxy-1.onrender.com")
        self.cmb_kind = QComboBox()
        self.cmb_kind.addItems(["NordVPN", "Proxy Tĩnh", "Proxy Xoay"])
        btn_add = QPushButton("Thêm")
        btn_add.clicked.connect(self._on_add)
        btn_bulk = QPushButton("Dán nhiều dòng")
        btn_bulk.clicked.connect(self._on_bulk_add)
        add_row.addWidget(self.txt_url, 2)
        add_row.addWidget(self.cmb_kind, 1)
        add_row.addWidget(btn_add)
        add_row.addWidget(btn_bulk)
        layout.addLayout(add_row)

        self.lbl_count = QLabel("Proxy Server: 0")
        layout.addWidget(self.lbl_count)

        self.table = QTableWidget(0, 3)
        self.table.setHorizontalHeaderLabels(["URL Proxy Server", "Loại", "Cấu hình"])
        self.table.horizontalHeader().setSectionResizeMode(0, QHeaderView.Stretch)
        self.table.setSelectionBehavior(QAbstractItemView.SelectRows)
        self.table.setEditTriggers(QTableWidget.NoEditTriggers)
        self.table.itemDoubleClicked.connect(lambda _: self._on_edit())
        layout.addWidget(self.table)

        action_row = QHBoxLayout()
        btn_edit = QPushButton("Sửa")
        btn_edit.clicked.connect(self._on_edit)
        btn_delete = QPushButton("Xóa")
        btn_delete.clicked.connect(self._on_delete)
        btn_clear = QPushButton("Xóa hết")
        btn_clear.clicked.connect(self._on_clear_all)
        action_row.addWidget(btn_edit)
        action_row.addWidget(btn_delete)
        action_row.addStretch()
        action_row.addWidget(btn_clear)
        layout.addLayout(action_row)

    def set_items(self, items: List[Dict[str, Any]]) -> None:
        self._items = []
        seen = set()
        for raw in items or []:
            norm = _norm_item(raw)
            if norm["url"] and norm["url"] not in seen:
                seen.add(norm["url"])
                self._items.append(norm)
        self._render_table()

    def get_items(self) -> List[Dict[str, Any]]:
        return [dict(it) for it in self._items]

    @staticmethod
    def _describe_item(item: Dict[str, Any]) -> tuple[str, str]:
        if item.get("mode") == "manual":
            kind = "Proxy Xoay" if item.get("proxy_type") == "rotating" else "Proxy Tĩnh"
            cnt = len(item.get("manual_proxies") or [])
            return kind, f"{cnt} proxy"
        u = item.get("nord_username", "")
        return "NordVPN", (u if u else "Chưa nhập tài khoản")

    def _render_table(self) -> None:
        self.table.setRowCount(len(self._items))
        for r, item in enumerate(self._items):
            kind, detail = self._describe_item(item)
            self.table.setItem(r, 0, QTableWidgetItem(item["url"]))
            it_kind = QTableWidgetItem(kind)
            it_kind.setTextAlignment(Qt.AlignCenter)
            self.table.setItem(r, 1, it_kind)
            self.table.setItem(r, 2, QTableWidgetItem(detail))
        self.lbl_count.setText(f"Proxy Server: {len(self._items)}")

    def _on_add(self) -> None:
        u = _norm_url(self.txt_url.text())
        if not u:
            return
        if any(it["url"] == u for it in self._items):
            QMessageBox.information(self, "Thông báo", "URL này đã tồn tại.")
            return
        idx = self.cmb_kind.currentIndex()
        draft = _norm_item({
            "url": u,
            "mode": "vpn" if idx == 0 else "manual",
            "proxy_type": "rotating" if idx == 2 else "static",
        })
        dlg = _ProxyEditDialog(draft, self)
        if dlg.exec_() != QDialog.Accepted:
            return
        final_item = dlg.get_item()
        if not final_item["url"]:
            return
        self._items.append(final_item)
        self.txt_url.clear()
        self._render_table()

    def _on_bulk_add(self) -> None:
        text, ok = QInputDialog.getMultiLineText(
            self,
            "Dán danh sách Proxy Server",
            "Mỗi dòng: url | url|user|pass | url|static|p1,p2",
        )
        if not ok or not text.strip():
            return
        existing = {it["url"] for it in self._items}
        added = 0
        for ln in text.splitlines():
            parsed = _parse_proxy_line(ln)
            if parsed["url"] and parsed["url"] not in existing:
                existing.add(parsed["url"])
                self._items.append(parsed)
                added += 1
        self._render_table()
        QMessageBox.information(self, "Hoàn tất", f"Đã thêm {added} Proxy Server.")

    def _on_edit(self) -> None:
        row = self.table.currentRow()
        if row < 0 or row >= len(self._items):
            QMessageBox.information(self, "Thông báo", "Chọn một dòng để sửa.")
            return
        dlg = _ProxyEditDialog(self._items[row], self)
        if dlg.exec_() != QDialog.Accepted:
            return
        updated = dlg.get_item()
        if not updated["url"]:
            return
        if any(i != row and it["url"] == updated["url"] for i, it in enumerate(self._items)):
            QMessageBox.warning(self, "Trùng lặp", "URL này đã có trong danh sách.")
            return
        self._items[row] = updated
        self._render_table()

    def _on_delete(self) -> None:
        rows = sorted({idx.row() for idx in self.table.selectedIndexes()}, reverse=True)
        if not rows:
            QMessageBox.information(self, "Thông báo", "Chọn ít nhất một dòng để xóa.")
            return
        for r in rows:
            if 0 <= r < len(self._items):
                self._items.pop(r)
        self._render_table()

    def _on_clear_all(self) -> None:
        if not self._items:
            return
        ans = QMessageBox.question(
            self, "Xác nhận", "Xóa toàn bộ Proxy Server?",
            QMessageBox.Yes | QMessageBox.No,
        )
        if ans == QMessageBox.Yes:
            self._items.clear()
            self._render_table()
