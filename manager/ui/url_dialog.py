"""Hop thoai CRUD danh sach URL cho tat ca Worker Check va Worker Service."""

from typing import Callable, List

from PyQt5.QtCore import Qt, pyqtSignal
from PyQt5.QtWidgets import (
    QAbstractItemView,
    QDialog,
    QHBoxLayout,
    QInputDialog,
    QLabel,
    QLineEdit,
    QListWidget,
    QMessageBox,
    QPushButton,
    QTabWidget,
    QVBoxLayout,
    QWidget,
)

try:
    from manager.config import (
        load_docker_managers,
        load_proxy_server_configs,
        load_worker_services,
        load_workers,
        save_docker_managers,
        save_proxy_servers,
        save_worker_services,
        save_workers,
    )
    from manager.ui.proxy_server_tab import ProxyServerCrudTab
except ImportError:
    from config import (
        load_docker_managers,
        load_proxy_server_configs,
        load_worker_services,
        load_workers,
        save_docker_managers,
        save_proxy_servers,
        save_worker_services,
        save_workers,
    )
    from ui.proxy_server_tab import ProxyServerCrudTab


def _normalize_url(raw: str) -> str:
    s = str(raw or "").strip().rstrip("/")
    if not s:
        return ""
    if not s.startswith("http://") and not s.startswith("https://"):
        s = "https://" + s
    return s


class _UrlCrudTab(QWidget):
    """Tab CRUD dung chung cho danh sach URL (Them, Xem, Sua, Xoa)."""

    def __init__(self, title: str, parent=None):
        super().__init__(parent)
        self.title = title
        self._init_ui()

    def _init_ui(self) -> None:
        layout = QVBoxLayout(self)
        layout.setSpacing(8)

        # Hang nhap them moi URL
        add_row = QHBoxLayout()
        self.txt_input = QLineEdit()
        self.txt_input.setPlaceholderText("https://worker.onrender.com")
        self.txt_input.returnPressed.connect(self._on_add)
        btn_add = QPushButton("Thêm")
        btn_add.clicked.connect(self._on_add)
        btn_bulk = QPushButton("Dán nhiều dòng")
        btn_bulk.clicked.connect(self._on_bulk_add)
        add_row.addWidget(self.txt_input)
        add_row.addWidget(btn_add)
        add_row.addWidget(btn_bulk)
        layout.addLayout(add_row)

        self.lbl_count = QLabel(f"{self.title}: 0")
        layout.addWidget(self.lbl_count)

        # Danh sach URL (ho tro chon nhieu dong, double-click de sua)
        self.list_widget = QListWidget()
        self.list_widget.setSelectionMode(QAbstractItemView.ExtendedSelection)
        self.list_widget.itemDoubleClicked.connect(lambda _: self._on_edit())
        layout.addWidget(self.list_widget)

        # Thanh nut Sua / Xoa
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

    def set_urls(self, urls: List[str]) -> None:
        self.list_widget.clear()
        seen = set()
        for raw in urls:
            u = _normalize_url(raw)
            if u and u not in seen:
                seen.add(u)
                self.list_widget.addItem(u)
        self._update_count()

    def get_urls(self) -> List[str]:
        return [self.list_widget.item(i).text().strip() for i in range(self.list_widget.count())]

    def _update_count(self) -> None:
        self.lbl_count.setText(f"{self.title}: {self.list_widget.count()}")

    def _on_add(self) -> None:
        u = _normalize_url(self.txt_input.text())
        if not u:
            return
        if u in self.get_urls():
            QMessageBox.information(self, "Thông báo", "URL này đã tồn tại.")
            return
        self.list_widget.addItem(u)
        self.txt_input.clear()
        self._update_count()

    def _on_bulk_add(self) -> None:
        text, ok = QInputDialog.getMultiLineText(self, "Dán nhiều URL", "Mỗi dòng một URL:")
        if not ok or not text.strip():
            return
        existing = set(self.get_urls())
        added = 0
        for line in text.splitlines():
            u = _normalize_url(line)
            if u and u not in existing:
                self.list_widget.addItem(u)
                existing.add(u)
                added += 1
        self._update_count()
        if added:
            QMessageBox.information(self, "Thành công", f"Đã thêm {added} URL mới.")

    def _on_edit(self) -> None:
        item = self.list_widget.currentItem()
        if not item:
            QMessageBox.warning(self, "Thông báo", "Vui lòng chọn một URL để sửa.")
            return
        new_val, ok = QInputDialog.getText(self, "Sửa URL", "Nhập URL mới:", text=item.text())
        if not ok:
            return
        u = _normalize_url(new_val)
        if not u:
            return
        current_urls = self.get_urls()
        row = self.list_widget.row(item)
        if u in current_urls and current_urls.index(u) != row:
            QMessageBox.warning(self, "Thông báo", "URL mới bị trùng với dòng khác.")
            return
        item.setText(u)

    def _on_delete(self) -> None:
        selected = self.list_widget.selectedItems()
        if not selected:
            QMessageBox.warning(self, "Thông báo", "Vui lòng chọn URL cần xóa.")
            return
        for item in selected:
            self.list_widget.takeItem(self.list_widget.row(item))
        self._update_count()

    def _on_clear_all(self) -> None:
        if self.list_widget.count() == 0:
            return
        ans = QMessageBox.question(
            self, "Xác nhận", "Xóa toàn bộ danh sách URL trong mục này?",
            QMessageBox.Yes | QMessageBox.No,
        )
        if ans == QMessageBox.Yes:
            self.list_widget.clear()
            self._update_count()


class _SingleManagerTab(QWidget):
    """Tab quan ly duy nhat 1 URL Docker Manager (Sua / Xoa)."""

    def __init__(self, parent=None):
        super().__init__(parent)
        self._init_ui()

    def _init_ui(self) -> None:
        layout = QVBoxLayout(self)
        layout.setSpacing(10)

        layout.addWidget(QLabel("URL Docker Manager duy nhất:"))
        row = QHBoxLayout()
        self.txt_url = QLineEdit()
        self.txt_url.setPlaceholderText("https://docker-manager.onrender.com")
        btn_edit = QPushButton("Sửa")
        btn_edit.clicked.connect(self._on_edit)
        btn_delete = QPushButton("Xóa")
        btn_delete.clicked.connect(self._on_delete)
        row.addWidget(self.txt_url)
        row.addWidget(btn_edit)
        row.addWidget(btn_delete)
        layout.addLayout(row)

        self.lbl_state = QLabel("Chưa cấu hình")
        self.lbl_state.setStyleSheet("color: #666666;")
        layout.addWidget(self.lbl_state)
        layout.addStretch()

        self.txt_url.textChanged.connect(self._refresh_state)

    def set_url(self, urls: List[str]) -> None:
        first = _normalize_url(urls[0]) if urls else ""
        self.txt_url.setText(first)
        self._refresh_state()

    def get_urls(self) -> List[str]:
        u = _normalize_url(self.txt_url.text())
        return [u] if u else []

    def _refresh_state(self) -> None:
        u = _normalize_url(self.txt_url.text())
        self.lbl_state.setText(f"Đang dùng: {u}" if u else "Chưa có URL Docker Manager")

    def _on_edit(self) -> None:
        new_val, ok = QInputDialog.getText(
            self, "Sửa Docker Manager", "Nhập URL mới:", text=self.txt_url.text()
        )
        if ok:
            self.txt_url.setText(_normalize_url(new_val))

    def _on_delete(self) -> None:
        if not self.txt_url.text().strip():
            return
        ans = QMessageBox.question(
            self, "Xác nhận", "Xóa URL Docker Manager hiện tại?",
            QMessageBox.Yes | QMessageBox.No,
        )
        if ans == QMessageBox.Yes:
            self.txt_url.clear()


class UrlEditorDialog(QDialog):
    urls_updated_signal = pyqtSignal()

    def __init__(self, orchestrator, parent=None):
        super().__init__(parent)
        self.orchestrator = orchestrator
        self._init_ui()
        self.load_to_ui()

    def _init_ui(self) -> None:
        self.setWindowTitle("Quản lý URL Worker")
        self.resize(580, 460)

        layout = QVBoxLayout(self)
        layout.setContentsMargins(14, 14, 14, 14)
        layout.setSpacing(10)

        self.tabs = QTabWidget()
        self.tab_manager = _SingleManagerTab()
        self.tab_check = _UrlCrudTab("Worker Check")
        self.tab_service = _UrlCrudTab("Worker Service")
        self.tab_proxy = ProxyServerCrudTab()
        self.tabs.addTab(self.tab_manager, "Docker Manager")
        self.tabs.addTab(self.tab_check, "Worker Check")
        self.tabs.addTab(self.tab_service, "Worker Service")
        self.tabs.addTab(self.tab_proxy, "Proxy Server")
        layout.addWidget(self.tabs)

        btn_row = QHBoxLayout()
        btn_row.addStretch()
        btn_cancel = QPushButton("Đóng")
        btn_cancel.clicked.connect(self.hide)
        btn_save = QPushButton("Lưu thay đổi")
        btn_save.setStyleSheet("background-color: #0066cc; color: white; font-weight: bold; padding: 6px 16px;")
        btn_save.clicked.connect(self._on_save)
        btn_row.addWidget(btn_cancel)
        btn_row.addWidget(btn_save)
        layout.addLayout(btn_row)

    def load_to_ui(self) -> None:
        self.tab_manager.set_url(load_docker_managers())
        self.tab_check.set_urls(load_workers())
        self.tab_service.set_urls(load_worker_services())
        self.tab_proxy.set_items(load_proxy_server_configs())

    def _on_save(self) -> None:
        m_urls = self.tab_manager.get_urls()
        w_urls = self.tab_check.get_urls()
        s_urls = self.tab_service.get_urls()
        p_items = self.tab_proxy.get_items()
        if not w_urls:
            QMessageBox.warning(self, "Thông báo", "Cần ít nhất một URL Worker Check.")
            return

        save_docker_managers(m_urls)
        save_workers(w_urls)
        save_worker_services(s_urls)
        save_proxy_servers(p_items)
        self.orchestrator.set_docker_managers(m_urls)
        synced = self.orchestrator.sync_urls_to_docker_manager(w_urls, s_urls, p_items) if m_urls else False
        self.urls_updated_signal.emit()
        note = " (đã đồng bộ lên Docker Manager)" if synced else ""
        dm_txt = m_urls[0] if m_urls else "Đã xóa"
        QMessageBox.information(
            self, "Thành công",
            f"Docker Manager: {dm_txt}\nWorker Check: {len(w_urls)} | Worker Service: {len(s_urls)} | Proxy Server: {len(p_items)}{note}",
        )
        self.hide()
