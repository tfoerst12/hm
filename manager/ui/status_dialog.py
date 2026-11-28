"""Hop thoai theo doi trang thai tat ca Worker Check va Worker Service, tu dong lam moi moi 5 phut."""

from datetime import datetime
from typing import Optional

from PyQt5.QtCore import Qt, QThread, QTimer, pyqtSignal
from PyQt5.QtGui import QColor
from PyQt5.QtWidgets import (
    QDialog,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QPushButton,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
)

REFRESH_INTERVAL_MS = 5 * 60 * 1000  # 5 phut


class StatusRefreshWorker(QThread):
    finished_signal = pyqtSignal()

    def __init__(self, orchestrator):
        super().__init__()
        self.orchestrator = orchestrator

    def run(self) -> None:
        try:
            self.orchestrator.refresh_all_statuses(timeout=10.0)
        finally:
            self.finished_signal.emit()


class StatusDialog(QDialog):
    def __init__(self, orchestrator, parent=None):
        super().__init__(parent)
        self.orchestrator = orchestrator
        self._worker: Optional[StatusRefreshWorker] = None
        self._init_ui()
        self.timer = QTimer(self)
        self.timer.timeout.connect(self.trigger_refresh)

    def _init_ui(self) -> None:
        self.setWindowTitle("Trạng thái hệ thống")
        self.resize(760, 440)

        layout = QVBoxLayout(self)
        layout.setContentsMargins(14, 14, 14, 14)
        layout.setSpacing(10)

        self.lbl_summary = QLabel("Đang tải...")
        self.lbl_summary.setStyleSheet("font-weight: bold;")
        layout.addWidget(self.lbl_summary)

        self.table = QTableWidget(0, 5)
        self.table.setHorizontalHeaderLabels(["Loại", "URL Worker", "Trạng thái", "Luồng", "Số lượng / Hàng đợi"])
        self.table.horizontalHeader().setSectionResizeMode(1, QHeaderView.Stretch)
        self.table.setEditTriggers(QTableWidget.NoEditTriggers)
        layout.addWidget(self.table)

        btn_row = QHBoxLayout()
        self.btn_refresh = QPushButton("Làm mới ngay")
        self.btn_refresh.clicked.connect(self.trigger_refresh)
        self.lbl_updated = QLabel("Tự động làm mới: 5 phút/lần")
        self.lbl_updated.setStyleSheet("color: #666666;")
        btn_close = QPushButton("Đóng")
        btn_close.clicked.connect(self.hide)
        btn_row.addWidget(self.btn_refresh)
        btn_row.addWidget(self.lbl_updated)
        btn_row.addStretch()
        btn_row.addWidget(btn_close)
        layout.addLayout(btn_row)

    def showEvent(self, event) -> None:
        super().showEvent(event)
        self.render_table()
        self.trigger_refresh()
        self.timer.start(REFRESH_INTERVAL_MS)

    def hideEvent(self, event) -> None:
        self.timer.stop()
        super().hideEvent(event)

    def trigger_refresh(self) -> None:
        if self._worker is not None and self._worker.isRunning():
            return
        self.btn_refresh.setEnabled(False)
        self.btn_refresh.setText("Đang kiểm tra...")
        self._worker = StatusRefreshWorker(self.orchestrator)
        self._worker.finished_signal.connect(self._on_refresh_done)
        self._worker.start()

    def _on_refresh_done(self) -> None:
        self.btn_refresh.setEnabled(True)
        self.btn_refresh.setText("Làm mới ngay")
        self.lbl_updated.setText(f"Cập nhật lúc: {datetime.now().strftime('%H:%M:%S')} | Tự động: 5 phút/lần")
        self.render_table()

    def render_table(self) -> None:
        data = self.orchestrator.get_summary()
        st = data["stats"]
        self.lbl_summary.setText(
            f"Worker Check: {data['online_workers']}/{data['total_workers']} Online | "
            f"Worker Service: {data['online_services']}/{data['total_services']} Online | "
            f"Proxy: {data.get('online_proxies', 0)}/{data.get('total_proxies', 0)} Online | "
            f"Đã xong: {st['done']}/{st['total']} | Chờ: {st['pending']}"
        )

        all_rows = data.get("workers", []) + data.get("services", []) + data.get("proxy_servers", [])
        self.table.setRowCount(len(all_rows))
        for i, w in enumerate(all_rows):
            kind_item = QTableWidgetItem(w["kind"])
            kind_item.setTextAlignment(Qt.AlignCenter)
            self.table.setItem(i, 0, kind_item)

            self.table.setItem(i, 1, QTableWidgetItem(w["url"]))

            st_item = QTableWidgetItem(w["state"])
            st_item.setTextAlignment(Qt.AlignCenter)
            if "LƯU LƯỢNG" in str(w["state"]).upper():
                st_item.setForeground(QColor("#d97706"))
            elif not w["is_online"] or w["state"] == "ERROR":
                st_item.setForeground(QColor("#cc0000"))
            elif w["state"] == "RUNNING":
                st_item.setForeground(QColor("#0066cc"))
            else:
                st_item.setForeground(QColor("#009933"))
            self.table.setItem(i, 2, st_item)

            th_item = QTableWidgetItem(str(w["active_threads"]))
            th_item.setTextAlignment(Qt.AlignCenter)
            self.table.setItem(i, 3, th_item)

            tot_item = QTableWidgetItem(str(w["total_accounts"]))
            tot_item.setTextAlignment(Qt.AlignCenter)
            self.table.setItem(i, 4, tot_item)
