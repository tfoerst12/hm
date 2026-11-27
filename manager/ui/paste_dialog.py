"""Hop thoai nhap du lieu tai khoan dau vao, loc rac va chia deu cho cac worker."""

from datetime import datetime
import os
from typing import Optional

from PyQt5.QtCore import QThread, pyqtSignal
from PyQt5.QtGui import QFont
from PyQt5.QtWidgets import (
    QApplication,
    QDialog,
    QHBoxLayout,
    QLabel,
    QMessageBox,
    QProgressBar,
    QPushButton,
    QTextEdit,
    QVBoxLayout,
)

from ui.url_dialog import UrlEditorDialog


class FilterDispatchWorker(QThread):
    finished_signal = pyqtSignal(bool, str)
    progress_signal = pyqtSignal(str)

    def __init__(self, raw_text: str, mail_filter, orchestrator, output_dir: str):
        super().__init__()
        self.raw_text = raw_text
        self.mail_filter = mail_filter
        self.orchestrator = orchestrator
        self.output_dir = output_dir

    def run(self) -> None:
        try:
            self.progress_signal.emit("Đang lọc dữ liệu...")
            domain_groups, ms_accounts, data_rac, valid_cnt, dup_cnt, rac_cnt = (
                self.mail_filter.filter_and_categorize(self.raw_text, max_workers=4)
            )
            date_str = datetime.now().strftime("%d%m%Y")

            if data_rac:
                day_dir = os.path.join(self.output_dir, date_str)
                os.makedirs(day_dir, exist_ok=True)
                rac_path = os.path.join(day_dir, "data_rac.txt")
                existing = []
                if os.path.exists(rac_path):
                    with open(rac_path, "r", encoding="utf-8", errors="replace") as f:
                        existing = [ln.strip() for ln in f if ln.strip()]
                merged = list(dict.fromkeys(existing + data_rac))
                with open(rac_path, "w", encoding="utf-8") as f:
                    f.write("\n".join(merged) + "\n")

            clean_base = os.path.join(self.output_dir, "Clean")
            for domain_name, lines in domain_groups.items():
                if domain_name in ("hotmail", "outlook") or not lines:
                    continue
                d_dir = os.path.join(clean_base, domain_name, date_str)
                os.makedirs(d_dir, exist_ok=True)
                p_path = os.path.join(d_dir, f"{domain_name}_clean.txt")
                existing = []
                if os.path.exists(p_path):
                    with open(p_path, "r", encoding="utf-8", errors="replace") as f:
                        existing = [ln.strip() for ln in f if ln.strip()]
                merged = list(dict.fromkeys(existing + lines))
                with open(p_path, "w", encoding="utf-8") as f:
                    f.write("\n".join(merged) + "\n")

            if ms_accounts:
                self.progress_signal.emit(f"Đang đánh thức và chia đều {len(ms_accounts)} tài khoản...")
                self.orchestrator.enqueue_accounts(ms_accounts)
                self.orchestrator.wake_all_workers(timeout=25.0)
                self.orchestrator.wake_services(timeout=20.0)
                self.orchestrator.dispatch_evenly()

            msg = f"Hợp lệ: {valid_cnt} | Rác: {rac_cnt} | Trùng: {dup_cnt} | Đưa vào check: {len(ms_accounts)}"
            self.finished_signal.emit(True, msg)
        except Exception as exc:
            self.finished_signal.emit(False, f"Lỗi xử lý: {exc}")


class PasteDataDialog(QDialog):
    def __init__(self, mail_filter, orchestrator, output_dir: str, parent=None):
        super().__init__(parent)
        self.mail_filter = mail_filter
        self.orchestrator = orchestrator
        self.output_dir = output_dir
        self.worker: Optional[FilterDispatchWorker] = None
        self.url_dialog = UrlEditorDialog(self.orchestrator, self)
        self._init_ui()

    def set_output_dir(self, new_dir: str) -> None:
        self.output_dir = new_dir

    def _init_ui(self) -> None:
        self.setWindowTitle("Nhập dữ liệu kiểm tra")
        self.resize(640, 460)

        layout = QVBoxLayout(self)
        layout.setContentsMargins(14, 14, 14, 14)
        layout.setSpacing(10)

        top_row = QHBoxLayout()
        lbl = QLabel("Dán danh sách tài khoản")
        f = QFont()
        f.setPointSize(10)
        f.setBold(True)
        lbl.setFont(f)
        top_row.addWidget(lbl)
        top_row.addStretch()

        btn_url = QPushButton("Sửa URL Worker")
        btn_url.clicked.connect(self._open_url_dialog)
        top_row.addWidget(btn_url)
        layout.addLayout(top_row)

        self.text_edit = QTextEdit()
        self.text_edit.setPlaceholderText("email:matkhau\nemail|matkhau")
        self.text_edit.textChanged.connect(self._on_text_changed)
        layout.addWidget(self.text_edit)

        status_row = QHBoxLayout()
        self.lbl_count = QLabel("Số dòng: 0")
        self.lbl_progress = QLabel("Sẵn sàng")
        self.lbl_progress.setStyleSheet("color: #666666;")
        status_row.addWidget(self.lbl_count)
        status_row.addStretch()
        status_row.addWidget(self.lbl_progress)
        layout.addLayout(status_row)

        self.progress_bar = QProgressBar()
        self.progress_bar.setRange(0, 0)
        self.progress_bar.setVisible(False)
        layout.addWidget(self.progress_bar)

        btn_row = QHBoxLayout()
        self.btn_paste = QPushButton("Dán từ Clipboard")
        self.btn_paste.clicked.connect(self._on_paste)
        self.btn_clear = QPushButton("Xóa trắng")
        self.btn_clear.clicked.connect(self._on_clear)
        self.btn_close = QPushButton("Đóng")
        self.btn_close.clicked.connect(self.hide)
        self.btn_start = QPushButton("Bắt đầu check")
        self.btn_start.setStyleSheet("background-color: #0066cc; color: white; font-weight: bold; padding: 6px 16px;")
        self.btn_start.clicked.connect(self._on_start)

        btn_row.addWidget(self.btn_paste)
        btn_row.addWidget(self.btn_clear)
        btn_row.addStretch()
        btn_row.addWidget(self.btn_close)
        btn_row.addWidget(self.btn_start)
        layout.addLayout(btn_row)

    def _open_url_dialog(self) -> None:
        self.url_dialog.load_to_ui()
        self.url_dialog.show()
        self.url_dialog.raise_()
        self.url_dialog.activateWindow()

    def _on_text_changed(self) -> None:
        lines = [ln for ln in self.text_edit.toPlainText().splitlines() if ln.strip()]
        self.lbl_count.setText(f"Số dòng: {len(lines)}")

    def _on_paste(self) -> None:
        txt = QApplication.clipboard().text()
        if txt:
            self.text_edit.setPlainText(txt)

    def _on_clear(self) -> None:
        self.text_edit.clear()
        self.lbl_progress.setText("Sẵn sàng")
        self.lbl_progress.setStyleSheet("color: #666666;")

    def _on_start(self) -> None:
        txt = self.text_edit.toPlainText().strip()
        if not txt:
            QMessageBox.warning(self, "Thông báo", "Vui lòng dán danh sách tài khoản.")
            return
        self._set_busy(True)
        self.worker = FilterDispatchWorker(txt, self.mail_filter, self.orchestrator, self.output_dir)
        self.worker.progress_signal.connect(self.lbl_progress.setText)
        self.worker.finished_signal.connect(self._on_finished)
        self.worker.start()

    def _on_finished(self, ok: bool, msg: str) -> None:
        self._set_busy(False)
        self.lbl_progress.setText(msg)
        if ok:
            self.lbl_progress.setStyleSheet("color: #009933; font-weight: bold;")
            self.text_edit.clear()
            QMessageBox.information(self, "Thành công", msg)
        else:
            self.lbl_progress.setStyleSheet("color: #cc0000; font-weight: bold;")
            QMessageBox.critical(self, "Lỗi", msg)

    def _set_busy(self, busy: bool) -> None:
        self.btn_start.setEnabled(not busy)
        self.btn_paste.setEnabled(not busy)
        self.btn_clear.setEnabled(not busy)
        self.text_edit.setReadOnly(busy)
        self.progress_bar.setVisible(busy)
