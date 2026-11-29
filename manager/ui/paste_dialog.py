"""Hop thoai nhap du lieu tai khoan dau vao, loc rac va chia deu cho cac worker."""

from datetime import datetime
import os
from typing import List, Optional

from PyQt5.QtCore import QThread, pyqtSignal
from PyQt5.QtGui import QFont
from PyQt5.QtWidgets import (
    QApplication,
    QCheckBox,
    QDialog,
    QHBoxLayout,
    QLabel,
    QMessageBox,
    QProgressBar,
    QPushButton,
    QTextEdit,
    QVBoxLayout,
)

from job_ledger import RECHECK_CATEGORY_FILES
from ui.url_dialog import UrlEditorDialog


def _dispatch_accounts_to_manager(accounts: List[str], orchestrator, progress_signal) -> int:
    if not accounts:
        return 0
    progress_signal.emit(f"Đang gửi {len(accounts)} tài khoản lên Docker Manager...")
    sent_count = orchestrator.enqueue_accounts(accounts)
    if sent_count <= 0:
        progress_signal.emit("Đang đánh thức Docker Manager để gửi lại...")
        orchestrator.wake_all_workers(timeout=25.0)
        sent_count = orchestrator.dispatch_evenly()
    return sent_count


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
            _, check_accounts, data_rac, valid_cnt, dup_cnt, rac_cnt = (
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

            sent_count = _dispatch_accounts_to_manager(check_accounts, self.orchestrator, self.progress_signal)
            if check_accounts and sent_count <= 0:
                msg = f"Hợp lệ: {valid_cnt} | Rác: {rac_cnt} | Trùng: {dup_cnt} | Chờ kết nối Docker Manager"
            else:
                msg = f"Hợp lệ: {valid_cnt} | Rác: {rac_cnt} | Trùng: {dup_cnt} | Đã gửi check: {sent_count}"
            self.finished_signal.emit(True, msg)
        except Exception as exc:
            self.finished_signal.emit(False, f"Lỗi xử lý: {exc}")


class RecheckWorker(QThread):
    finished_signal = pyqtSignal(bool, str)
    progress_signal = pyqtSignal(str)

    def __init__(self, categories: List[str], orchestrator):
        super().__init__()
        self.categories = list(categories)
        self.orchestrator = orchestrator

    def run(self) -> None:
        try:
            self.progress_signal.emit("Đang gom tài khoản check lại...")
            accounts = self.orchestrator.ledger.collect_recheck_accounts(self.categories, remove_from_files=True)
            if not accounts:
                self.finished_signal.emit(False, "Không có tài khoản cần check lại.")
                return
            sent_count = _dispatch_accounts_to_manager(accounts, self.orchestrator, self.progress_signal)
            if sent_count <= 0:
                msg = f"Đã đưa {len(accounts)} tài khoản vào hàng chờ Docker Manager"
            else:
                msg = f"Đã gửi check lại: {sent_count} tài khoản"
            self.finished_signal.emit(True, msg)
        except Exception as exc:
            self.finished_signal.emit(False, f"Lỗi xử lý: {exc}")


class ResendUnreturnedWorker(QThread):
    finished_signal = pyqtSignal(bool, str)
    progress_signal = pyqtSignal(str)

    def __init__(self, orchestrator):
        super().__init__()
        self.orchestrator = orchestrator

    def run(self) -> None:
        try:
            self.progress_signal.emit("Đang gửi lại tài khoản chưa có kết quả...")
            count = self.orchestrator.resend_unreturned_accounts()
            if count <= 0:
                self.finished_signal.emit(False, "Không có tài khoản chưa nhận kết quả.")
                return
            self.finished_signal.emit(True, f"Đã gửi lại: {count} tài khoản")
        except Exception as exc:
            self.finished_signal.emit(False, f"Lỗi xử lý: {exc}")


class PasteDataDialog(QDialog):
    def __init__(self, mail_filter, orchestrator, output_dir: str, parent=None):
        super().__init__(parent)
        self.mail_filter = mail_filter
        self.orchestrator = orchestrator
        self.output_dir = output_dir
        self.worker: Optional[QThread] = None
        self.recheck_checks: dict[str, QCheckBox] = {}
        self.url_dialog = UrlEditorDialog(self.orchestrator, self)
        self._init_ui()

    def set_output_dir(self, new_dir: str) -> None:
        self.output_dir = new_dir

    def _init_ui(self) -> None:
        self.setWindowTitle("Nhập dữ liệu kiểm tra")
        self.resize(680, 500)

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

        recheck_row = QHBoxLayout()
        recheck_row.setSpacing(12)
        lbl_recheck = QLabel("Check lại:")
        lbl_recheck.setStyleSheet("font-weight: bold;")
        recheck_row.addWidget(lbl_recheck)
        for cat_id, _fname, label_txt in RECHECK_CATEGORY_FILES:
            chk = QCheckBox(label_txt)
            chk.setChecked(True)
            self.recheck_checks[cat_id] = chk
            recheck_row.addWidget(chk)
        recheck_row.addStretch()
        self.btn_recheck = QPushButton("Check lại")
        self.btn_recheck.setStyleSheet("background-color: #d97706; color: white; font-weight: bold; padding: 5px 12px;")
        self.btn_recheck.clicked.connect(self._on_recheck)
        recheck_row.addWidget(self.btn_recheck)
        layout.addLayout(recheck_row)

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
        self.btn_resend = QPushButton("Gửi lại chưa xong")
        self.btn_resend.setStyleSheet("background-color: #475569; color: white; font-weight: bold; padding: 6px 12px;")
        self.btn_resend.clicked.connect(self._on_resend_unreturned)
        self.btn_start = QPushButton("Bắt đầu check")
        self.btn_start.setStyleSheet("background-color: #0066cc; color: white; font-weight: bold; padding: 6px 16px;")
        self.btn_start.clicked.connect(self._on_start)

        btn_row.addWidget(self.btn_paste)
        btn_row.addWidget(self.btn_clear)
        btn_row.addStretch()
        btn_row.addWidget(self.btn_resend)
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

    def _on_recheck(self) -> None:
        selected = [cid for cid, chk in self.recheck_checks.items() if chk.isChecked()]
        if not selected:
            QMessageBox.warning(self, "Thông báo", "Vui lòng chọn ít nhất 1 loại cần check lại.")
            return
        self._set_busy(True)
        self.worker = RecheckWorker(selected, self.orchestrator)
        self.worker.progress_signal.connect(self.lbl_progress.setText)
        self.worker.finished_signal.connect(self._on_recheck_finished)
        self.worker.start()

    def _on_recheck_finished(self, ok: bool, msg: str) -> None:
        self._set_busy(False)
        self.lbl_progress.setText(msg)
        if ok:
            self.lbl_progress.setStyleSheet("color: #009933; font-weight: bold;")
            QMessageBox.information(self, "Thành công", msg)
        else:
            self.lbl_progress.setStyleSheet("color: #d97706; font-weight: bold;")
            QMessageBox.warning(self, "Thông báo", msg)

    def _on_resend_unreturned(self) -> None:
        self._set_busy(True)
        self.worker = ResendUnreturnedWorker(self.orchestrator)
        self.worker.progress_signal.connect(self.lbl_progress.setText)
        self.worker.finished_signal.connect(self._on_recheck_finished)
        self.worker.start()

    def _set_busy(self, busy: bool) -> None:
        self.btn_start.setEnabled(not busy)
        self.btn_paste.setEnabled(not busy)
        self.btn_clear.setEnabled(not busy)
        self.btn_recheck.setEnabled(not busy)
        self.btn_resend.setEnabled(not busy)
        for chk in self.recheck_checks.values():
            chk.setEnabled(not busy)
        self.text_edit.setReadOnly(busy)
        self.progress_bar.setVisible(busy)
