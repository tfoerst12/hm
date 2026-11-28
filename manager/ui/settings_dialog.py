"""Hop thoai cai dat he thong cho Manager."""

from typing import Any, Dict

from PyQt5.QtCore import pyqtSignal
from PyQt5.QtWidgets import (
    QCheckBox,
    QDialog,
    QFileDialog,
    QFormLayout,
    QHBoxLayout,
    QLineEdit,
    QMessageBox,
    QPushButton,
    QSpinBox,
    QVBoxLayout,
)

try:
    from manager.autostart import is_autostart_registered, set_autostart
    from manager.config import load_settings, save_settings
except ImportError:
    from autostart import is_autostart_registered, set_autostart
    from config import load_settings, save_settings


class SettingsDialog(QDialog):
    settings_saved_signal = pyqtSignal(dict)

    def __init__(self, parent=None):
        super().__init__(parent)
        self.settings: Dict[str, Any] = load_settings()
        self._init_ui()
        self.load_values()

    def _init_ui(self) -> None:
        self.setWindowTitle("Cài đặt")
        self.resize(480, 320)

        layout = QVBoxLayout(self)
        layout.setContentsMargins(14, 14, 14, 14)
        layout.setSpacing(10)

        form = QFormLayout()

        dir_row = QHBoxLayout()
        self.txt_output = QLineEdit()
        btn_browse = QPushButton("Chọn")
        btn_browse.clicked.connect(self._browse_dir)
        dir_row.addWidget(self.txt_output)
        dir_row.addWidget(btn_browse)
        form.addRow("Thư mục kết quả:", dir_row)

        self.spin_batch = QSpinBox()
        self.spin_batch.setRange(10, 10000)
        form.addRow("Số tài khoản mỗi lượt:", self.spin_batch)

        self.spin_threads = QSpinBox()
        self.spin_threads.setRange(1, 50)
        form.addRow("Số luồng mỗi worker:", self.spin_threads)

        self.spin_wake = QSpinBox()
        self.spin_wake.setRange(5, 300)
        form.addRow("Chu kỳ đánh thức:", self.spin_wake)

        self.txt_nord_user = QLineEdit()
        self.txt_nord_user.setPlaceholderText("NordVPN Service Username")
        form.addRow("NordVPN Username:", self.txt_nord_user)

        self.txt_nord_pass = QLineEdit()
        self.txt_nord_pass.setPlaceholderText("NordVPN Service Password")
        form.addRow("NordVPN Password:", self.txt_nord_pass)

        self.chk_proxy = QCheckBox("Bật NordVPN xoay IP")
        form.addRow("", self.chk_proxy)

        self.chk_autostart = QCheckBox("Khởi động cùng Windows")
        form.addRow("", self.chk_autostart)

        layout.addLayout(form)

        btn_row = QHBoxLayout()
        btn_row.addStretch()
        btn_cancel = QPushButton("Đóng")
        btn_cancel.clicked.connect(self.hide)
        btn_save = QPushButton("Lưu cài đặt")
        btn_save.setStyleSheet("background-color: #0066cc; color: white; font-weight: bold; padding: 6px 16px;")
        btn_save.clicked.connect(self._on_save)
        btn_row.addWidget(btn_cancel)
        btn_row.addWidget(btn_save)
        layout.addLayout(btn_row)

    def _browse_dir(self) -> None:
        chosen = QFileDialog.getExistingDirectory(self, "Chọn thư mục kết quả", self.txt_output.text())
        if chosen:
            self.txt_output.setText(chosen)

    def load_values(self) -> None:
        self.settings = load_settings()
        self.txt_output.setText(str(self.settings.get("output_dir", "")))
        self.spin_batch.setValue(int(self.settings.get("batch_size_per_worker", 500)))
        self.spin_threads.setValue(int(self.settings.get("thread_count", 10)))
        self.spin_wake.setValue(int(self.settings.get("wake_interval_seconds", 15)))
        self.txt_nord_user.setText(str(self.settings.get("nord_username", "")))
        self.txt_nord_pass.setText(str(self.settings.get("nord_password", "")))
        self.chk_proxy.setChecked(bool(self.settings.get("use_proxy", True)))
        self.chk_autostart.setChecked(is_autostart_registered())

    def _on_save(self) -> None:
        new_cfg = dict(self.settings)
        new_cfg["output_dir"] = self.txt_output.text().strip()
        new_cfg["batch_size_per_worker"] = self.spin_batch.value()
        new_cfg["thread_count"] = self.spin_threads.value()
        new_cfg["wake_interval_seconds"] = self.spin_wake.value()
        new_cfg["nord_username"] = self.txt_nord_user.text().strip()
        new_cfg["nord_password"] = self.txt_nord_pass.text().strip()
        new_cfg["use_proxy"] = self.chk_proxy.isChecked()
        new_cfg["autostart"] = self.chk_autostart.isChecked()
        new_cfg["proxies"] = []

        save_settings(new_cfg)
        set_autostart(self.chk_autostart.isChecked())
        self.settings_saved_signal.emit(new_cfg)
        QMessageBox.information(self, "Thành công", "Đã lưu cài đặt.")
        self.hide()
