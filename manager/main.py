"""
Entry point ung dung Manager chay duoi khay he thong Windows:
- Nhan du lieu dau vao, loc rac va chia deu cho cac worker_check.
- Khi co viec: danh thuc worker_check & worker_service lien tuc, keo ket qua & ACK xoa ngay.
- Khi het viec: dung danh thuc de worker nghi ngot.
"""

import logging
import os
import subprocess
import sys
import time
from threading import Event, Thread

from PyQt5.QtCore import Qt
from PyQt5.QtGui import QColor, QFont, QIcon, QPainter, QPixmap
from PyQt5.QtWidgets import QAction, QApplication, QMenu, QSystemTrayIcon

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(BASE_DIR)
MEIPASS_DIR = getattr(sys, "_MEIPASS", None)
for p in (BASE_DIR, PROJECT_ROOT, MEIPASS_DIR):
    if p and p not in sys.path:
        sys.path.insert(0, p)

from config import DATA_DIR, load_settings
from mail_filter import MailFilter
from orchestrator import ManagerOrchestrator
from ui.paste_dialog import PasteDataDialog
from ui.settings_dialog import SettingsDialog
from ui.status_dialog import StatusDialog

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [%(levelname)s] [%(name)s]: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("ManagerMain")


def create_tray_icon() -> QIcon:
    pix = QPixmap(32, 32)
    pix.fill(Qt.transparent)
    painter = QPainter(pix)
    painter.setRenderHint(QPainter.Antialiasing)
    painter.setBrush(QColor("#0078d4"))
    painter.setPen(Qt.NoPen)
    painter.drawRoundedRect(2, 2, 28, 28, 6, 6)
    painter.setPen(QColor("#ffffff"))
    painter.setFont(QFont("Arial", 13, QFont.Bold))
    painter.drawText(pix.rect(), Qt.AlignCenter, "M")
    painter.end()
    return QIcon(pix)


class ManagerApp:
    def __init__(self):
        self.app = QApplication(sys.argv)
        self.app.setQuitOnLastWindowClosed(False)
        self.settings = load_settings()
        self.stop_event = Event()

        self.mail_filter = MailFilter()
        self.orchestrator = ManagerOrchestrator(
            worker_urls=self.settings.get("workers", []),
            service_urls=self.settings.get("worker_services", []),
            output_dir=self.settings.get("output_dir", ""),
            data_dir=DATA_DIR,
            proxies=self.settings.get("proxies", []),
            batch_size=int(self.settings.get("batch_size_per_worker", 500)),
            thread_count=int(self.settings.get("thread_count", 10)),
            timeout_seconds=int(self.settings.get("timeout_seconds", 15)),
            use_proxy=bool(self.settings.get("use_proxy", True)),
            nord_username=str(self.settings.get("nord_username", "")),
            nord_password=str(self.settings.get("nord_password", "")),
        )
        self.orchestrator.on_all_done_callback = self._on_all_done

        self.paste_dialog = PasteDataDialog(
            self.mail_filter, self.orchestrator, self.settings.get("output_dir", "")
        )
        self.settings_dialog = SettingsDialog()
        self.status_dialog = StatusDialog(self.orchestrator)

        self.settings_dialog.settings_saved_signal.connect(self._on_settings_saved)

        self.tray_icon = QSystemTrayIcon(create_tray_icon(), self.app)
        self.tray_icon.setToolTip("Hotmail Manager - Đang nghỉ")
        self.tray_menu = QMenu()
        self._init_menu()
        self.tray_icon.setContextMenu(self.tray_menu)
        self.tray_icon.activated.connect(self._on_tray_activated)
        self.tray_icon.show()

        self.bg_thread = Thread(target=self._orchestrator_loop, daemon=True)
        self.bg_thread.start()

    def _init_menu(self) -> None:
        act_paste = QAction("Nhập dữ liệu", self.tray_menu)
        act_paste.triggered.connect(self._open_paste)
        self.tray_menu.addAction(act_paste)

        act_urls = QAction("Sửa URL Worker", self.tray_menu)
        act_urls.triggered.connect(self.paste_dialog._open_url_dialog)
        self.tray_menu.addAction(act_urls)

        act_status = QAction("Trạng thái", self.tray_menu)
        act_status.triggered.connect(self._open_status)
        self.tray_menu.addAction(act_status)

        act_dir = QAction("Mở thư mục kết quả", self.tray_menu)
        act_dir.triggered.connect(self._open_output_dir)
        self.tray_menu.addAction(act_dir)

        self.tray_menu.addSeparator()

        act_settings = QAction("Cài đặt", self.tray_menu)
        act_settings.triggered.connect(self._open_settings)
        self.tray_menu.addAction(act_settings)

        self.tray_menu.addSeparator()

        act_quit = QAction("Thoát", self.tray_menu)
        act_quit.triggered.connect(self._quit)
        self.tray_menu.addAction(act_quit)

    def _on_tray_activated(self, reason: QSystemTrayIcon.ActivationReason) -> None:
        if reason == QSystemTrayIcon.Trigger:
            self._open_paste()

    def _open_paste(self) -> None:
        self.paste_dialog.show()
        self.paste_dialog.raise_()
        self.paste_dialog.activateWindow()

    def _open_status(self) -> None:
        self.status_dialog.show()
        self.status_dialog.raise_()
        self.status_dialog.activateWindow()

    def _open_settings(self) -> None:
        self.settings_dialog.load_values()
        self.settings_dialog.show()
        self.settings_dialog.raise_()
        self.settings_dialog.activateWindow()

    def _open_output_dir(self) -> None:
        out_dir = self.settings.get("output_dir", "")
        os.makedirs(out_dir, exist_ok=True)
        if sys.platform == "win32":
            os.startfile(out_dir)
        else:
            subprocess.Popen(["xdg-open", out_dir])

    def _on_settings_saved(self, cfg: dict) -> None:
        self.settings = cfg
        self.orchestrator.set_output_dir(cfg.get("output_dir", ""))
        self.orchestrator.batch_size = int(cfg.get("batch_size_per_worker", 500))
        self.orchestrator.thread_count = int(cfg.get("thread_count", 10))
        self.orchestrator.use_proxy = bool(cfg.get("use_proxy", True))
        self.orchestrator.proxies = []
        self.orchestrator.nord_username = str(cfg.get("nord_username", "")).strip()
        self.orchestrator.nord_password = str(cfg.get("nord_password", "")).strip()
        self.paste_dialog.set_output_dir(cfg.get("output_dir", ""))
        Thread(target=self.orchestrator.sync_nord_to_docker_manager, daemon=True).start()

    def _on_all_done(self, stats: dict) -> None:
        self.tray_icon.showMessage(
            "Hoàn tất kiểm tra",
            f"Đã trả đủ {stats.get('done', 0)}/{stats.get('total', 0)} tài khoản.",
            QSystemTrayIcon.Information,
            6000,
        )

    def _orchestrator_loop(self) -> None:
        last_status_check = 0.0
        last_full_cycle = 0.0
        status_check_interval = 300.0  # Kiem tra status tat ca worker moi 5 phut (300s)

        while not self.stop_event.is_set():
            try:
                if self.orchestrator.has_active_work():
                    now = time.time()
                    wake_interval = max(5, int(self.settings.get("wake_interval_seconds", 15)))
                    if (now - last_full_cycle) >= wake_interval:
                        self.orchestrator.run_cycle()
                        last_full_cycle = time.time()
                        last_status_check = last_full_cycle
                    else:
                        # Keo ket qua realtime moi 2s trong luc cho nhip wake ke tiep
                        self.orchestrator.pull_and_ack_all()
                    st = self.orchestrator.ledger.get_stats()
                    self.tray_icon.setToolTip(
                        f"Đang xử lý: {st['done']}/{st['total']} | Chờ: {st['pending']}"
                    )
                    wait_sec = 2
                else:
                    self.orchestrator.run_cycle()
                    now = time.time()
                    if (now - last_status_check) >= status_check_interval:
                        self.orchestrator.refresh_all_statuses(timeout=10.0)
                        last_status_check = time.time()
                    summary = self.orchestrator.get_summary()
                    st = summary["stats"]
                    online_all = summary["online_workers"] + summary.get("online_services", 0)
                    total_all = summary["total_workers"] + summary.get("total_services", 0)
                    self.tray_icon.setToolTip(
                        f"Đang nghỉ | Online: {online_all}/{total_all} | Xong: {st['done']}"
                    )
                    wait_sec = 5
                self.stop_event.wait(max(2, wait_sec))
            except Exception as exc:
                logger.error("Loi vong lap dieu phoi: %s", exc)
                self.stop_event.wait(5)

    def _quit(self) -> None:
        self.stop_event.set()
        self.tray_icon.hide()
        self.app.quit()

    def run(self) -> int:
        return self.app.exec_()


if __name__ == "__main__":
    sys.exit(ManagerApp().run())
