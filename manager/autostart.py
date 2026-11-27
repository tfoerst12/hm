"""
Module quan ly khoi dong cung Windows cho app_client thong qua Windows Registry.
Su dung nhanh HKEY_CURRENT_USER khong yeu cau quyen Administrator.
"""

import logging
import os
import sys

logger = logging.getLogger("AppClientAutoStart")

REG_SUBKEY = r"Software\Microsoft\Windows\CurrentVersion\Run"
APP_REG_NAME = "TF_Hotmail_ClusterTray"


def _get_launch_command() -> str:
    """Xac dinh cau lenh khoi chay ung dung."""
    if getattr(sys, "frozen", False):
        return f'"{sys.executable}"'

    base_dir = os.path.dirname(os.path.abspath(__file__))
    main_script = os.path.join(base_dir, "main.py")

    python_dir = os.path.dirname(sys.executable)
    pythonw_candidate = os.path.join(python_dir, "pythonw.exe")

    exe_path = pythonw_candidate if os.path.exists(pythonw_candidate) else sys.executable
    return f'"{exe_path}" "{main_script}"'


def is_autostart_registered() -> bool:
    """Kiem tra xem ung dung da duoc dang ky khoi dong cung Windows chua."""
    try:
        import winreg

        key = winreg.OpenKey(
            winreg.HKEY_CURRENT_USER, REG_SUBKEY, 0, winreg.KEY_READ
        )
        try:
            val, _ = winreg.QueryValueEx(key, APP_REG_NAME)
            winreg.CloseKey(key)
            return bool(val)
        except FileNotFoundError:
            winreg.CloseKey(key)
            return False
    except Exception as exc:
        logger.debug(f"Loi kiem tra registry autostart: {exc}")
        return False


def set_autostart(enable: bool) -> bool:
    """Bat hoac tat tinh nang khoi dong cung Windows."""
    try:
        import winreg

        key = winreg.OpenKey(
            winreg.HKEY_CURRENT_USER, REG_SUBKEY, 0, winreg.KEY_SET_VALUE
        )
        if enable:
            cmd = _get_launch_command()
            winreg.SetValueEx(key, APP_REG_NAME, 0, winreg.REG_SZ, cmd)
            logger.info(f"Da dang ky autostart thanh cong: {cmd}")
        else:
            try:
                winreg.DeleteValue(key, APP_REG_NAME)
                logger.info("Da huy dang ky autostart khoi registry")
            except FileNotFoundError:
                pass
        winreg.CloseKey(key)
        return True
    except Exception as exc:
        logger.error(f"Loi thay doi registry autostart: {exc}")
        return False

