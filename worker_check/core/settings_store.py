import base64
import hashlib
import json
import os
import sys
from pathlib import Path


class SettingsStore:
    def __init__(self, filename="setting.tfh"):
        self._filename = filename

    def _settings_path(self):
        for path in self._candidate_paths():
            if path.exists():
                return str(path)
        # Fallback for source mode.
        base_dir = Path(__file__).resolve().parents[1]
        return str(base_dir / self._filename)

    def _settings_path_for_save(self):
        # Prefer writing back to an existing settings file.
        for path in self._candidate_paths():
            try:
                if path.exists():
                    return str(path)
            except Exception:
                pass

        # If no existing file:
        # - frozen app: write next to exe (portable behavior)
        # - source mode: write in package root
        if getattr(sys, "frozen", False):
            exe_dir = Path(sys.executable).resolve().parent
            return str(exe_dir / self._filename)

        base_dir = Path(__file__).resolve().parents[1]
        return str(base_dir / self._filename)

    def _candidate_paths(self):
        paths = []

        env_path = str(os.environ.get("TFH_SETTINGS_FILE", "")).strip()
        if env_path:
            paths.append(Path(env_path).expanduser().resolve())

        if getattr(sys, "frozen", False):
            exe_dir = Path(sys.executable).resolve().parent
            paths.append(exe_dir / self._filename)
            paths.append(exe_dir / "TF_Hotmail" / self._filename)
            meipass = getattr(sys, "_MEIPASS", None)
            if meipass:
                paths.append(Path(meipass) / self._filename)
                paths.append(Path(meipass) / "TF_Hotmail" / self._filename)

        pkg_root = Path(__file__).resolve().parents[1]
        paths.append(pkg_root / self._filename)
        paths.append(pkg_root.parent / self._filename)

        unique = []
        seen = set()
        for p in paths:
            key = str(p)
            if key in seen:
                continue
            seen.add(key)
            unique.append(p)
        return unique

    def _crypt(self, data):
        key = hashlib.sha256(b"tfhotmail.setting.v1").digest()
        return bytes(b ^ key[i % len(key)] for i, b in enumerate(data))

    def _encrypt(self, plaintext):
        raw = plaintext.encode("utf-8")
        enc = self._crypt(raw)
        return base64.urlsafe_b64encode(enc).decode("ascii")

    def _decrypt(self, token):
        try:
            enc = base64.urlsafe_b64decode(token.encode("ascii"))
        except Exception:
            return ""
        raw = self._crypt(enc)
        return raw.decode("utf-8", errors="ignore")

    def save(self, data):
        payload = json.dumps(data, ensure_ascii=False)
        encrypted = self._encrypt(payload)
        path = self._settings_path_for_save()
        try:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w", encoding="utf-8") as f:
                f.write(encrypted)
        except Exception:
            pass

    def load(self):
        path = self._settings_path()
        if not os.path.exists(path):
            return {}
        try:
            with open(path, "r", encoding="utf-8") as f:
                token = f.read().strip()
            if not token:
                return {}
            payload = self._decrypt(token)
            if not payload:
                return {}
            return json.loads(payload)
        except Exception:
            return {}
