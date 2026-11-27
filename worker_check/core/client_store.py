from __future__ import annotations

import argparse
import base64
import json
import os
import random
import re
import sys
from pathlib import Path

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF


_STORE_PREFIX = "TFHCLIENT1:"
_SALT = bytes.fromhex("12961b24f8f2f7abbb56d772f8e348de")
_INFO = b"TF_Hotmail/client_store/v1"
_SEED = b"TF_HOTMAIL|CLIENT_STORE|2026"
_GUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)


class ClientStoreError(RuntimeError):
    pass


def _derive_key() -> bytes:
    hkdf = HKDF(
        algorithm=hashes.SHA256(),
        length=32,
        salt=_SALT,
        info=_INFO,
    )
    return hkdf.derive(_SEED)


def _normalize_client_ids(values: list[str]) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for raw in values:
        cid = str(raw or "").strip()
        if not cid or not _GUID_RE.fullmatch(cid):
            continue
        if cid in seen:
            continue
        seen.add(cid)
        out.append(cid)
    return out


class ClientStore:
    def __init__(self, filename: str = "client.tfh", source_filename: str = "client_id.txt"):
        self._filename = str(filename or "client.tfh")
        self._source_filename = str(source_filename or "client_id.txt")

    @staticmethod
    def _explicit_path(raw_path: str) -> Path | None:
        text = str(raw_path or "").strip()
        if not text:
            return None
        path = Path(text).expanduser()
        if path.is_absolute():
            return path.resolve()
        if ("/" in text) or ("\\" in text):
            return (Path.cwd() / path).resolve()
        return None

    def _candidate_paths(self) -> list[Path]:
        paths: list[Path] = []

        explicit = self._explicit_path(self._filename)
        if explicit is not None:
            paths.append(explicit)

        env_path = str(os.environ.get("TFH_CLIENT_FILE", "")).strip()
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

        out: list[Path] = []
        seen: set[str] = set()
        for path in paths:
            key = str(path)
            if key in seen:
                continue
            seen.add(key)
            out.append(path)
        return out

    def _source_candidate_paths(self) -> list[Path]:
        paths: list[Path] = []

        explicit = self._explicit_path(self._source_filename)
        if explicit is not None:
            paths.append(explicit)

        env_path = str(os.environ.get("TFH_CLIENT_SOURCE_FILE", "")).strip()
        if env_path:
            paths.append(Path(env_path).expanduser().resolve())

        if getattr(sys, "frozen", False):
            exe_dir = Path(sys.executable).resolve().parent
            paths.append(exe_dir / self._source_filename)
            paths.append(exe_dir / "TF_Hotmail" / self._source_filename)
            meipass = getattr(sys, "_MEIPASS", None)
            if meipass:
                paths.append(Path(meipass) / self._source_filename)
                paths.append(Path(meipass) / "TF_Hotmail" / self._source_filename)

        pkg_root = Path(__file__).resolve().parents[1]
        paths.append(pkg_root / self._source_filename)
        paths.append(pkg_root.parent / self._source_filename)

        out: list[Path] = []
        seen: set[str] = set()
        for path in paths:
            key = str(path)
            if key in seen:
                continue
            seen.add(key)
            out.append(path)
        return out

    def _store_path(self) -> Path:
        explicit = self._explicit_path(self._filename)
        if explicit is not None:
            return explicit
        for path in self._candidate_paths():
            if path.exists():
                return path
        if getattr(sys, "frozen", False):
            exe_dir = Path(sys.executable).resolve().parent
            return exe_dir / self._filename
        return Path(__file__).resolve().parents[1] / self._filename

    def _encrypt(self, payload: dict) -> str:
        data = json.dumps(payload, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
        nonce = os.urandom(12)
        token = nonce + AESGCM(_derive_key()).encrypt(nonce, data, None)
        return _STORE_PREFIX + base64.urlsafe_b64encode(token).decode("ascii")

    def _decrypt(self, text: str) -> dict:
        raw = str(text or "").strip()
        if not raw.startswith(_STORE_PREFIX):
            raise ClientStoreError("client.tfh format is invalid")
        b64 = raw[len(_STORE_PREFIX) :]
        try:
            blob = base64.urlsafe_b64decode(b64.encode("ascii"))
        except Exception as exc:
            raise ClientStoreError("client.tfh is corrupted (base64)") from exc
        if len(blob) <= 12:
            raise ClientStoreError("client.tfh is corrupted (blob)")
        nonce, ct = blob[:12], blob[12:]
        try:
            data = AESGCM(_derive_key()).decrypt(nonce, ct, None)
            payload = json.loads(data.decode("utf-8"))
        except Exception as exc:
            raise ClientStoreError("cannot decrypt client.tfh") from exc
        if not isinstance(payload, dict):
            raise ClientStoreError("client.tfh payload invalid")
        return payload

    def save_clients(self, client_ids: list[str]) -> Path:
        normalized = _normalize_client_ids(list(client_ids or []))
        if not normalized:
            raise ClientStoreError("No valid client_id to save")
        payload = {"v": 1, "client_ids": normalized}
        text = self._encrypt(payload)
        path = self._store_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        try:
            os.chmod(path, 0o600)
        except Exception:
            pass
        return path

    def _read_source_client_ids(self) -> list[str]:
        for path in self._source_candidate_paths():
            if not path.exists():
                continue
            try:
                lines = path.read_text(encoding="utf-8", errors="ignore").splitlines()
            except Exception:
                continue
            ids = _normalize_client_ids(lines)
            if ids:
                return ids
        return []

    def _bootstrap_from_source_file(self) -> list[str]:
        ids = self._read_source_client_ids()
        if not ids:
            return []
        self.save_clients(ids)
        return ids

    def load_clients(self) -> list[str]:
        path = self._store_path()
        if not path.exists():
            ids = self._bootstrap_from_source_file()
            if ids:
                return ids
            raise ClientStoreError("Missing client.tfh and no valid client_id.txt found")

        try:
            payload = self._decrypt(path.read_text(encoding="utf-8", errors="ignore"))
            if int(payload.get("v", 0)) != 1:
                raise ClientStoreError("Unsupported client.tfh version")
            ids = _normalize_client_ids(list(payload.get("client_ids") or []))
            if ids:
                return ids
        except Exception:
            # Try self-heal from client_id.txt if encrypted file is corrupted.
            ids = self._bootstrap_from_source_file()
            if ids:
                return ids
            raise

        ids = self._bootstrap_from_source_file()
        if ids:
            return ids
        raise ClientStoreError("client.tfh has no valid client_id")

    def choose_random_client_id(self) -> str:
        ids = self.load_clients()
        if not ids:
            raise ClientStoreError("No client_id available")
        return random.choice(ids)


def _cli() -> int:
    parser = argparse.ArgumentParser(description="Build encrypted client.tfh from client_id list file.")
    parser.add_argument(
        "--source",
        default="",
        help="Path to client_id.txt (default: auto-detect near app).",
    )
    parser.add_argument(
        "--out",
        default="",
        help="Path to output client.tfh (default: auto-detect near app).",
    )
    args = parser.parse_args()

    store = ClientStore(
        filename=(str(args.out).strip() or "client.tfh"),
        source_filename=(str(args.source).strip() or "client_id.txt"),
    )
    ids = store._read_source_client_ids()
    if not ids:
        raise SystemExit("No valid client_id found in source file")
    out = store.save_clients(ids)
    print(f"[OK] Wrote {out} ({len(ids)} client_id)")
    return 0


if __name__ == "__main__":
    raise SystemExit(_cli())
