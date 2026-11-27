import json
import os
import time
from contextlib import contextmanager

from .logs import enqueue_log


@contextmanager
def sequential_file_access(file_lock, *, log_queue=None, owner: str = "writer", wait_step: float = 0.2, max_wait: float = 5.0):
    # Quan ly ghi file an toan tranh deadlock neu worker holding lock bi terminate
    if file_lock is None:
        yield
        return

    acquired = False
    announced_wait = False
    step = max(0.05, float(wait_step or 0.2))
    started = time.monotonic()
    deadline = started + max(1.0, float(max_wait or 5.0))
    while not acquired:
        if time.monotonic() > deadline:
            enqueue_log(log_queue, f"{owner} lock timeout reached, proceeding safely", level="WARN")
            break
        try:
            acquired = bool(file_lock.acquire(timeout=step))
        except TypeError:
            file_lock.acquire()
            acquired = True
        except Exception:
            file_lock.acquire()
            acquired = True

        if acquired:
            break

        waited = time.monotonic() - started
        if waited >= step and not announced_wait:
            enqueue_log(log_queue, f"{owner} is waiting for file write turn", level="INFO")
            announced_wait = True

    try:
        yield
    finally:
        if acquired:
            try:
                file_lock.release()
            except Exception:
                pass

def save_data(data: str, file_lock, data_file: str, log_queue=None):
    with sequential_file_access(
        file_lock,
        log_queue=log_queue,
        owner=f"save_data:{os.path.basename(str(data_file or 'output.txt'))}",
    ):
        with open(data_file, "a", encoding="utf-8") as f:
            f.write(data + "\n")
            f.flush()
            try:
                os.fsync(f.fileno())
            except Exception:
                pass
        return True


def append_unique_lines(file_path: str, lines, file_lock, log_queue=None):
    normalized = []
    seen_in_batch = set()
    for item in list(lines or []):
        text = str(item or "").strip()
        if not text or text in seen_in_batch:
            continue
        seen_in_batch.add(text)
        normalized.append(text)

    if not normalized:
        return 0

    with sequential_file_access(
        file_lock,
        log_queue=log_queue,
        owner=f"append_unique_lines:{os.path.basename(str(file_path or 'output.txt'))}",
    ):
        existing = set()
        if file_path and os.path.exists(file_path):
            try:
                with open(file_path, "r", encoding="utf-8", errors="ignore") as f:
                    existing = {line.strip() for line in f if line.strip()}
            except Exception:
                existing = set()

        new_lines = [line for line in normalized if line not in existing]
        if not new_lines:
            return 0

        with open(file_path, "a", encoding="utf-8") as f:
            for line in new_lines:
                f.write(line + "\n")
            f.flush()
            try:
                os.fsync(f.fileno())
            except Exception:
                pass
        return len(new_lines)


def upsert_token_jsonl(
    file_path: str,
    account: str,
    access_token: str,
    refresh_token: str,
    client_id: str = "",
    file_lock=None,
):
    with sequential_file_access(
        file_lock,
        owner=f"upsert_token_jsonl:{os.path.basename(str(file_path or 'tokens.jsonl'))}",
    ):
        record = {
            "account": account,
            "access_token": access_token,
            "refresh_token": refresh_token,
            "client_id": str(client_id or "").strip(),
        }
        with open(file_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")
            f.flush()
            try:
                os.fsync(f.fileno())
            except Exception:
                pass
