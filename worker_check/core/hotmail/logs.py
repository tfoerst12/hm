import queue

LOG_LEVELS = {"INFO", "WARN", "ERROR"}


def normalize_level(level: str | None) -> str:
    text = str(level or "INFO").strip().upper()
    return text if text in LOG_LEVELS else "INFO"


def format_log(level: str, message: str) -> str:
    safe_level = normalize_level(level)
    return f"{safe_level}|{str(message)}"


def parse_log(raw: str):
    text = str(raw or "").strip()
    for level in LOG_LEVELS:
        prefix = f"{level}|"
        if text.startswith(prefix):
            return level, text[len(prefix):].strip()

    # Backward-compatible parsing for older formats
    for level in LOG_LEVELS:
        bracket_prefix = f"[{level}] "
        if text.startswith(bracket_prefix):
            return level, text[len(bracket_prefix):].strip()

    return "INFO", text


def enqueue_log(log_queue, message: str, level: str = "INFO"):
    if log_queue is None:
        return
    try:
        log_queue.put_nowait(format_log(level, str(message)))
    except Exception:
        pass



def worker_log(log_queue, worker_id: int, message: str, level: str = "INFO"):
    enqueue_log(log_queue, f"[Worker {worker_id}] {message}", level=level)



def drain_log_queue(log_queue, on_log, stop_event, poll_seconds: float = 0.3):
    while True:
        if stop_event.is_set():
            break
        try:
            item = log_queue.get(timeout=poll_seconds)
        except queue.Empty:
            continue
        except Exception:
            break

        if item is None:
            break

        try:
            on_log(str(item))
        except Exception:
            pass
