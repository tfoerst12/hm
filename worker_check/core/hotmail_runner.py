import multiprocessing
import os
import queue
import threading
import time
from typing import Callable

from .hotmail.config import RuntimeConfig, build_runtime_config
from .hotmail.logs import drain_log_queue, format_log
from .hotmail.storage import append_unique_lines
from .hotmail.worker import worker_main
from .proxy_support import pick_reachable_proxy
from .settings_store import SettingsStore


def _hybrid_process_worker(
    base_worker_id: int,
    threads_per_process: int,
    file_lock,
    stop_event,
    accounts_queue,
    runtime_config,
    log_queue,
    worker_stop_event,
    current_map,
) -> None:
    """Chay da luong ben trong moi tien trinh con (Hybrid Multi-Process + Multi-Thread)."""
    n_threads = max(1, int(threads_per_process))
    if n_threads == 1:
        worker_main(
            base_worker_id, file_lock, stop_event, accounts_queue,
            runtime_config, log_queue, worker_stop_event, current_map,
        )
        return

    threads: list[threading.Thread] = []
    for t_idx in range(n_threads):
        tid = base_worker_id * 100 + (t_idx + 1)
        t = threading.Thread(
            target=worker_main,
            args=(
                tid, file_lock, stop_event, accounts_queue,
                runtime_config, log_queue, worker_stop_event, current_map,
            ),
            daemon=True,
        )
        t.start()
        threads.append(t)
    for t in threads:
        t.join()


class HotmailRunner:
    def __init__(
        self,
        runtime_config: RuntimeConfig,
        thread_count: int,
        log: Callable[[str], None] | None = None,
        threads_per_process: int = 1,
    ):
        self.runtime_config = runtime_config
        self.thread_count = max(1, int(thread_count))
        self.threads_per_process = max(1, int(threads_per_process))
        self.log = log or (lambda _msg: None)

        self._file_lock = None
        self._manager = None
        self._current_map = None
        self._stop_event = None
        self._processes = []
        self._running = False

        self._log_queue = None
        self._log_thread = None
        self._log_thread_stop = threading.Event()
        self._accounts_queue = None
        self._stop_requested = False
        self._settings_thread = None
        self._settings_thread_stop = threading.Event()
        self._worker_records = {}
        self._next_worker_id = 1
        self._target_thread_count = self.thread_count
        self._manager_lock = threading.Lock()
        self._mp_ctx = multiprocessing.get_context("spawn")

    def is_running(self) -> bool:
        return self._running

    def start(self):
        if self._running:
            return

        self._ensure_proxy_ready()

        os.makedirs(self.runtime_config.output_dir, exist_ok=True)

        self._file_lock = self._mp_ctx.Lock()
        self._manager = self._mp_ctx.Manager()
        self._current_map = self._manager.dict()
        self._stop_event = self._mp_ctx.Event()
        self._stop_requested = False

        self._log_queue = self._mp_ctx.Queue()
        self._log_queue.cancel_join_thread()
        self._log_thread_stop.clear()
        self._log_thread = threading.Thread(target=self._drain_logs, daemon=True)
        self._log_thread.start()

        self._accounts_queue = self._mp_ctx.Queue()
        self._accounts_queue.cancel_join_thread()

        self._processes = []
        self._worker_records = {}
        self._next_worker_id = 1
        self._target_thread_count = self.thread_count
        for _ in range(self.thread_count):
            self._spawn_worker()

        # Feed accounts from data/accounts.txt directly (no accounts_queue.txt file).
        accounts = self._load_accounts()
        for item in accounts:
            self._accounts_queue.put(item)
        total_worker_threads = self.thread_count * self.threads_per_process
        for _ in range(total_worker_threads):
            self._accounts_queue.put(None)

        self._running = True
        self._settings_thread_stop.clear()
        self._settings_thread = threading.Thread(target=self._monitor_thread_count, daemon=True)
        self._settings_thread.start()

        self.log(
            format_log(
                "INFO",
                (
                    "Hotmail run started "
                    f"({self.thread_count} workers, "
                    f"accounts={len(accounts)}, "
                    f"timeout={self.runtime_config.timeout_seconds}s, "
                    f"rest={self.runtime_config.worker_rest_seconds}s, "
                    f"proxy={self.runtime_config.use_proxy}, "
                    f"headless={self.runtime_config.headless})"
                ),
            )
        )

    def request_stop(self):
        # Yeu cau dung chay Hotmail, set ngay ca setting monitor va stop event
        self._stop_requested = True
        self._settings_thread_stop.set()
        if self._stop_event is not None:
            self._stop_event.set()
        self.log(format_log("WARN", "Stop requested"))

    def stop(self):
        self.request_stop()

    def wait(self):
        if not self._running:
            return

        try:
            while True:
                if self._stop_event.is_set():
                    break
                self._sync_process_records()
                if all(not p.is_alive() for p in self._processes):
                    break
                time.sleep(0.5)
        finally:
            self._cleanup()

    def run(self):
        self.start()
        self.wait()

    def _drain_logs(self):
        if self._log_queue is None:
            return
        drain_log_queue(self._log_queue, self.log, self._log_thread_stop)

    def _load_accounts(self) -> list[str]:
        path = self.runtime_config.accounts_file
        if not path or not os.path.exists(path):
            return []
        try:
            with open(path, "r", encoding="utf-8") as f:
                return [line.strip() for line in f if line.strip()]
        except Exception:
            return []

    def _load_proxies(self) -> list[str]:
        path = self.runtime_config.proxy_file
        if not path or not os.path.exists(path):
            return []
        try:
            with open(path, "r", encoding="utf-8") as f:
                return [line.strip() for line in f if line.strip()]
        except Exception:
            return []

    def _ensure_proxy_ready(self):
        if not bool(self.runtime_config.use_proxy):
            return
        proxies = self._load_proxies()
        if not proxies:
            try:
                from vpn_proxy import VPNToProxyManager
                if getattr(self, "_internal_rotator", None) is None:
                    vpn_cfg = os.path.join(
                        os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                        "config",
                        "vpn_config.json",
                    )
                    self._internal_rotator = VPNToProxyManager(config_path=vpn_cfg, proxy_count=5)
                    proxies = self._internal_rotator.start()
                    if proxies and self.runtime_config.proxy_file:
                        try:
                            with open(self.runtime_config.proxy_file, "w", encoding="utf-8") as f:
                                f.write("\n".join(proxies) + "\n")
                        except Exception:
                            pass
            except Exception:
                proxies = []
        if not proxies:
            self.log(format_log("WARN", "Khong co proxy, tu dong chuyen sang chay truc tiep bang IP cua server"))
            self.runtime_config.use_proxy = False

    def _spawn_worker(self):
        if self._stop_event is None:
            return None
        worker_id = int(self._next_worker_id)
        self._next_worker_id += 1

        worker_stop_event = self._mp_ctx.Event()
        proc = self._mp_ctx.Process(
            target=_hybrid_process_worker,
            args=(
                worker_id,
                self.threads_per_process,
                self._file_lock,
                self._stop_event,
                self._accounts_queue,
                self.runtime_config,
                self._log_queue,
                worker_stop_event,
                self._current_map,
            ),
        )
        proc.start()

        self._processes.append(proc)
        self._worker_records[worker_id] = {
            "proc": proc,
            "stop_event": worker_stop_event,
        }
        return worker_id

    def _get_active_worker_ids(self) -> list[int]:
        out = []
        for worker_id, record in list(self._worker_records.items()):
            proc = record.get("proc")
            if proc is not None and proc.is_alive():
                out.append(int(worker_id))
        out.sort()
        return out

    def _sync_process_records(self):
        alive = []
        for proc in self._processes:
            if proc.is_alive():
                alive.append(proc)
            else:
                try:
                    proc.join(timeout=0.0)
                except Exception:
                    pass
        self._processes = alive

        for worker_id, record in list(self._worker_records.items()):
            proc = record.get("proc")
            if proc is None or not proc.is_alive():
                self._worker_records.pop(worker_id, None)

    def _resize_workers(self, new_target: int):
        target = max(1, int(new_target))
        with self._manager_lock:
            if not self._running or self._stop_requested:
                self._target_thread_count = target
                return

            self._sync_process_records()
            active_ids = self._get_active_worker_ids()
            current = len(active_ids)
            self._target_thread_count = target
            if target == current:
                return

            if target > current:
                add_count = target - current
                for _ in range(add_count):
                    wid = self._spawn_worker()
                    if wid is None:
                        continue
                    try:
                        self._accounts_queue.put(None)
                    except Exception:
                        pass
                self.log(
                    format_log(
                        "INFO",
                        f"Auto-scale workers: {current} -> {target}",
                    )
                )
                return

            remove_count = current - target
            stop_ids = sorted(active_ids, reverse=True)[:remove_count]
            for worker_id in stop_ids:
                record = self._worker_records.get(worker_id)
                ev = record.get("stop_event") if isinstance(record, dict) else None
                if ev is not None:
                    try:
                        ev.set()
                    except Exception:
                        pass
            self.log(
                format_log(
                    "INFO",
                    f"Auto-scale workers: {current} -> {target}",
                )
            )

    def _read_thread_count_from_settings(self) -> int:
        # Giu co dinh so tien trinh da cap, khong tu dong tang vuot muc gay tran 512MB RAM
        return self._target_thread_count

    def _monitor_thread_count(self):
        last_target = int(self._target_thread_count)
        pending_target = None
        pending_since = 0.0
        while not self._settings_thread_stop.is_set():
            if self._stop_event is not None and self._stop_event.is_set():
                break
            try:
                target = self._read_thread_count_from_settings()
            except Exception:
                target = last_target
            if target == last_target:
                pending_target = None
                pending_since = 0.0
            else:
                now = time.monotonic()
                if pending_target != target:
                    pending_target = target
                    pending_since = now
                elif now - pending_since >= 1.2:
                    self._resize_workers(target)
                    last_target = target
                    pending_target = None
                    pending_since = 0.0
            self._settings_thread_stop.wait(1.0)

    def _cleanup(self):
        # 1. Dung monitor settings thread ngay lap tuc
        self._settings_thread_stop.set()
        if self._settings_thread is not None and self._settings_thread.is_alive():
            self._settings_thread.join(timeout=1.0)
        self._settings_thread = None

        # 2. Bao hieu stop cho tat ca worker
        if self._stop_event is not None:
            self._stop_event.set()

        for record in list(self._worker_records.values()):
            ev = record.get("stop_event") if isinstance(record, dict) else None
            if ev is not None:
                try:
                    ev.set()
                except Exception:
                    pass

        # 3. Cho toi da 2.5s de worker tu thoat
        grace_seconds = 2.5 if self._stop_requested else 1.0
        deadline = time.monotonic() + grace_seconds
        while time.monotonic() < deadline:
            if all(not p.is_alive() for p in self._processes):
                break
            time.sleep(0.1)

        # 4. Terminate cac process con lai de giai phong ngay lap tuc
        for proc in self._processes:
            if proc.is_alive():
                try:
                    proc.terminate()
                except Exception:
                    pass

        kill_deadline = time.monotonic() + 1.5
        while time.monotonic() < kill_deadline:
            if all(not p.is_alive() for p in self._processes):
                break
            time.sleep(0.05)

        for proc in self._processes:
            if proc.is_alive():
                try:
                    proc.kill()
                except Exception:
                    pass
            try:
                proc.join(timeout=0.1)
            except Exception:
                pass

        # 5. Luu tai khoan chua chay xong vao stop.txt
        if self._stop_requested:
            try:
                self._persist_stopped_accounts()
            except Exception:
                pass

        self._processes = []
        self._worker_records = {}
        self._file_lock = None
        self._stop_event = None

        # 6. Dong queue va manager
        if self._accounts_queue is not None:
            try:
                self._accounts_queue.close()
            except Exception:
                pass
        self._accounts_queue = None
        self._current_map = None

        if self._manager is not None:
            try:
                self._manager.shutdown()
            except Exception:
                pass
        self._manager = None

        if self._log_queue is not None:
            try:
                self._log_queue.put_nowait(None)
            except Exception:
                pass

        if getattr(self, "_internal_rotator", None) is not None:
            try:
                self._internal_rotator.stop()
            except Exception:
                pass
            self._internal_rotator = None

        self._log_thread_stop.set()
        if self._log_thread is not None and self._log_thread.is_alive():
            self._log_thread.join(timeout=1.0)

        self._log_thread = None
        if self._log_queue is not None:
            try:
                self._log_queue.close()
            except Exception:
                pass
        self._log_queue = None

        self._running = False
        self.log(format_log("INFO", "Hotmail run finished"))

    def _collect_stopped_accounts(self) -> list[str]:
        accounts = []
        seen = set()

        def _push(value):
            text = str(value or "").strip()
            if not text or text in seen:
                return
            seen.add(text)
            accounts.append(text)

        if self._current_map is not None:
            try:
                for value in list(self._current_map.values()):
                    _push(value)
            except Exception:
                pass

        if self._accounts_queue is not None:
            while True:
                try:
                    item = self._accounts_queue.get_nowait()
                except queue.Empty:
                    break
                except Exception:
                    break
                if item is None:
                    continue
                _push(item)

        return accounts

    def _persist_stopped_accounts(self):
        stop_accounts = self._collect_stopped_accounts()
        if not stop_accounts:
            return
        try:
            saved = append_unique_lines(
                self.runtime_config.output.stop_file,
                stop_accounts,
                self._file_lock,
                self._log_queue,
            )
        except Exception as exc:
            self.log(format_log("WARN", f"Failed to save stop.txt: {exc}"))
            return
        if saved > 0:
            self.log(format_log("INFO", f"Saved {saved} account(s) to stop.txt"))


__all__ = [
    "HotmailRunner",
    "RuntimeConfig",
    "build_runtime_config",
]
