"""
Luong day ket qua realtime cho worker_check:
- Vua thu hoach duoc tai khoan OK la gui ngay sang worker_service (kem URL docker_manager) va xoa khoi outbox.
- Vua thu hoach duoc tai khoan non-OK la gui ngay sang docker_manager (/push_results) va xoa khoi outbox.
"""

from __future__ import annotations
from concurrent.futures import ThreadPoolExecutor
import logging
import threading
import time
from typing import Any, Callable, Dict, List, Set

import requests

logger = logging.getLogger("WorkerCheckPusher")


class RealtimeResultPusher:
    """Quan ly day ket qua OK -> worker_service va non-OK -> docker_manager theo thoi gian thuc."""

    def __init__(
        self,
        outbox,
        stop_event: threading.Event,
        get_service_urls: Callable[[], List[str]],
        get_dm_urls: Callable[[], List[str]],
        is_running_fn: Callable[[], bool],
    ):
        self.outbox = outbox
        self.stop_event = stop_event
        self._get_service_urls = get_service_urls
        self._get_dm_urls = get_dm_urls
        self._is_running_fn = is_running_fn

        self._event = threading.Event()
        self._non_ok_lock = threading.Lock()
        self._service_rr_idx = 0
        self._online_services_cache: List[str] = []
        self._online_services_ts = 0.0
        self._thread = threading.Thread(target=self._loop, daemon=True, name="WorkerCheckRealtimePusher")

    def start(self) -> None:
        self._thread.start()

    def notify(self) -> None:
        """Danh thuc luong day ngay lap tuc khi co ket qua moi ghi xuong file."""
        self._event.set()

    def _loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                ok_batch = self.outbox.peek_ok_tokens(limit=50)
                non_ok_batch = self.outbox.pull_non_ok(limit=100)
                is_running = self._is_running_fn()

                did_work = False
                if ok_batch:
                    did_work = self._push_ok_batch(ok_batch) or did_work
                if non_ok_batch:
                    did_work = self._push_non_ok_batch(non_ok_batch) or did_work

                if did_work:
                    # Con du lieu thi quay vong ngay khong ngu
                    continue

                if not ok_batch and not non_ok_batch and not is_running:
                    self._event.wait(timeout=4.0)
                    self._event.clear()
                    continue
            except Exception as exc:
                logger.debug("Loi realtime pusher loop: %s", exc)

            self._event.wait(timeout=0.8)
            self._event.clear()

    def _get_ready_services(self, urls: List[str], force_refresh: bool = False) -> List[str]:
        now = time.time()
        if not force_refresh and self._online_services_cache and (now - self._online_services_ts) < 20.0:
            # Giu thu tu cache neu URL van nam trong danh sach cau hinh
            valid = [u for u in self._online_services_cache if u in urls]
            if valid:
                return valid

        online = self._wake_worker_services(urls)
        self._online_services_cache = online
        self._online_services_ts = time.time()
        return online

    def _wake_worker_services(self, urls: List[str]) -> List[str]:
        if not urls:
            return []

        def _ping(u: str):
            wait_window = 30.0
            start_ts = time.monotonic()
            while True:
                remaining = wait_window - (time.monotonic() - start_ts)
                req_timeout = min(15.0, max(5.0, remaining if remaining > 0.0 else 5.0))
                try:
                    resp = requests.get(f"{u}/status", timeout=req_timeout)
                    if resp.status_code == 200:
                        data = resp.json()
                        load = int(data.get("queue_size", 0)) + int(data.get("active_workers", 0))
                        return (u, load)
                except Exception:
                    pass
                elapsed = time.monotonic() - start_ts
                if elapsed >= wait_window or self.stop_event.is_set():
                    break
                sleep_s = min(5.0, wait_window - elapsed)
                if sleep_s > 0.0:
                    self.stop_event.wait(sleep_s)
            logger.warning(
                "WorkerService %s da danh thuc trong %.0fs khong phan hoi (het luu luong), chuyen viec cho con khac.",
                u,
                wait_window,
            )
            return None

        with ThreadPoolExecutor(max_workers=min(16, len(urls))) as ex:
            results = [r for r in ex.map(_ping, urls) if r is not None]
        results.sort(key=lambda x: x[1])
        return [u for u, _ in results]

    def _push_ok_batch(self, batch: List[Dict[str, Any]]) -> bool:
        urls = self._get_service_urls()
        if not urls or not batch:
            return False

        online_services = self._get_ready_services(urls)
        if not online_services:
            return False

        sent_ids = self._send_batch_to_services(online_services, batch)
        if not sent_ids:
            # Cache co the da cu hoac node vua sleep/loi -> thu wake lai 1 lan
            online_services = self._get_ready_services(urls, force_refresh=True)
            if online_services:
                sent_ids = self._send_batch_to_services(online_services, batch)

        if sent_ids:
            removed = self.outbox.delete_ok_tokens_by_ids(sent_ids)
            logger.info("Da gui realtime %d token sang worker_service va xoa khoi outbox", removed)
            return True
        return False

    def _send_batch_to_services(self, urls: List[str], batch: List[Dict[str, Any]]) -> Set[str]:
        n_svc = len(urls)
        start_idx = self._service_rr_idx % n_svc
        rotated_urls = urls[start_idx:] + urls[:start_idx]
        self._service_rr_idx = (self._service_rr_idx + min(len(batch), n_svc)) % n_svc

        buckets: List[List[Dict[str, Any]]] = [[] for _ in range(min(n_svc, len(batch)))]
        for i, item in enumerate(batch):
            buckets[i % len(buckets)].append(item)

        dm_urls = self._get_dm_urls()

        def _post_slice(target_url: str, items_slice: List[Dict[str, Any]]) -> Set[str]:
            payload: Dict[str, Any] = {"tokens": items_slice}
            if dm_urls:
                payload["docker_manager_urls"] = dm_urls
            for ep in (f"{target_url}/submit_tokens", f"{target_url}/check_services", f"{target_url}/tokens"):
                try:
                    resp = requests.post(ep, json=payload, timeout=15.0)
                    if resp.status_code in (200, 201):
                        return {str(r.get("id")) for r in items_slice if r.get("id")}
                except Exception as exc:
                    logger.debug("Loi gui slice toi %s: %s", ep, exc)
            return set()

        sent_ids: Set[str] = set()
        with ThreadPoolExecutor(max_workers=len(buckets)) as ex:
            futures = [ex.submit(_post_slice, rotated_urls[i], buckets[i]) for i in range(len(buckets))]
            for fut in futures:
                sent_ids.update(fut.result())
        return sent_ids

    def _push_non_ok_batch(self, batch: List[Dict[str, Any]]) -> bool:
        dm_urls = self._get_dm_urls()
        if not dm_urls or not batch:
            return False

        with self._non_ok_lock:
            for dm_url in dm_urls:
                try:
                    resp = requests.post(
                        f"{dm_url}/push_results",
                        json={"result_type": "non_ok", "items": batch},
                        timeout=12.0,
                    )
                    if resp.status_code == 200:
                        data = resp.json()
                        ack_ids: Set[str] = {str(x) for x in data.get("ack_ids", []) if x}
                        if not ack_ids:
                            ack_ids = {str(r.get("id")) for r in batch if r.get("id")}
                        removed = self.outbox.ack_non_ok_by_ids(ack_ids)
                        if removed:
                            logger.info("Da gui realtime %d ket qua non-OK toi %s va xoa khoi outbox", removed, dm_url)
                        return True
                except Exception as exc:
                    logger.debug("Loi push non-OK toi %s: %s", dm_url, exc)
        return False
