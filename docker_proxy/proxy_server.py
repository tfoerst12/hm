"""
Bo chuyen tiep tuy chon 100 cong local (8001..8100) cho docker_proxy
khi chay tren Docker/VPS cho phep mo nhieu cong TCP truc tiep.
"""

from __future__ import annotations

import asyncio
import base64
import logging
import ssl
import threading
from typing import Any, Dict, Optional

logger = logging.getLogger("DockerProxyPorts")


class _SlotForwarder:
    """Forward HTTP CONNECT qua node NordVPN SSL duoc gan cho tung slot."""

    def __init__(self, slot_id: int, listen_host: str, listen_port: int, ssl_ctx: ssl.SSLContext, on_dead_cb=None) -> None:
        self.slot_id = slot_id
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.ssl_ctx = ssl_ctx
        self.on_dead_cb = on_dead_cb
        self.nord_host = ""
        self.nord_port = 89
        self.nord_user = ""
        self.nord_pass = ""
        self.server: Optional[asyncio.Server] = None

    def update_upstream(self, host: str, port: int, user: str, password: str) -> None:
        self.nord_host = host
        self.nord_port = port
        self.nord_user = user
        self.nord_pass = password

    async def start(self) -> None:
        self.server = await asyncio.start_server(
            self._handle,
            self.listen_host,
            self.listen_port,
            reuse_address=True,
        )

    async def stop(self) -> None:
        if self.server:
            self.server.close()
            try:
                await asyncio.wait_for(self.server.wait_closed(), timeout=0.5)
            except Exception:
                pass
            self.server = None

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        up_writer: Optional[asyncio.StreamWriter] = None
        try:
            req_line = (await asyncio.wait_for(reader.readline(), timeout=10.0)).decode("latin-1", errors="replace").strip()
            if not req_line:
                return
            parts = req_line.split(" ")
            if len(parts) < 2 or parts[0].upper() != "CONNECT":
                writer.write(b"HTTP/1.1 405 Method Not Allowed\r\n\r\n")
                await writer.drain()
                return
            target = parts[1]
            while True:
                ln = await asyncio.wait_for(reader.readline(), timeout=10.0)
                if not ln or ln in (b"\r\n", b"\n"):
                    break

            host, port = (target.rsplit(":", 1)[0], int(target.rsplit(":", 1)[1])) if ":" in target else (target, 443)
            nh, np, nu, nkw = self.nord_host, self.nord_port, self.nord_user, self.nord_pass
            if not nh or not nu or not nkw:
                writer.write(b"HTTP/1.1 502 Bad Gateway\r\n\r\nProxy slot not configured")
                await writer.drain()
                return

            try:
                up_reader, up_writer = await asyncio.wait_for(
                    asyncio.open_connection(nh, np, ssl=self.ssl_ctx, server_hostname=nh),
                    timeout=8.0,
                )
                creds = base64.b64encode(f"{nu}:{nkw}".encode()).decode()
                up_writer.write(
                    f"CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\nProxy-Authorization: Basic {creds}\r\nProxy-Connection: keep-alive\r\n\r\n".encode("latin-1")
                )
                await up_writer.drain()
                status = await asyncio.wait_for(up_reader.readline(), timeout=8.0)
                while True:
                    h_ln = await asyncio.wait_for(up_reader.readline(), timeout=5.0)
                    if not h_ln or h_ln in (b"\r\n", b"\n"):
                        break
            except Exception:
                if self.on_dead_cb:
                    self.on_dead_cb(self.slot_id)
                writer.write(b"HTTP/1.1 502 Bad Gateway\r\n\r\n")
                await writer.drain()
                return

            if b"200" not in status:
                if self.on_dead_cb:
                    self.on_dead_cb(self.slot_id)
                writer.write(b"HTTP/1.1 502 Bad Gateway\r\n\r\n")
                await writer.drain()
                return

            writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            await writer.drain()

            async def pipe(src: asyncio.StreamReader, dst: asyncio.StreamWriter) -> None:
                try:
                    while True:
                        buf = await src.read(65536)
                        if not buf:
                            break
                        dst.write(buf)
                        await dst.drain()
                except Exception:
                    pass

            await asyncio.gather(pipe(reader, up_writer), pipe(up_reader, writer))
        except Exception:
            pass
        finally:
            for w in (up_writer, writer):
                if w:
                    try:
                        w.close()
                    except Exception:
                        pass


class LocalPortCluster:
    """Chay 100 cong proxy local 8001..8100 dong bo theo cac slot trong NordProxyPool."""

    def __init__(self, pool, listen_host: str = "0.0.0.0") -> None:
        self.pool = pool
        self.listen_host = listen_host
        self._forwarders: Dict[int, _SlotForwarder] = {}
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._thread: Optional[threading.Thread] = None
        self._stop_flag = threading.Event()
        self.ssl_ctx = ssl.create_default_context()
        self.pool.set_slot_updated_callback(self.on_slot_updated)

    def on_slot_updated(self, slot_id: int, slot: Dict[str, Any]) -> None:
        fw = self._forwarders.get(slot_id)
        if not fw:
            return
        u, p = self.pool.get_credentials()
        fw.update_upstream(
            str(slot.get("proxy_hostname", "")),
            int(slot.get("proxy_port", 89) or 89),
            u,
            p,
        )

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, daemon=True, name="LocalProxyCluster")
        self._thread.start()

    def _run(self) -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        self._loop = loop
        try:
            loop.run_until_complete(self._serve())
        finally:
            loop.close()
            self._loop = None

    async def _serve(self) -> None:
        u, p = self.pool.get_credentials()
        for slot in self.pool.get_all_slots():
            sid = slot["slot_id"]
            fw = _SlotForwarder(
                sid,
                self.listen_host,
                slot["local_port"],
                self.ssl_ctx,
                on_dead_cb=getattr(self.pool, "report_dead_slot", None),
            )
            fw.update_upstream(str(slot.get("proxy_hostname", "")), int(slot.get("proxy_port", 89) or 89), u, p)
            try:
                await fw.start()
                self._forwarders[sid] = fw
            except Exception as exc:
                logger.warning("Khong mo duoc cong %d: %s", slot["local_port"], exc)
                continue
        logger.info("Da mo %d cong proxy local", len(self._forwarders))
        while not self._stop_flag.is_set():
            await asyncio.sleep(0.5)
        for fw in self._forwarders.values():
            await fw.stop()

    def stop(self) -> None:
        self._stop_flag.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2.0)
