"""
Bo tao va xoay vong proxy noi bo tich hop truc tiep tren server check.
Mo 50 cong proxy local tren 127.0.0.1:20000..20049. Khi dung het ca 50 cong,
he thong tu dong xoay sang 50 IP moi de tranh bi trung lap va han che loi proxy.
"""

from __future__ import annotations
import asyncio
import base64
import logging
import re
import threading
import urllib.request
from typing import Dict, List, Optional, Tuple

logger = logging.getLogger("internal_proxy_rotator")


def _parse_upstream(proxy_str: str) -> Optional[Tuple[str, int, Optional[str]]]:
    raw = str(proxy_str or "").strip()
    if not raw:
        return None
    raw = re.sub(r"^https?://", "", raw)
    parts = raw.split(":")
    if len(parts) == 4:
        host, port_str, user, password = parts
        try:
            auth = base64.b64encode(f"{user}:{password}".encode()).decode()
            return host, int(port_str), f"Basic {auth}"
        except Exception:
            return None
    if "@" in raw:
        auth_part, host_part = raw.split("@", 1)
        host_tokens = host_part.split(":")
        try:
            auth = base64.b64encode(auth_part.encode()).decode()
            return host_tokens[0], int(host_tokens[1]), f"Basic {auth}"
        except Exception:
            return None
    if len(parts) == 2 and parts[1].isdigit():
        return parts[0], int(parts[1]), None
    return None


class InternalProxyRotator:
    def __init__(
        self,
        start_port: int = 20000,
        port_count: int = 50,
        upstream_proxies: Optional[List[str]] = None,
        change_ip_url: str = "",
    ):
        self.start_port = start_port
        self.port_count = max(1, min(500, int(port_count)))
        self.upstream_proxies: List[str] = [p.strip() for p in (upstream_proxies or []) if p.strip()]
        self.change_ip_url = str(change_ip_url or "").strip()

        self.proxies: List[str] = [f"http://127.0.0.1:{start_port + i}" for i in range(self.port_count)]
        self._port_upstream: Dict[int, Optional[Tuple[str, int, Optional[str]]]] = {}
        self._current_index = 0
        self._used_count = 0
        self._upstream_index = 0
        self._index_lock = threading.Lock()

        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._thread: Optional[threading.Thread] = None
        self._servers: List[asyncio.AbstractServer] = []
        self._is_running = False

        self._init_port_mappings()

    def _init_port_mappings(self) -> None:
        # Gan 50 IP proxy ban dau tu danh sach upstream neu co
        for i in range(self.port_count):
            port = self.start_port + i
            if self.upstream_proxies:
                proxy_line = self.upstream_proxies[self._upstream_index % len(self.upstream_proxies)]
                self._upstream_index += 1
                self._port_upstream[port] = _parse_upstream(proxy_line)
            else:
                self._port_upstream[port] = None

    def is_running(self) -> bool:
        return self._is_running

    def rotate_all_ports(self) -> None:
        # Khi da su dung het 50 port, tien hanh doi sang 50 IP moi
        with self._index_lock:
            if self.change_ip_url:
                try:
                    req = urllib.request.Request(self.change_ip_url, headers={"User-Agent": "TF_Hotmail/2.0"})
                    with urllib.request.urlopen(req, timeout=6.0):
                        pass
                    logger.info("Da gui tin hieu doi IP den API")
                except Exception as exc:
                    logger.warning(f"Loi goi API doi IP: {exc}")

            if self.upstream_proxies:
                for i in range(self.port_count):
                    port = self.start_port + i
                    proxy_line = self.upstream_proxies[self._upstream_index % len(self.upstream_proxies)]
                    self._upstream_index += 1
                    self._port_upstream[port] = _parse_upstream(proxy_line)
                logger.info(f"Da gan 50 IP proxy moi cho cac port {self.start_port}..{self.start_port + self.port_count - 1}")

            self._used_count = 0

    def get_next_proxy(self) -> Optional[str]:
        # Xoay vong lay proxy tiep theo trong 50 port, het 50 port thi doi IP ca 50 port
        if not self.proxies:
            return None
        with self._index_lock:
            port = self.start_port + (self._current_index % self.port_count)
            proxy_url = f"http://127.0.0.1:{port}"
            self._current_index += 1
            self._used_count += 1

            if self._used_count >= self.port_count:
                self.rotate_all_ports()

            return proxy_url

    def get_all_proxies(self) -> List[str]:
        return list(self.proxies)

    def start(self) -> List[str]:
        if self._is_running:
            return self.proxies

        ready_event = threading.Event()

        def _runner():
            self._loop = asyncio.new_event_loop()
            asyncio.set_event_loop(self._loop)
            self._loop.run_until_complete(self._async_start(ready_event))
            self._loop.run_forever()

        self._thread = threading.Thread(target=_runner, name="InternalProxyRotator", daemon=True)
        self._thread.start()

        ready_event.wait(timeout=10.0)
        self._is_running = True
        logger.info(f"Da khoi dong {len(self.proxies)} cong proxy noi bo tren server check")
        return self.proxies

    async def _async_start(self, ready_event: threading.Event) -> None:
        self.proxies.clear()
        self._servers.clear()

        # Mo 50 cong proxy tren 127.0.0.1
        for i in range(self.port_count):
            base_port = self.start_port + i
            srv, actual_port = await self._bind_port(base_port)
            if srv is not None:
                self._servers.append(srv)
                self.proxies.append(f"http://127.0.0.1:{actual_port}")

        ready_event.set()

    async def _bind_port(self, port: int) -> Tuple[Optional[asyncio.AbstractServer], int]:
        for offset in (0, 100, 200, 500, 1000):
            p = port + offset
            try:
                srv = await asyncio.start_server(
                    lambda r, w, pt=p: self._handle_client(r, w, pt),
                    host="127.0.0.1",
                    port=p,
                    reuse_address=True,
                )
                return srv, p
            except Exception:
                continue
        return None, port

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        inbound_port: int,
    ) -> None:
        try:
            line = await asyncio.wait_for(reader.readline(), timeout=12.0)
            if not line:
                return

            req_line = line.decode("latin1", errors="replace").strip()
            parts = req_line.split(" ")
            if len(parts) < 2:
                return

            method, target = parts[0].upper(), parts[1]

            if method == "CONNECT":
                await self._handle_connect(reader, writer, target, inbound_port)
            else:
                await self._handle_http_forward(reader, writer, req_line, inbound_port)

        except Exception:
            pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def _handle_connect(
        self,
        client_reader: asyncio.StreamReader,
        client_writer: asyncio.StreamWriter,
        target: str,
        inbound_port: int,
    ) -> None:
        while True:
            hline = await asyncio.wait_for(client_reader.readline(), timeout=10.0)
            if not hline or hline in (b"\r\n", b"\n"):
                break

        if ":" in target:
            h, p_str = target.split(":", 1)
            p = int(p_str) if p_str.isdigit() else 443
        else:
            h, p = target, 443

        upstream = self._port_upstream.get(inbound_port)
        try:
            if upstream:
                u_host, u_port, u_auth = upstream
                remote_reader, remote_writer = await asyncio.wait_for(
                    asyncio.open_connection(u_host, u_port),
                    timeout=12.0,
                )
                auth_hdr = f"Proxy-Authorization: {u_auth}\r\n" if u_auth else ""
                connect_req = f"CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n{auth_hdr}\r\n".encode("latin1")
                remote_writer.write(connect_req)
                await remote_writer.drain()
                resp_line = await asyncio.wait_for(remote_reader.readline(), timeout=10.0)
                while True:
                    hdr = await asyncio.wait_for(remote_reader.readline(), timeout=5.0)
                    if not hdr or hdr in (b"\r\n", b"\n"):
                        break
            else:
                remote_reader, remote_writer = await asyncio.wait_for(
                    asyncio.open_connection(h, p),
                    timeout=12.0,
                )
        except Exception:
            client_writer.write(b"HTTP/1.1 502 Bad Gateway\r\n\r\n")
            await client_writer.drain()
            return

        client_writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
        await client_writer.drain()

        await asyncio.gather(
            self._pipe(client_reader, remote_writer),
            self._pipe(remote_reader, client_writer),
            return_exceptions=True,
        )

        try:
            remote_writer.close()
            await remote_writer.wait_closed()
        except Exception:
            pass

    async def _handle_http_forward(
        self,
        client_reader: asyncio.StreamReader,
        client_writer: asyncio.StreamWriter,
        first_line: str,
        inbound_port: int,
    ) -> None:
        parts = first_line.split(" ")
        method, full_url = parts[0], parts[1]
        protocol = parts[2] if len(parts) > 2 else "HTTP/1.1"

        headers_data = bytearray()
        host = ""
        port = 80
        while True:
            hline = await asyncio.wait_for(client_reader.readline(), timeout=10.0)
            if not hline or hline in (b"\r\n", b"\n"):
                break
            line_str = hline.decode("latin1", errors="replace")
            if line_str.lower().startswith("host:"):
                host_val = line_str.split(":", 1)[1].strip()
                if ":" in host_val:
                    host, port_str = host_val.split(":", 1)
                    port = int(port_str) if port_str.isdigit() else 80
                else:
                    host = host_val
            headers_data.extend(hline)

        if not host:
            return

        relative_path = full_url
        if "://" in full_url:
            relative_path = "/" + full_url.split("://", 1)[1].split("/", 1)[-1]

        upstream = self._port_upstream.get(inbound_port)
        try:
            target_host, target_port = (upstream[0], upstream[1]) if upstream else (host, port)
            remote_reader, remote_writer = await asyncio.wait_for(
                asyncio.open_connection(target_host, target_port),
                timeout=12.0,
            )
        except Exception:
            client_writer.write(b"HTTP/1.1 502 Bad Gateway\r\n\r\n")
            await client_writer.drain()
            return

        req = f"{method} {relative_path} {protocol}\r\n".encode("latin1")
        remote_writer.write(req)
        remote_writer.write(headers_data)
        remote_writer.write(b"\r\n")
        await remote_writer.drain()

        await asyncio.gather(
            self._pipe(client_reader, remote_writer),
            self._pipe(remote_reader, client_writer),
            return_exceptions=True,
        )

        try:
            remote_writer.close()
            await remote_writer.wait_closed()
        except Exception:
            pass

    @staticmethod
    async def _pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while not reader.at_eof():
                chunk = await reader.read(65536)
                if not chunk:
                    break
                writer.write(chunk)
                await writer.drain()
        except Exception:
            pass

    def stop(self) -> None:
        self._is_running = False
        loop = self._loop
        if loop and loop.is_running():
            def _close_all():
                for srv in self._servers:
                    try:
                        srv.close()
                    except Exception:
                        pass
                for task in asyncio.all_tasks(loop):
                    task.cancel()
                loop.stop()

            loop.call_soon_threadsafe(_close_all)
            if self._thread and self._thread.is_alive():
                self._thread.join(timeout=2.0)
        self.proxies.clear()
        self._servers.clear()
        self._port_upstream.clear()
