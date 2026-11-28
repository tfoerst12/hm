"""
ProxyCore lay chuan tu VPNToProxy/core/proxy_core.py:
- Chuyen tiep ca HTTP/HTTPS CONNECT va SOCKS5 qua NordVPN SSL upstream (TLS + proxy_hostname:89).
- Tu dong thu lai toi da 3 lan qua node moi khi upstream gap loi.
- Ho tro tin hieu /__rotate_ip cho tinh nang doi IP khi gap HelpUs.
"""

from __future__ import annotations

import asyncio
import base64
import ipaddress
import logging
import socket
import ssl
import struct
from typing import Any, Callable, Coroutine, Optional, Tuple

logger = logging.getLogger("VPNToProxy.Core")


class ProxyCore:
    def __init__(
        self,
        listen_host: str = "127.0.0.1",
        listen_port: int = 8001,
        auth_user: str = "",
        auth_pass: str = "",
        allow_direct_fallback: bool = False,
        on_upstream_failure: Optional[Callable[[int, str], Coroutine[Any, Any, bool]]] = None,
        on_rotate_request: Optional[Callable[[int], Coroutine[Any, Any, Optional[str]]]] = None,
    ) -> None:
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.auth_user = auth_user
        self.auth_pass = auth_pass
        self.allow_direct_fallback = allow_direct_fallback
        self.on_upstream_failure = on_upstream_failure
        self.on_rotate_request = on_rotate_request

        self.nord_host: Optional[str] = None
        self.nord_port: Optional[int] = None
        self.nord_user: str = ""
        self.nord_pass: str = ""
        self.use_tls: bool = True

        self.server: Optional[asyncio.Server] = None
        self._running = False

        self.ssl_ctx = ssl.create_default_context()
        self.ssl_ctx.check_hostname = True
        self.ssl_ctx.verify_mode = ssl.CERT_REQUIRED

    def update_upstream(
        self,
        host: Optional[str],
        port: Optional[int],
        user: str = "",
        password: str = "",
        use_tls: bool = True,
    ) -> None:
        """Cap nhat thong tin NordVPN upstream moi ma khong lam dut server local."""
        self.nord_host = host
        self.nord_port = port
        self.nord_user = user
        self.nord_pass = password
        self.use_tls = use_tls

    def set_local_auth(self, user: str = "", password: str = "") -> None:
        self.auth_user = user
        self.auth_pass = password

    async def start(self) -> None:
        self._running = True
        self.server = await asyncio.start_server(
            self._handle_client,
            self.listen_host,
            self.listen_port,
            reuse_address=True,
        )

    async def stop(self) -> None:
        self._running = False
        if self.server:
            self.server.close()
            try:
                await self.server.wait_closed()
            except Exception:
                pass
            self.server = None

    async def _connect_upstream(
        self,
        dest_host: str,
        dest_port: int,
    ) -> Tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        """Mo tunnel toi dich thong qua NordVPN HTTPS SSL Proxy (tu dong doi node khi loi)."""
        last_err: Optional[Exception] = None

        for attempt in range(3):
            cur_host = self.nord_host
            cur_port = self.nord_port
            cur_user = self.nord_user
            cur_pass = self.nord_pass
            cur_tls = self.use_tls

            if not cur_host or not cur_port:
                if self.on_upstream_failure and attempt == 0:
                    recovered = await self.on_upstream_failure(self.listen_port, "Chua co node upstream")
                    if recovered:
                        continue
                break

            up_writer: Optional[asyncio.StreamWriter] = None
            try:
                ssl_ctx = self.ssl_ctx if cur_tls else None
                up_reader, up_writer = await asyncio.wait_for(
                    asyncio.open_connection(
                        cur_host,
                        cur_port,
                        ssl=ssl_ctx,
                        server_hostname=cur_host if cur_tls else None,
                    ),
                    timeout=6.0,
                )

                creds = base64.b64encode(f"{cur_user}:{cur_pass}".encode()).decode()
                connect_req = (
                    f"CONNECT {dest_host}:{dest_port} HTTP/1.1\r\n"
                    f"Host: {dest_host}:{dest_port}\r\n"
                    f"Proxy-Authorization: Basic {creds}\r\n"
                    f"Proxy-Connection: keep-alive\r\n\r\n"
                ).encode("latin-1")

                up_writer.write(connect_req)
                await up_writer.drain()

                status_line = await asyncio.wait_for(up_reader.readline(), timeout=6.0)
                if not status_line:
                    raise Exception("NordVPN proxy dong ket noi")

                parts = status_line.decode("latin-1", errors="replace").split(" ", 2)
                code = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 0

                while True:
                    line = await asyncio.wait_for(up_reader.readline(), timeout=5.0)
                    if not line or line in (b"\r\n", b"\n"):
                        break

                if code == 200:
                    return up_reader, up_writer
                if code == 407:
                    raise Exception("NordVPN tu choi tai khoan (407). Vui long kiem tra lai Service Credentials.")
                raise Exception(f"Upstream proxy tu choi voi ma loi: {code}")

            except Exception as exc:
                last_err = exc
                if up_writer:
                    try:
                        up_writer.close()
                    except Exception:
                        pass
                err_str = str(exc)
                if "407" in err_str:
                    if self.on_upstream_failure and attempt < 2:
                        await asyncio.sleep(1.0 * (attempt + 1))
                        try:
                            recovered = await self.on_upstream_failure(self.listen_port, err_str)
                            if recovered:
                                continue
                        except Exception:
                            pass
                    raise

                # Chuyen ngay sang node NordVPN moi neu day la lan thu 1 hoac 2
                if self.on_upstream_failure and attempt < 2:
                    try:
                        recovered = await self.on_upstream_failure(self.listen_port, err_str)
                        if recovered:
                            continue
                    except Exception:
                        pass
                break

        if self.allow_direct_fallback:
            return await asyncio.wait_for(asyncio.open_connection(dest_host, dest_port), timeout=10.0)

        raise last_err if last_err else Exception("Chua co cau hinh NordVPN proxy server")

    async def _handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            first_byte = await asyncio.wait_for(reader.read(1), timeout=10.0)
            if not first_byte:
                return
            if first_byte == b"\x05":
                await self._handle_socks5(reader, writer)
            else:
                await self._handle_http(first_byte, reader, writer)
        except Exception:
            pass
        finally:
            try:
                writer.close()
            except Exception:
                pass

    def _check_http_auth(self, headers_lines: list[bytes]) -> bool:
        if not self.auth_user:
            return True
        expected = base64.b64encode(f"{self.auth_user}:{self.auth_pass}".encode()).decode()
        for line in headers_lines:
            if line.lower().startswith(b"proxy-authorization:"):
                val = line.split(b":", 1)[1].strip()
                if val.lower().startswith(b"basic "):
                    token = val[6:].strip().decode("latin-1", errors="replace")
                    if token == expected:
                        return True
        return False

    async def _handle_http(
        self,
        first_byte: bytes,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        line_rest = await asyncio.wait_for(reader.readline(), timeout=10.0)
        request_line = (first_byte + line_rest).decode("latin-1", errors="replace").strip()
        if not request_line:
            return

        parts = request_line.split(" ")
        if len(parts) < 2:
            return

        method = parts[0].upper()
        target = parts[1]

        header_lines: list[bytes] = []
        while True:
            line = await asyncio.wait_for(reader.readline(), timeout=10.0)
            if not line or line in (b"\r\n", b"\n"):
                break
            header_lines.append(line)

        if not self._check_http_auth(header_lines):
            writer.write(b'HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm="VPNToProxy"\r\n\r\n')
            await writer.drain()
            return

        # Endpoint noi bo de xoay IP khi worker gap HelpUs
        if "/__rotate_ip" in target or target.startswith("__rotate_ip"):
            new_ip = await self.on_rotate_request(self.listen_port) if self.on_rotate_request else None
            payload = f'{{"rotated":true,"station":"{new_ip or ""}"}}'.encode("utf-8")
            resp = (
                f"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {len(payload)}\r\nConnection: close\r\n\r\n"
            ).encode("latin-1") + payload
            writer.write(resp)
            await writer.drain()
            return

        if method == "CONNECT":
            if ":" in target:
                dest_host, p_str = target.rsplit(":", 1)
                dest_port = int(p_str)
            else:
                dest_host, dest_port = target, 443

            try:
                up_reader, up_writer = await self._connect_upstream(dest_host, dest_port)
            except Exception as exc:
                logger.warning("Port %d tra ve 502 Bad Gateway (%s:%s -> %s): %s", self.listen_port, dest_host, dest_port, self.nord_host, exc)
                msg = f"Proxy Error: {exc}".encode("utf-8", errors="replace")
                writer.write(
                    f"HTTP/1.1 502 Bad Gateway\r\nContent-Length: {len(msg)}\r\n\r\n".encode("latin-1") + msg
                )
                await writer.drain()
                return

            writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            await writer.drain()
            await self._pipe(reader, writer, up_reader, up_writer)
            return

        # Plain HTTP request
        path = target
        dest_host = ""
        dest_port = 80
        if target.startswith("http://"):
            rest = target[7:]
            slash_idx = rest.find("/")
            host_port = rest[:slash_idx] if slash_idx != -1 else rest
            path = rest[slash_idx:] if slash_idx != -1 else "/"
            if ":" in host_port:
                dest_host, p_str = host_port.rsplit(":", 1)
                dest_port = int(p_str)
            else:
                dest_host = host_port
        else:
            for h in header_lines:
                if h.lower().startswith(b"host:"):
                    host_port = h.split(b":", 1)[1].strip().decode("latin-1")
                    if ":" in host_port:
                        dest_host, p_str = host_port.rsplit(":", 1)
                        dest_port = int(p_str)
                    else:
                        dest_host = host_port
                    break

        if not dest_host:
            return

        try:
            up_reader, up_writer = await self._connect_upstream(dest_host, dest_port)
        except Exception:
            writer.write(b"HTTP/1.1 502 Bad Gateway\r\n\r\n")
            await writer.drain()
            return

        version = parts[2] if len(parts) > 2 else "HTTP/1.1"
        filtered_headers = [
            h for h in header_lines
            if not h.lower().startswith((b"proxy-authorization:", b"proxy-connection:"))
        ]
        new_req = f"{method} {path} {version}\r\n".encode("latin-1") + b"".join(filtered_headers) + b"\r\n"
        up_writer.write(new_req)
        await up_writer.drain()
        await self._pipe(reader, writer, up_reader, up_writer)

    async def _handle_socks5(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nmethods_b = await reader.readexactly(1)
        nmethods = nmethods_b[0]
        methods = await reader.readexactly(nmethods)

        if self.auth_user:
            if 2 not in methods:
                writer.write(b"\x05\xff")
                await writer.drain()
                return
            writer.write(b"\x05\x02")
            await writer.drain()

            ver = (await reader.readexactly(1))[0]
            ulen = (await reader.readexactly(1))[0]
            uname = (await reader.readexactly(ulen)).decode("utf-8", errors="replace")
            plen = (await reader.readexactly(1))[0]
            passwd = (await reader.readexactly(plen)).decode("utf-8", errors="replace")

            if ver != 1 or uname != self.auth_user or passwd != self.auth_pass:
                writer.write(b"\x01\x01")
                await writer.drain()
                return
            writer.write(b"\x01\x00")
            await writer.drain()
        else:
            if 0 not in methods:
                writer.write(b"\x05\xff")
                await writer.drain()
                return
            writer.write(b"\x05\x00")
            await writer.drain()

        header = await reader.readexactly(4)
        _, cmd, _, atyp = header
        if cmd != 1:
            writer.write(b"\x05\x07\x00\x01\x00\x00\x00\x00\x00\x00")
            await writer.drain()
            return

        if atyp == 1:
            dest_host = socket.inet_ntoa(await reader.readexactly(4))
        elif atyp == 3:
            dlen = (await reader.readexactly(1))[0]
            dest_host = (await reader.readexactly(dlen)).decode("utf-8", errors="replace")
        elif atyp == 4:
            dest_host = str(ipaddress.IPv6Address(await reader.readexactly(16)))
        else:
            writer.write(b"\x05\x08\x00\x01\x00\x00\x00\x00\x00\x00")
            await writer.drain()
            return

        dest_port = struct.unpack("!H", await reader.readexactly(2))[0]
        try:
            up_reader, up_writer = await self._connect_upstream(dest_host, dest_port)
        except Exception:
            writer.write(b"\x05\x05\x00\x01\x00\x00\x00\x00\x00\x00")
            await writer.drain()
            return

        writer.write(b"\x05\x00\x00\x01\x00\x00\x00\x00\x00\x00")
        await writer.drain()
        await self._pipe(reader, writer, up_reader, up_writer)

    async def _pipe(
        self,
        c_reader: asyncio.StreamReader,
        c_writer: asyncio.StreamWriter,
        u_reader: asyncio.StreamReader,
        u_writer: asyncio.StreamWriter,
    ) -> None:
        async def forward(src: asyncio.StreamReader, dst: asyncio.StreamWriter) -> None:
            try:
                while True:
                    data = await src.read(65536)
                    if not data:
                        break
                    dst.write(data)
                    await dst.drain()
            except Exception:
                pass
            finally:
                try:
                    if dst.can_write_eof():
                        dst.write_eof()
                except Exception:
                    pass

        tasks = [
            asyncio.create_task(forward(c_reader, u_writer)),
            asyncio.create_task(forward(u_reader, c_writer)),
        ]
        try:
            await asyncio.wait(tasks, return_when=asyncio.ALL_COMPLETED)
        except asyncio.CancelledError:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
        finally:
            for t in tasks:
                if not t.done():
                    t.cancel()
            for w in (u_writer, c_writer):
                try:
                    w.close()
                except Exception:
                    pass
