"""Kiem tra ket noi TCP/TLS va HTTP CONNECT toi node proxy NordVPN."""

from __future__ import annotations

import base64
import socket
import ssl
from typing import Tuple


def probe_nord_proxy_node(
    host: str,
    port: int,
    username: str = "",
    password: str = "",
    timeout: float = 3.5,
) -> Tuple[bool, str]:
    """Kiem tra nhanh port 89 NordVPN co ket noi TCP/TLS va HTTP CONNECT duoc hay khong."""
    clean_host = str(host or "").strip()
    if not clean_host:
        return False, "empty_host"
    conn = None
    sock = None
    try:
        sock = socket.create_connection((clean_host, int(port or 89)), timeout=float(timeout))
        sock.settimeout(float(timeout))
        ctx = ssl.create_default_context()
        conn = ctx.wrap_socket(sock, server_hostname=clean_host)
        headers = [
            "CONNECT login.microsoftonline.com:443 HTTP/1.1",
            "Host: login.microsoftonline.com:443",
        ]
        u = str(username or "").strip()
        p = str(password or "").strip()
        if u and p:
            b64 = base64.b64encode(f"{u}:{p}".encode("utf-8")).decode("ascii")
            headers.append(f"Proxy-Authorization: Basic {b64}")
        headers.append("Proxy-Connection: close")
        conn.sendall(("\r\n".join(headers) + "\r\n\r\n").encode("latin-1"))

        buf = b""
        while b"\r\n" not in buf and len(buf) < 1024:
            chunk = conn.recv(512)
            if not chunk:
                break
            buf += chunk
        first_line = buf.split(b"\r\n", 1)[0].decode("latin-1", errors="ignore").strip()
        if " 200 " in first_line or first_line.endswith(" 200"):
            return True, "ok"
        if " 407 " in first_line:
            if u and p:
                return False, "auth_407"
            return True, "tls_ok"
        return False, first_line or "empty_response"
    except ssl.SSLError as exc:
        return False, f"ssl:{exc}"
    except (TimeoutError, socket.timeout):
        return False, "timeout"
    except Exception as exc:
        return False, f"err:{type(exc).__name__}"
    finally:
        for obj in (conn, sock):
            if obj is not None:
                try:
                    obj.close()
                except Exception:
                    pass
