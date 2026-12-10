"""Pure-asyncio RFC 6455 WebSocket framing, server handshake, and client."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import os
import struct
from urllib.parse import urlparse

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

OPCODE_CONT = 0x0
OPCODE_TEXT = 0x1
OPCODE_BINARY = 0x2
OPCODE_CLOSE = 0x8
OPCODE_PING = 0x9
OPCODE_PONG = 0xA


class WebSocketClosed(Exception):
    """Raised when a WebSocket connection closes cleanly or abruptly."""

    def __init__(self, code: int = 1000, reason: str = "") -> None:
        self.code = code
        self.reason = reason
        super().__init__(f"WebSocket closed ({code}): {reason}")


def compute_accept_key(client_key: str) -> str:
    """Compute the RFC 6455 Sec-WebSocket-Accept header value."""
    digest = hashlib.sha1((client_key.strip() + WS_GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


def encode_frame(opcode: int, payload: bytes, mask: bool = False) -> bytes:
    """Encode a single RFC 6455 frame (server frames are unmasked; client frames masked)."""
    first_byte = 0x80 | (opcode & 0x0F)
    length = len(payload)
    mask_bit = 0x80 if mask else 0x00

    if length < 126:
        header = struct.pack("!BB", first_byte, mask_bit | length)
    elif length < 65536:
        header = struct.pack("!BBH", first_byte, mask_bit | 126, length)
    else:
        header = struct.pack("!BBQ", first_byte, mask_bit | 127, length)

    if not mask:
        return header + payload

    mask_key = os.urandom(4)
    masked = bytes(b ^ mask_key[i & 3] for i, b in enumerate(payload))
    return header + mask_key + masked


async def read_frame(
    reader: asyncio.StreamReader,
    max_payload: int = 4 * 1024 * 1024,
) -> tuple[int, bytes]:
    """Read and reassemble a fragmented RFC 6455 message."""
    fragments: list[bytes] = []
    message_opcode: int | None = None

    while True:
        try:
            header = await reader.readexactly(2)
        except (asyncio.IncompleteReadError, ConnectionResetError, OSError) as exc:
            raise WebSocketClosed(1006, "connection lost") from exc

        b1, b2 = header[0], header[1]
        fin = bool(b1 & 0x80)
        opcode = b1 & 0x0F
        masked = bool(b2 & 0x80)
        length = b2 & 0x7F

        if length == 126:
            length = struct.unpack("!H", await reader.readexactly(2))[0]
        elif length == 127:
            length = struct.unpack("!Q", await reader.readexactly(8))[0]

        if length > max_payload:
            raise WebSocketClosed(1009, "payload too large")

        mask_key = await reader.readexactly(4) if masked else None
        payload = await reader.readexactly(length) if length else b""

        if mask_key is not None:
            payload = bytes(b ^ mask_key[i & 3] for i, b in enumerate(payload))

        # Control frames (ping/pong/close) can arrive between fragmented data frames.
        if opcode >= 0x8:
            return opcode, payload

        if opcode != OPCODE_CONT:
            message_opcode = opcode
        fragments.append(payload)

        if fin:
            return (message_opcode if message_opcode is not None else OPCODE_TEXT), b"".join(fragments)


class WebSocketConnection:
    """Async bidirectional RFC 6455 WebSocket connection wrapper."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        *,
        is_client: bool = False,
    ) -> None:
        self.reader = reader
        self.writer = writer
        self.is_client = is_client
        self.closed = False
        self._write_lock = asyncio.Lock()

    async def send_text(self, text: str) -> None:
        await self._send_frame(OPCODE_TEXT, text.encode("utf-8"))

    async def send_bytes(self, data: bytes) -> None:
        await self._send_frame(OPCODE_BINARY, data)

    async def send_ping(self, data: bytes = b"ping") -> None:
        await self._send_frame(OPCODE_PING, data)

    async def send_pong(self, data: bytes = b"") -> None:
        await self._send_frame(OPCODE_PONG, data)

    async def close(self, code: int = 1000, reason: str = "") -> None:
        if self.closed:
            return
        self.closed = True
        payload = struct.pack("!H", code) + reason.encode("utf-8")[:123]
        try:
            async with self._write_lock:
                self.writer.write(encode_frame(OPCODE_CLOSE, payload, mask=self.is_client))
                await self.writer.drain()
        except OSError:
            pass
        try:
            self.writer.close()
            await self.writer.wait_closed()
        except OSError:
            pass

    async def recv(self) -> tuple[int, bytes]:
        """Receive next data message, transparently replying to PING frames."""
        while True:
            opcode, payload = await read_frame(self.reader)
            if opcode == OPCODE_PING:
                await self.send_pong(payload)
                continue
            if opcode == OPCODE_PONG:
                continue
            if opcode == OPCODE_CLOSE:
                code = struct.unpack("!H", payload[:2])[0] if len(payload) >= 2 else 1000
                reason = payload[2:].decode("utf-8", errors="replace") if len(payload) > 2 else ""
                await self.close(code, reason)
                raise WebSocketClosed(code, reason)
            return opcode, payload

    async def recv_text(self) -> str:
        _, payload = await self.recv()
        return payload.decode("utf-8")

    async def _send_frame(self, opcode: int, payload: bytes) -> None:
        if self.closed:
            raise WebSocketClosed(1006, "already closed")
        frame = encode_frame(opcode, payload, mask=self.is_client)
        try:
            async with self._write_lock:
                self.writer.write(frame)
                await self.writer.drain()
        except (ConnectionResetError, BrokenPipeError, OSError) as exc:
            self.closed = True
            raise WebSocketClosed(1006, "write failed") from exc


async def connect_websocket(url: str, extra_headers: dict[str, str] | None = None) -> WebSocketConnection:
    """Open an RFC 6455 WebSocket client connection to ws://host:port/path."""
    parsed = urlparse(url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or (443 if parsed.scheme == "wss" else 80)
    path = parsed.path or "/"
    if parsed.query:
        path = f"{path}?{parsed.query}"

    reader, writer = await asyncio.open_connection(host, port)
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    headers = {
        "Host": f"{host}:{port}",
        "Upgrade": "websocket",
        "Connection": "Upgrade",
        "Sec-WebSocket-Key": key,
        "Sec-WebSocket-Version": "13",
    }
    if extra_headers:
        headers.update(extra_headers)

    req_lines = [f"GET {path} HTTP/1.1"] + [f"{k}: {v}" for k, v in headers.items()]
    writer.write(("\r\n".join(req_lines) + "\r\n\r\n").encode("ascii"))
    await writer.drain()

    status_line = await reader.readline()
    if b"101" not in status_line:
        writer.close()
        raise ConnectionError(f"WebSocket handshake failed: {status_line.decode(errors='replace').strip()}")

    resp_headers: dict[str, str] = {}
    while True:
        line = await reader.readline()
        if line in (b"\r\n", b"\n", b""):
            break
        decoded = line.decode("ascii", errors="replace").strip()
        if ":" in decoded:
            k, v = decoded.split(":", 1)
            resp_headers[k.strip().lower()] = v.strip()

    expected_accept = compute_accept_key(key)
    if resp_headers.get("sec-websocket-accept") != expected_accept:
        writer.close()
        raise ConnectionError("Invalid Sec-WebSocket-Accept header")

    return WebSocketConnection(reader, writer, is_client=True)
