"""Edge WebSocket Gateway node with backpressure, presence, and Prometheus metrics."""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qs, urlparse

from .auth import DEFAULT_SECRET, verify_token
from .broker import BrokerClient
from .websocket import WebSocketClosed, WebSocketConnection, compute_accept_key

logger = logging.getLogger("pulsemesh.gateway")

TELEMETRY_TOPIC = "__pulsemesh_telemetry__"
PRESENCE_TOPIC = "__pulsemesh_presence__"


@dataclass
class ClientSession:
    client_id: str
    user: str
    ws: WebSocketConnection
    allowed_channels: list[str]
    outbound: asyncio.Queue[str]
    channels: set[str] = field(default_factory=set)
    connected_at: float = field(default_factory=time.time)
    messages_sent: int = 0
    messages_dropped: int = 0


class EdgeGateway:
    """Stateless-friendly WebSocket edge node backed by MeshBroker."""

    def __init__(
        self,
        node_id: str,
        region: str,
        host: str = "127.0.0.1",
        port: int = 0,
        broker_host: str = "127.0.0.1",
        broker_port: int = 4222,
        *,
        auth_secret: str = DEFAULT_SECRET,
        require_auth: bool = False,
        outbound_queue_size: int = 256,
        backpressure_policy: str = "drop_oldest",
        emit_telemetry: bool = True,
    ) -> None:
        self.node_id = node_id
        self.region = region
        self.host = host
        self.port = port
        self.auth_secret = auth_secret
        self.require_auth = require_auth
        self.outbound_queue_size = outbound_queue_size
        self.backpressure_policy = backpressure_policy
        self.emit_telemetry = emit_telemetry

        self.broker = BrokerClient(broker_host, broker_port, node_id, self._on_broker_message)
        self._server: asyncio.AbstractServer | None = None
        self._clients: dict[str, ClientSession] = {}
        self._channel_clients: dict[str, set[str]] = defaultdict(set)
        # Global presence view: channel -> {client_id: {"user": ..., "node_id": ..., "region": ...}}
        self._presence: dict[str, dict[str, dict[str, str]]] = defaultdict(dict)

        self.messages_in_total = 0
        self.messages_out_total = 0
        self.dropped_messages_total = 0
        self.connections_total = 0
        self.started_at = time.time()
        self.alive = False

    async def start(self) -> None:
        await self.broker.start()
        await self.broker.subscribe(PRESENCE_TOPIC)
        self._server = await asyncio.start_server(self._handle_http_conn, self.host, self.port)
        self.port = self._server.sockets[0].getsockname()[1]
        self.alive = True
        logger.info("EdgeGateway %s (%s) listening on %s:%s", self.node_id, self.region, self.host, self.port)

    async def stop(self) -> None:
        self.alive = False
        for client in list(self._clients.values()):
            await self._cleanup_client(client)
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        await self.broker.stop()

    def stats(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "region": self.region,
            "host": self.host,
            "port": self.port,
            "alive": self.alive,
            "broker_connected": self.broker.connected,
            "active_connections": len(self._clients),
            "active_channels": len(self._channel_clients),
            "connections_total": self.connections_total,
            "messages_in_total": self.messages_in_total,
            "messages_out_total": self.messages_out_total,
            "dropped_messages_total": self.dropped_messages_total,
            "uptime_seconds": round(time.time() - self.started_at, 2),
        }

    def prometheus_metrics(self) -> str:
        s = self.stats()
        labels = f'node="{self.node_id}",region="{self.region}"'
        lines = [
            "# HELP pulsemesh_active_connections Current open WebSocket connections",
            "# TYPE pulsemesh_active_connections gauge",
            f"pulsemesh_active_connections{{{labels}}} {s['active_connections']}",
            "# HELP pulsemesh_messages_in_total Total inbound client messages",
            "# TYPE pulsemesh_messages_in_total counter",
            f"pulsemesh_messages_in_total{{{labels}}} {s['messages_in_total']}",
            "# HELP pulsemesh_messages_out_total Total outbound fan-out deliveries",
            "# TYPE pulsemesh_messages_out_total counter",
            f"pulsemesh_messages_out_total{{{labels}}} {s['messages_out_total']}",
            "# HELP pulsemesh_dropped_messages_total Messages shed by slow-consumer backpressure",
            "# TYPE pulsemesh_dropped_messages_total counter",
            f"pulsemesh_dropped_messages_total{{{labels}}} {s['dropped_messages_total']}",
        ]
        return "\n".join(lines) + "\n"

    async def _handle_http_conn(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            req_line = await asyncio.wait_for(reader.readline(), timeout=10.0)
            if not req_line:
                writer.close()
                return
            parts = req_line.decode("ascii", errors="replace").strip().split(" ")
            if len(parts) < 2:
                writer.close()
                return
            method, target = parts[0].upper(), parts[1]

            headers: dict[str, str] = {}
            while True:
                line = await asyncio.wait_for(reader.readline(), timeout=10.0)
                if line in (b"\r\n", b"\n", b""):
                    break
                decoded = line.decode("ascii", errors="replace").strip()
                if ":" in decoded:
                    k, v = decoded.split(":", 1)
                    headers[k.strip().lower()] = v.strip()

            parsed = urlparse(target)
            path = parsed.path
            query = parse_qs(parsed.query)

            if headers.get("upgrade", "").lower() == "websocket" and path == "/ws":
                await self._upgrade_websocket(reader, writer, headers, query)
                return

            if method == "GET" and path == "/health":
                body = json.dumps({"status": "ok" if self.alive else "down", "node_id": self.node_id, "region": self.region})
                await self._send_http(writer, 200, "application/json", body.encode("utf-8"))
            elif method == "GET" and path == "/stats":
                await self._send_http(writer, 200, "application/json", json.dumps(self.stats()).encode("utf-8"))
            elif method == "GET" and path == "/metrics":
                await self._send_http(writer, 200, "text/plain; version=0.0.4", self.prometheus_metrics().encode("utf-8"))
            else:
                await self._send_http(writer, 404, "application/json", b'{"error":"not found"}')
        except Exception:
            try:
                writer.close()
            except OSError:
                pass

    @staticmethod
    async def _send_http(
        writer: asyncio.StreamWriter,
        status: int,
        content_type: str,
        body: bytes,
    ) -> None:
        reason = {200: "OK", 401: "Unauthorized", 403: "Forbidden", 404: "Not Found", 426: "Upgrade Required"}.get(status, "OK")
        resp = (
            f"HTTP/1.1 {status} {reason}\r\n"
            f"Content-Type: {content_type}\r\n"
            f"Content-Length: {len(body)}\r\n"
            f"Access-Control-Allow-Origin: *\r\n"
            f"Connection: close\r\n\r\n"
        ).encode("ascii") + body
        writer.write(resp)
        await writer.drain()
        writer.close()

    async def _upgrade_websocket(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        headers: dict[str, str],
        query: dict[str, list[str]],
    ) -> None:
        ws_key = headers.get("sec-websocket-key")
        if not ws_key:
            await self._send_http(writer, 400, "text/plain", b"Missing Sec-WebSocket-Key")
            return

        token = query.get("token", [None])[0]
        if not token:
            auth_header = headers.get("authorization", "")
            if auth_header.lower().startswith("bearer "):
                token = auth_header[7:].strip()

        user = query.get("user", [None])[0] or f"guest-{uuid.uuid4().hex[:5]}"
        allowed_channels = ["*"]

        if token:
            claims = verify_token(token, self.auth_secret)
            if claims is None:
                await self._send_http(writer, 401, "application/json", b'{"error":"invalid_token"}')
                return
            user = str(claims.get("sub", user))
            allowed_channels = list(claims.get("channels", ["*"]))
        elif self.require_auth:
            await self._send_http(writer, 401, "application/json", b'{"error":"token_required"}')
            return

        accept_key = compute_accept_key(ws_key)
        handshake = (
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {accept_key}\r\n"
            f"X-PulseMesh-Node: {self.node_id}\r\n\r\n"
        ).encode("ascii")
        writer.write(handshake)
        await writer.drain()

        ws = WebSocketConnection(reader, writer, is_client=False)
        client = ClientSession(
            client_id=f"c-{uuid.uuid4().hex[:8]}",
            user=user,
            ws=ws,
            allowed_channels=allowed_channels,
            outbound=asyncio.Queue(maxsize=self.outbound_queue_size),
        )
        self._clients[client.client_id] = client
        self.connections_total += 1

        self._enqueue_client(
            client,
            json.dumps(
                {
                    "type": "welcome",
                    "client_id": client.client_id,
                    "user": client.user,
                    "node_id": self.node_id,
                    "region": self.region,
                    "ts_ms": round(time.time() * 1000, 3),
                }
            ),
        )

        sender_task = asyncio.create_task(self._client_sender_loop(client))
        heartbeat_task = asyncio.create_task(self._client_heartbeat_loop(client))
        try:
            while self.alive:
                raw_text = await ws.recv_text()
                await self._handle_client_message(client, raw_text)
        except WebSocketClosed:
            pass
        except Exception as exc:
            logger.debug("Client %s error: %s", client.client_id, exc)
        finally:
            heartbeat_task.cancel()
            sender_task.cancel()
            await self._cleanup_client(client)

    async def _handle_client_message(self, client: ClientSession, raw_text: str) -> None:
        try:
            msg = json.loads(raw_text)
        except json.JSONDecodeError:
            self._enqueue_client(client, json.dumps({"type": "error", "error": "invalid_json"}))
            return

        op = str(msg.get("op", "")).lower()
        if op == "ping":
            self._enqueue_client(
                client,
                json.dumps({"type": "pong", "ts": msg.get("ts"), "node_id": self.node_id}),
            )
            return

        channel = str(msg.get("channel", "")).strip()
        if not channel:
            self._enqueue_client(client, json.dumps({"type": "error", "error": "missing_channel"}))
            return

        if not self._is_channel_allowed(client, channel):
            self._enqueue_client(client, json.dumps({"type": "error", "error": "forbidden_channel", "channel": channel}))
            return

        if op == "sub":
            await self._subscribe_client(client, channel)
        elif op == "unsub":
            await self._unsubscribe_client(client, channel)
        elif op == "pub":
            self.messages_in_total += 1
            sent_ms = round(time.time() * 1000, 3)
            envelope = {
                "type": "message",
                "channel": channel,
                "sender_id": client.client_id,
                "user": client.user,
                "origin_node": self.node_id,
                "origin_region": self.region,
                "sent_ms": sent_ms,
                "data": msg.get("data"),
            }
            payload = json.dumps(envelope).encode("utf-8")
            await self.broker.publish(f"ch:{channel}", payload)
            if self.emit_telemetry:
                telem = json.dumps(
                    {
                        "kind": "frame",
                        "channel": channel,
                        "user": client.user,
                        "origin_node": self.node_id,
                        "origin_region": self.region,
                        "bytes": len(payload),
                        "sent_ms": sent_ms,
                        "preview": str(msg.get("data"))[:120],
                    }
                ).encode("utf-8")
                await self.broker.publish(TELEMETRY_TOPIC, telem)
        else:
            self._enqueue_client(client, json.dumps({"type": "error", "error": f"unknown_op:{op}"}))

    @staticmethod
    def _is_channel_allowed(client: ClientSession, channel: str) -> bool:
        if "*" in client.allowed_channels:
            return True
        return channel in client.allowed_channels

    async def _subscribe_client(self, client: ClientSession, channel: str) -> None:
        if channel in client.channels:
            return
        client.channels.add(channel)
        first_for_node = len(self._channel_clients[channel]) == 0
        self._channel_clients[channel].add(client.client_id)
        if first_for_node:
            await self.broker.subscribe(f"ch:{channel}")

        member_info = {
            "client_id": client.client_id,
            "user": client.user,
            "node_id": self.node_id,
            "region": self.region,
        }
        self._presence[channel][client.client_id] = member_info
        await self.broker.publish(
            PRESENCE_TOPIC,
            json.dumps({"action": "join", "channel": channel, "member": member_info}).encode("utf-8"),
        )
        self._enqueue_client(
            client,
            json.dumps(
                {
                    "type": "sub_ok",
                    "channel": channel,
                    "members": list(self._presence[channel].values()),
                }
            ),
        )

    async def _unsubscribe_client(self, client: ClientSession, channel: str) -> None:
        if channel not in client.channels:
            return
        client.channels.discard(channel)
        self._channel_clients[channel].discard(client.client_id)
        if not self._channel_clients[channel]:
            self._channel_clients.pop(channel, None)
            await self.broker.unsubscribe(f"ch:{channel}")

        self._presence[channel].pop(client.client_id, None)
        await self.broker.publish(
            PRESENCE_TOPIC,
            json.dumps({"action": "leave", "channel": channel, "client_id": client.client_id}).encode("utf-8"),
        )

    async def _on_broker_message(self, topic: str, payload: bytes) -> None:
        if topic == PRESENCE_TOPIC:
            await self._handle_presence_event(payload)
            return
        if not topic.startswith("ch:"):
            return
        channel = topic[3:]
        client_ids = list(self._channel_clients.get(channel, ()))
        if not client_ids:
            return

        now_ms = round(time.time() * 1000, 3)
        try:
            data = json.loads(payload.decode("utf-8"))
            data["delivery_node"] = self.node_id
            data["delivery_region"] = self.region
            data["delivered_ms"] = now_ms
            if "sent_ms" in data:
                data["latency_ms"] = round(max(0.0, now_ms - float(data["sent_ms"])), 3)
            encoded = json.dumps(data)
        except Exception:
            encoded = payload.decode("utf-8", errors="replace")

        for cid in client_ids:
            client = self._clients.get(cid)
            if client is not None:
                self._enqueue_client(client, encoded)
                self.messages_out_total += 1

    async def _handle_presence_event(self, payload: bytes) -> None:
        try:
            event = json.loads(payload.decode("utf-8"))
        except Exception:
            return
        channel = event.get("channel")
        if not channel:
            return
        action = event.get("action")
        if action == "join" and "member" in event:
            m = event["member"]
            self._presence[channel][m["client_id"]] = m
        elif action == "leave" and "client_id" in event:
            self._presence[channel].pop(event["client_id"], None)

        client_ids = list(self._channel_clients.get(channel, ()))
        if not client_ids:
            return
        outbound = json.dumps(
            {
                "type": "presence",
                "channel": channel,
                "action": action,
                "members": list(self._presence[channel].values()),
            }
        )
        for cid in client_ids:
            client = self._clients.get(cid)
            if client is not None:
                self._enqueue_client(client, outbound)

    def _enqueue_client(self, client: ClientSession, message: str) -> None:
        if client.outbound.full():
            if self.backpressure_policy == "disconnect":
                asyncio.create_task(client.ws.close(1008, "slow consumer backpressure"))
                return
            try:
                client.outbound.get_nowait()
                client.messages_dropped += 1
                self.dropped_messages_total += 1
            except asyncio.QueueEmpty:
                pass
        try:
            client.outbound.put_nowait(message)
        except asyncio.QueueFull:
            client.messages_dropped += 1
            self.dropped_messages_total += 1

    async def _client_sender_loop(self, client: ClientSession) -> None:
        try:
            while not client.ws.closed:
                msg = await client.outbound.get()
                await client.ws.send_text(msg)
                client.messages_sent += 1
        except (asyncio.CancelledError, WebSocketClosed):
            pass

    async def _client_heartbeat_loop(self, client: ClientSession) -> None:
        try:
            while not client.ws.closed:
                await asyncio.sleep(15.0)
                await client.ws.send_ping(b"pm-hb")
        except (asyncio.CancelledError, WebSocketClosed):
            pass

    async def _cleanup_client(self, client: ClientSession) -> None:
        if client.client_id not in self._clients:
            return
        self._clients.pop(client.client_id, None)
        for ch in list(client.channels):
            await self._unsubscribe_client(client, ch)
        await client.ws.close(1000, "server shutdown")
