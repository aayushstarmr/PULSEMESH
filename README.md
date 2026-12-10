# PulseMesh — Distributed Real-Time WebSocket Gateway & Pub/Sub Cloud Platform

PulseMesh is a zero-dependency, real-time cloud messaging engine and observability platform built on pure `asyncio` networking primitives:

- **Mesh Pub/Sub Broker (`pulsemesh/broker.py`)**: A custom TCP Pub/Sub router (NATS-inspired wire protocol `IDENT`, `SUB`, `UNSUB`, `PUB`, `MSG`, `PING`/`PONG`) linking regional edge nodes.
- **RFC 6455 WebSocket Edge Gateways (`pulsemesh/gateway.py` & `pulsemesh/websocket.py`)**: Custom HTTP/1.1 Upgrade & WebSocket frame parser/serializer with HS256 JWT authentication, cross-node presence tracking, bounded outbound ring-buffer backpressure (`drop_oldest` / `disconnect`), heartbeats, and `/metrics` Prometheus exposition.
- **L7 Load Balancer (`pulsemesh/load_balancer.py`)**: Reverse proxy & bidirectional WebSocket tunnel supporting `least_connections` / `round_robin`, active `/health` probes, and automatic failover.
- **Control Plane & Real-Time Console (`pulsemesh/control_plane.py` & `web/`)**: Live observability UI with throughput/latency charts, WebSocket frame inspector, Chaos Engineering (Kill/Revive edge nodes), and an interactive cross-region collaborative whiteboard + chat playground.

---

## Quick Start

```bash
python3 run_cluster.py
```

Then open **http://127.0.0.1:8000** in your browser.

- **Control Plane & Dashboard:** `http://127.0.0.1:8000`
- **L7 Load Balancer (WS/HTTP):** `ws://127.0.0.1:8080/ws`
- **Edge Nodes:** `:8081` (`us-east-1`), `:8082` (`eu-west-1`), `:8083` (`ap-south-1`)
- **Prometheus Metrics:** `http://127.0.0.1:8081/metrics`

---

## Run Tests & Benchmark

```bash
# Run unit and end-to-end integration tests
python3 -m unittest discover -s tests -v

# Run concurrent WebSocket load benchmark (start cluster first)
python3 bench/load_test.py --clients 30 --messages 15
```

---

## Resume Talking Points

- Implemented an RFC 6455 WebSocket server and TCP Pub/Sub mesh broker in pure Python `asyncio`, enabling sub-millisecond cross-node message fan-out and channel presence sync.
- Built an L7 reverse proxy with active health checks, least-connections routing, and automated failover across regional edge nodes.
- Engineered slow-consumer backpressure protection using bounded per-client outbound queues and exposed Prometheus `/metrics` telemetry alongside a real-time Chaos Engineering web console.
