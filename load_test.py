"""Async WebSocket Load Generator & Latency Benchmark for PulseMesh."""

from __future__ import annotations

import argparse
import asyncio
import json
import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pulsemesh.websocket import connect_websocket


async def run_benchmark(url: str, num_clients: int, messages_per_client: int) -> None:
    print(f"Connecting {num_clients} concurrent WebSocket clients to {url}...")
    t0 = time.perf_counter()

    clients = await asyncio.gather(
        *(connect_websocket(f"{url}?user=bench-{i}") for i in range(num_clients))
    )
    handshake_ms = (time.perf_counter() - t0) * 1000
    print(f"Connected {num_clients} clients in {handshake_ms:.1f} ms")

    for ws in clients:
        await ws.recv_text()  # welcome
        await ws.send_text(json.dumps({"op": "sub", "channel": "bench:room"}))
        await ws.recv_text()  # sub_ok

    latencies: list[float] = []
    received = 0
    expected_total = num_clients * messages_per_client

    async def reader_task(ws) -> None:
        nonlocal received
        while received < expected_total:
            raw = await ws.recv_text()
            msg = json.loads(raw)
            if msg.get("type") == "message":
                received += 1
                if "latency_ms" in msg:
                    latencies.append(float(msg["latency_ms"]))

    # Drain incoming fanout on all clients concurrently
    async def drain_client(ws, target_count: int) -> list[float]:
        lats: list[float] = []
        count = 0
        while count < target_count:
            raw = await ws.recv_text()
            msg = json.loads(raw)
            if msg.get("type") == "message":
                count += 1
                if "latency_ms" in msg:
                    lats.append(float(msg["latency_ms"]))
        return lats

    start_pub = time.perf_counter()
    drain_tasks = [asyncio.create_task(drain_client(ws, expected_total)) for ws in clients]

    async def publish_from(ws, idx: int) -> None:
        for m in range(messages_per_client):
            await ws.send_text(
                json.dumps({"op": "pub", "channel": "bench:room", "data": f"c{idx}-m{m}"})
            )

    await asyncio.gather(*(publish_from(ws, i) for i, ws in enumerate(clients)))
    all_lats = await asyncio.wait_for(asyncio.gather(*drain_tasks), timeout=20.0)
    elapsed = time.perf_counter() - start_pub

    for sub_lats in all_lats:
        latencies.extend(sub_lats)

    for ws in clients:
        await ws.close()

    total_deliveries = len(latencies)
    latencies.sort()
    p50 = latencies[int(0.50 * len(latencies))] if latencies else 0.0
    p95 = latencies[int(0.95 * len(latencies))] if latencies else 0.0
    p99 = latencies[int(0.99 * len(latencies))] if latencies else 0.0
    avg = statistics.mean(latencies) if latencies else 0.0

    print("\n--- PulseMesh Benchmark Report ---")
    print(f"Concurrent Clients   : {num_clients}")
    print(f"Published Messages   : {expected_total}")
    print(f"Total Fan-Out Frames : {total_deliveries}")
    print(f"Elapsed Time         : {elapsed:.3f} s")
    print(f"Fan-Out Throughput   : {total_deliveries / max(0.001, elapsed):.1f} deliveries/sec")
    print(f"Latency Avg / P50    : {avg:.2f} ms / {p50:.2f} ms")
    print(f"Latency P95 / P99    : {p95:.2f} ms / {p99:.2f} ms")


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark PulseMesh WebSocket cluster.")
    parser.add_argument("--url", default="ws://127.0.0.1:8080/ws")
    parser.add_argument("--clients", type=int, default=20)
    parser.add_argument("--messages", type=int, default=10)
    args = parser.parse_args()
    asyncio.run(run_benchmark(args.url, args.clients, args.messages))


if __name__ == "__main__":
    main()
