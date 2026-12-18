"""Latency-injecting TCP proxy in front of Redis (compose profile `chaos`).

`make chaos` points the scorer's Feast online store at this proxy instead of Redis.
With latency 0 it forwards bytes untouched; set a latency and every request chunk from
the client is held that long (plus jitter) before it reaches Redis. Only the scorer
goes through it: the stream processor keeps writing to Redis directly.

Control API (port 8004):  GET /  ·  POST /latency {"ms": 80, "jitter_ms": 20}
"""

from __future__ import annotations

import asyncio
import logging
import os
import random

import uvicorn
from fastapi import FastAPI
from prometheus_client import Gauge, make_asgi_app
from pydantic import BaseModel

from tripwire.common.log import setup_logging

log = logging.getLogger("tripwire.chaos")
INJECTED = Gauge("tripwire_chaos_redis_latency_ms", "Latency the chaos proxy adds per request")
UPSTREAM = (
    os.environ.get("CHAOS_UPSTREAM_HOST", "redis"),
    int(os.environ.get("CHAOS_UPSTREAM_PORT", "6379")),
)


class Latency(BaseModel):
    ms: float = 0
    jitter_ms: float = 0


state = Latency()


async def pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, delay: bool) -> None:
    try:
        while data := await reader.read(65536):
            if delay and state.ms > 0:
                jitter = random.uniform(-state.jitter_ms, state.jitter_ms)
                await asyncio.sleep(max(0.0, state.ms + jitter) / 1000)
            writer.write(data)
            await writer.drain()
    except (ConnectionError, asyncio.CancelledError):
        pass
    finally:
        writer.close()


async def handle(client_r: asyncio.StreamReader, client_w: asyncio.StreamWriter) -> None:
    try:
        up_r, up_w = await asyncio.open_connection(*UPSTREAM)
    except OSError as exc:
        log.warning("upstream connect failed: %s", exc)
        client_w.close()
        return
    await asyncio.gather(pipe(client_r, up_w, delay=True), pipe(up_r, client_w, delay=False))


def create_app() -> FastAPI:
    app = FastAPI(title="Tripwire chaos: Redis latency")
    app.mount("/metrics", make_asgi_app())

    @app.get("/")
    def get() -> Latency:
        return state

    @app.post("/latency")
    def set_latency(body: Latency) -> Latency:
        state.ms, state.jitter_ms = body.ms, body.jitter_ms
        INJECTED.set(body.ms)
        log.info("redis latency now %.0f ms (+/- %.0f)", body.ms, body.jitter_ms)
        return state

    return app


async def main_async() -> None:
    server = await asyncio.start_server(handle, "0.0.0.0", 6380)
    api = uvicorn.Server(
        uvicorn.Config(create_app(), host="0.0.0.0", port=8004, log_level="warning")
    )
    log.info("proxying :6380 -> %s:%d", *UPSTREAM)
    async with server:
        await asyncio.gather(server.serve_forever(), api.serve())


def main() -> None:
    setup_logging()
    INJECTED.set(0)
    asyncio.run(main_async())


if __name__ == "__main__":
    main()
