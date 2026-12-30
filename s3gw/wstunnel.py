"""SSH over the HTTPS port of the new S3 (docs/site-reverse.md): no extra port on the site's router.

    python -m s3gw.wstunnel serve                 # new S3's VM: WebSocket on 127.0.0.1:9111 -> sshd
    python -m s3gw.wstunnel connect wss://HOST:9443/.s3gw-tunnel    # minio2: ProxyCommand of ssh

Only carries bytes. Access is guarded by nginx (minio2's address, TLS) and by sshd (key limited to one port).
"""
from __future__ import annotations

import argparse
import asyncio
import os
import sys
from typing import Any, Awaitable, Callable, Optional

import aiohttp
from aiohttp import web

CHUNK = 64 * 1024


async def _pump(ws: Any, reader: asyncio.StreamReader, write: Callable[[bytes], Awaitable[None]]) -> None:
    """Both directions until either side ends."""
    async def out() -> None:
        while data := await reader.read(CHUNK):
            await ws.send_bytes(data)

    async def back() -> None:
        async for msg in ws:
            if msg.type != aiohttp.WSMsgType.BINARY:
                break
            await write(msg.data)

    tasks = [asyncio.create_task(out()), asyncio.create_task(back())]
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


def build_app(host: str, port: int) -> web.Application:
    async def handle(request: web.Request) -> web.StreamResponse:
        try:
            reader, writer = await asyncio.open_connection(host, port)
        except OSError:
            return web.Response(status=502)

        async def write(data: bytes) -> None:
            writer.write(data)
            await writer.drain()

        try:
            ws = web.WebSocketResponse(max_msg_size=0)
            await ws.prepare(request)
            await _pump(ws, reader, write)
            await ws.close()
            return ws
        finally:
            writer.close()

    app = web.Application()
    app.router.add_get("/.s3gw-tunnel", handle)
    return app


async def connect(url: str) -> None:
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader()
    await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin)
    fd = sys.stdout.fileno()

    def write_all(data: bytes) -> None:
        view = memoryview(data)
        while view:
            view = view[os.write(fd, view):]

    async def write(data: bytes) -> None:
        await loop.run_in_executor(None, write_all, data)

    timeout = aiohttp.ClientTimeout(total=None, sock_connect=10)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.ws_connect(url, max_msg_size=0) as ws:
            await _pump(ws, reader, write)


def main(argv: Optional[list] = None) -> int:
    p = argparse.ArgumentParser(description="SSH over the new S3's HTTPS port")
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("serve")
    s.add_argument("--listen-port", type=int, default=9111, help="on 127.0.0.1")
    s.add_argument("--ssh-host", default="127.0.0.1")
    s.add_argument("--ssh-port", type=int, default=22)
    c = sub.add_parser("connect")
    c.add_argument("url")
    a = p.parse_args(argv)
    if a.cmd == "serve":
        web.run_app(build_app(a.ssh_host, a.ssh_port), host="127.0.0.1", port=a.listen_port, access_log=None)
        return 0
    try:
        asyncio.run(connect(a.url))
    except (aiohttp.ClientError, OSError) as exc:
        print(f"wstunnel: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
