"""Bytes pass unchanged both ways, and a dead sshd gives 502 instead of a hang."""
import asyncio
import os
import socket
import subprocess
import sys

from aiohttp import web

from s3gw.wstunnel import build_app


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def _echo_through(ssh_up: bool, payload: bytes):
    async def echo(r, w):
        while d := await r.read(65536):
            w.write(d)
            await w.drain()
        w.close()

    ssh_port, ws_port = _free_port(), _free_port()
    server = await asyncio.start_server(echo, "127.0.0.1", ssh_port) if ssh_up else None
    runner = web.AppRunner(build_app("127.0.0.1", ssh_port))
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", ws_port).start()
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "s3gw.wstunnel", "connect", f"ws://127.0.0.1:{ws_port}/.s3gw-tunnel",
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        if not ssh_up:
            return await asyncio.wait_for(proc.wait(), 20), b""

        async def feed():
            proc.stdin.write(payload)
            await proc.stdin.drain()

        feeding = asyncio.create_task(feed())
        got = await asyncio.wait_for(proc.stdout.readexactly(len(payload)), 30)
        await feeding
        proc.stdin.close()
        return await asyncio.wait_for(proc.wait(), 20), got
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
        if server:
            server.close()
        await runner.cleanup()


def test_bytes_pass_unchanged():
    payload = os.urandom(5_000_003)
    code, got = asyncio.run(_echo_through(True, payload))
    assert got == payload
    assert code == 0


def test_sshd_down_fails_fast():
    code, _ = asyncio.run(_echo_through(False, b""))
    assert code == 1
