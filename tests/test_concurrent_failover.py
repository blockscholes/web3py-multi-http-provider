"""Concurrent callers should each try every candidate endpoint exactly once."""
import asyncio

from aiohttp import ClientSession, web
import pytest
from web3 import AsyncWeb3

from web3_multi_provider import AsyncMultiProvider


@pytest.mark.asyncio
async def test_parallel_failover_does_not_skip_the_healthy_endpoint():
    entered_first: dict[str, asyncio.Event] = {
        "0x1": asyncio.Event(),
        "0x2": asyncio.Event(),
    }
    first_switched = asyncio.Event()
    second_finished = asyncio.Event()
    attempts: dict[str, list[int]] = {"0x1": [], "0x2": []}

    async def first(request):
        payload = await request.json()
        key = payload["params"][0]
        attempts[key].append(0)
        entered_first[key].set()
        if key == "0x1":
            await entered_first["0x2"].wait()
        else:
            await first_switched.wait()
        raise web.HTTPServiceUnavailable()

    async def second(request):
        payload = await request.json()
        key = payload["params"][0]
        attempts[key].append(1)
        if key == "0x1":
            first_switched.set()
            await second_finished.wait()
        raise web.HTTPServiceUnavailable()

    async def healthy(request):
        payload = await request.json()
        key = payload["params"][0]
        attempts[key].append(2)
        response = web.json_response(
            {"jsonrpc": "2.0", "id": payload["id"], "result": key}
        )
        if key == "0x2":
            second_finished.set()
        return response

    app = web.Application()
    app.router.add_post("/first", first)
    app.router.add_post("/second", second)
    app.router.add_post("/healthy", healthy)
    runner = web.AppRunner(app)
    await runner.setup()
    try:
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        address = runner.addresses[0]
        provider = AsyncMultiProvider(
            [f"http://127.0.0.1:{address[1]}/{route}" for route in ("first", "second", "healthy")],
            exception_retry_configuration=None,
        )
        web3 = AsyncWeb3(provider)
        async with ClientSession() as session:
            await provider.cache_async_session(session)
            values = await asyncio.wait_for(
                asyncio.gather(
                    web3.manager.coro_request("eth_getBalance", ["0x1", "latest"]),
                    web3.manager.coro_request("eth_getBalance", ["0x2", "latest"]),
                ),
                timeout=5,
            )
        assert values == ["0x1", "0x2"]
        assert attempts == {"0x1": [0, 1, 2], "0x2": [0, 1, 2]}
    finally:
        await runner.cleanup()
