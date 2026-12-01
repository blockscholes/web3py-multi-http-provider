"""End-to-end provider selection and PoA normalization without a remote node."""

import asyncio
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from threading import Thread

import aiohttp
import pytest

from web3_multi_provider.async_multi_http_provider import AsyncFallbackProvider, AsyncMultiProvider
from web3_multi_provider.multi_http_provider import FallbackProvider, MultiProvider


EXTRA_DATA = "0x" + "ab" * 64


@contextmanager
def rpc_server(status):
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            received.append(request["method"])
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            reply = json.dumps({
                "jsonrpc": "2.0", "id": request["id"],
                "result": {"number": "0x9", "extraData": EXTRA_DATA},
            }).encode()
            self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        worker = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", received
        finally:
            server.shutdown()
            worker.join()


def verify_response(response):
    block = response["result"]
    assert block["number"] == "0x9"
    assert block["proofOfAuthorityData"].hex() == "ab" * 64
    assert "extraData" not in block


@pytest.mark.parametrize("provider_class, failing_requests", [(MultiProvider, 1), (FallbackProvider, 2)])
def test_http_provider_switches_endpoints_and_normalizes_poa(provider_class, failing_requests):
    with rpc_server(503) as (unavailable, failures), rpc_server(200) as (healthy, requests):
        provider = provider_class([unavailable, healthy], exception_retry_configuration=None)
        for _ in range(2):
            verify_response(provider.make_request("eth_getBlockByNumber", ["latest", False]))
        assert failures == ["eth_getBlockByNumber"] * failing_requests
        assert requests == ["eth_getBlockByNumber"] * 2


@pytest.mark.parametrize(
    "provider_class, failing_requests", [(AsyncMultiProvider, 1), (AsyncFallbackProvider, 2)]
)
def test_async_provider_switches_endpoints_and_normalizes_poa(provider_class, failing_requests):
    async def run(urls):
        provider = provider_class(urls, exception_retry_configuration=None)
        async with aiohttp.ClientSession() as session:
            for endpoint in provider._providers:
                await endpoint.cache_async_session(session)
            for _ in range(2):
                response = await provider.make_request("eth_getBlockByNumber", ["latest", False])
                verify_response(response)

    with rpc_server(503) as (unavailable, failures), rpc_server(200) as (healthy, requests):
        asyncio.run(run([unavailable, healthy]))
        assert failures == ["eth_getBlockByNumber"] * failing_requests
        assert requests == ["eth_getBlockByNumber"] * 2
