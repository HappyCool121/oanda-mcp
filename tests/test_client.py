import httpx
import pytest
import respx

from oanda_mcp.client import BrokerError

from .conftest import ACCOUNT, BASE


async def test_read_retries_but_mutation_never_retries(broker):
    read = respx.get(BASE + ACCOUNT + "/retry").mock(
        side_effect=[
            httpx.Response(503),
            httpx.Response(429),
            httpx.Response(200, json={"ok": True}),
        ]
    )
    assert await broker.service.client.get("/retry") == {"ok": True}
    assert read.call_count == 3
    write = respx.put(BASE + ACCOUNT + "/orders/1/cancel").respond(503)
    with pytest.raises(BrokerError, match="503"):
        await broker.service.client.mutate("PUT", "/orders/1/cancel")
    assert write.call_count == 1


async def test_authorization_only_in_header_and_no_error_leak(broker, caplog):
    route = respx.get(BASE + ACCOUNT + "/secret").respond(
        401, json={"errorMessage": "Authorization: Bearer fake-test-token"}
    )
    with pytest.raises(BrokerError) as error:
        await broker.service.client.get("/secret")
    request = route.calls[0].request
    assert request.headers["Authorization"] == "Bearer fake-test-token"
    assert "fake-test-token" not in str(request.url)
    assert "fake-test-token" not in str(error.value)
    assert "fake-test-token" not in caplog.text
