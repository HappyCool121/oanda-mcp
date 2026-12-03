import json

import httpx
import pytest
import respx

from oanda_mcp import history
from oanda_mcp.client import OANDAClient
from oanda_mcp.config import Settings
from oanda_mcp.safety import SafetyError
from oanda_mcp.server import create_server

from .conftest import ACCOUNT, BASE


def tx(id_, type_="ORDER_FILL", **extra):
    return {"id": str(id_), "type": type_, "time": "2026-01-01T00:00:00Z", **extra}


@pytest.fixture
async def client():
    client = OANDAClient(Settings(api_token="fake-test-token", account_id="test-account"))
    yield client
    await client.close()


async def test_since_id_pages_until_caught_up(client):
    calls = []

    def sinceid(request):
        cursor = int(request.url.params["id"])
        calls.append(cursor)
        rows = [tx(i) for i in range(cursor + 1, min(cursor + 3, 7) + 1)]
        return httpx.Response(200, json={"transactions": rows, "lastTransactionID": "7"})

    respx.get(BASE + ACCOUNT + "/transactions/sinceid").mock(side_effect=sinceid)
    result = await history.get_transactions(client, since_id="1", limit=100)
    assert [row["id"] for row in result["transactions"]] == [str(i) for i in range(2, 8)]
    assert calls == [1, 4]
    assert result["broker_last_transaction_id"] == "7"
    assert result["next_since_id"] == "7"
    assert result["truncated"] is False


async def test_since_id_type_filter_and_limit(client):
    route = respx.get(BASE + ACCOUNT + "/transactions/sinceid").mock(
        return_value=httpx.Response(
            200,
            json={"transactions": [tx(5), tx(6), tx(7)], "lastTransactionID": "9"},
        )
    )
    result = await history.get_transactions(
        client, since_id="4", types=["order_fill", "ORDER_CANCEL"], limit=2
    )
    assert route.calls[0].request.url.params["type"] == "ORDER_FILL,ORDER_CANCEL"
    assert result["count"] == 2 and result["truncated"] is True


async def test_private_fields_removed(client):
    respx.get(BASE + ACCOUNT + "/transactions/sinceid").mock(
        return_value=httpx.Response(
            200,
            json={
                "transactions": [tx(5, accountBalance="123", accountID="a", userID=9, pl="1")],
                "lastTransactionID": "5",
            },
        )
    )
    row = (await history.get_transactions(client, since_id="4"))["transactions"][0]
    assert "accountBalance" not in row and "accountID" not in row and "userID" not in row
    assert row["pl"] == "1"


async def test_time_range_uses_idrange_from_page_bounds_only(client):
    respx.get(BASE + ACCOUNT + "/transactions").mock(
        return_value=httpx.Response(
            200,
            json={
                "pages": [
                    "https://evil.example/v3/accounts/x/transactions/idrange?from=10&to=11",
                    "https://api-fxpractice.oanda.com/v3/accounts/x/transactions/idrange?from=12&to=13",
                ],
                "lastTransactionID": "13",
            },
        )
    )
    idrange = respx.get(BASE + ACCOUNT + "/transactions/idrange").mock(
        side_effect=lambda r: httpx.Response(
            200,
            json={
                "transactions": [
                    tx(i) for i in range(int(r.url.params["from"]), int(r.url.params["to"]) + 1)
                ]
            },
        )
    )
    result = await history.get_transactions(
        client, start="2026-01-01T00:00:00Z", end="2026-01-02T00:00:00Z", limit=3
    )
    assert [row["id"] for row in result["transactions"]] == ["10", "11", "12"]
    assert idrange.call_count == 2


@pytest.mark.parametrize(
    "kwargs",
    [{}, {"since_id": "1", "start": "2026-01-01T00:00:00Z"}, {"since_id": "1", "limit": 0}],
)
async def test_invalid_arguments(client, kwargs):
    with pytest.raises(SafetyError):
        await history.get_transactions(client, **kwargs)


async def test_invalid_since_id_rejected(client):
    with pytest.raises(SafetyError):
        await history.get_transactions(client, since_id="1&x=2")


async def test_trade_history_normalized(client):
    route = respx.get(BASE + ACCOUNT + "/trades").mock(
        return_value=httpx.Response(
            200,
            json={
                "trades": [
                    {
                        "id": "42",
                        "instrument": "EUR_USD",
                        "initialUnits": "-3",
                        "price": "1.1",
                        "averageClosePrice": "1.09",
                        "realizedPL": "0.03",
                        "openTime": "a",
                        "closeTime": "b",
                        "closingTransactionIDs": ["50"],
                    }
                ]
            },
        )
    )
    result = await history.get_trade_history(client, "EUR_USD", 5)
    params = route.calls[0].request.url.params
    assert params["state"] == "CLOSED" and params["instrument"] == "EUR_USD"
    assert params["count"] == "5"
    trade = result["trades"][0]
    assert trade["direction"] == "sell" and trade["realized_pl"] == "0.03"


async def test_mcp_tools_registered_and_read_only(broker):
    respx.get(BASE + ACCOUNT + "/trades").mock(
        return_value=httpx.Response(200, json={"trades": []})
    )
    app = create_server(broker.service.client.settings)
    tools = {tool.name: tool for tool in await app.list_tools()}
    for name in ("get_transactions", "get_trade_history"):
        assert tools[name].annotations.readOnlyHint is True
    content = await app.call_tool("get_trade_history", {"instrument": "EUR_USD"})
    assert json.loads(content[0].text) == {"trades": [], "count": 0}
    assert not broker.posted
    assert all(call.request.method == "GET" for call in respx.calls)
