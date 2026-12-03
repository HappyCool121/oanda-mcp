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
    assert json.loads(content[0].text) == {"trades": [], "count": 0, "truncated": False}
    assert not broker.posted
    assert all(call.request.method == "GET" for call in respx.calls)


async def test_trade_history_start_end_filtering(client):
    trades = [
        {
            "id": "53",
            "instrument": "EUR_USD",
            "initialUnits": "100",
            "price": "1.10",
            "averageClosePrice": "1.11",
            "realizedPL": "1.0",
            "openTime": "2026-01-03T08:00:00Z",
            "closeTime": "2026-01-03T12:00:00Z",
        },
        {
            "id": "52",
            "instrument": "EUR_USD",
            "initialUnits": "-100",
            "price": "1.10",
            "averageClosePrice": "1.09",
            "realizedPL": "1.0",
            "openTime": "2026-01-02T08:00:00Z",
            "closeTime": "2026-01-02T12:00:00Z",
        },
        {
            "id": "51",
            "instrument": "EUR_USD",
            "initialUnits": "100",
            "price": "1.10",
            "averageClosePrice": "1.09",
            "realizedPL": "-1.0",
            "openTime": "2026-01-01T08:00:00Z",
            "closeTime": "2026-01-01T12:00:00Z",
        },
    ]
    respx.get(BASE + ACCOUNT + "/trades").mock(
        return_value=httpx.Response(200, json={"trades": trades})
    )

    both = await history.get_trade_history(
        client,
        start="2026-01-01T12:00:00Z",
        end="2026-01-02T12:00:00Z",
    )
    assert [t["trade_id"] for t in both["trades"]] == ["52", "51"]
    assert both["count"] == 2

    start_only = await history.get_trade_history(client, start="2026-01-02T12:00:00Z")
    assert [t["trade_id"] for t in start_only["trades"]] == ["53", "52"]

    end_only = await history.get_trade_history(client, end="2026-01-01T12:00:00Z")
    assert [t["trade_id"] for t in end_only["trades"]] == ["51"]

    limited = await history.get_trade_history(
        client, count=1, start="2026-01-01T00:00:00Z", end="2026-01-04T00:00:00Z"
    )
    assert [t["trade_id"] for t in limited["trades"]] == ["53"]


async def test_trade_history_pages_before_id_when_filtering(client):
    page1 = [
        {
            "id": str(1000 - i),
            "instrument": "EUR_USD",
            "initialUnits": "10",
            "price": "1.10",
            "averageClosePrice": "1.10",
            "realizedPL": "0",
            "openTime": "2026-01-05T00:00:00Z",
            "closeTime": "2026-01-05T12:00:00Z",
        }
        for i in range(500)
    ]
    page2 = [
        {
            "id": "499",
            "instrument": "EUR_USD",
            "initialUnits": "10",
            "price": "1.10",
            "averageClosePrice": "1.12",
            "realizedPL": "0.20",
            "openTime": "2026-01-02T00:00:00Z",
            "closeTime": "2026-01-02T12:00:00Z",
        }
    ]
    calls = []

    def handler(request):
        before = request.url.params.get("beforeID")
        calls.append(before)
        return httpx.Response(200, json={"trades": page1 if before is None else page2})

    respx.get(BASE + ACCOUNT + "/trades").mock(side_effect=handler)
    result = await history.get_trade_history(
        client, start="2026-01-02T00:00:00Z", end="2026-01-03T00:00:00Z"
    )
    assert calls == [None, "501"]
    assert [t["trade_id"] for t in result["trades"]] == ["499"]
    assert result["truncated"] is False


async def test_trade_history_sets_truncated_when_scan_cap_reached(client):
    page_counter = {"n": 0}

    def handler(request):
        idx = page_counter["n"]
        page_counter["n"] += 1
        base_id = 10000 - idx * 500
        batch = [
            {
                "id": str(base_id - i),
                "instrument": "EUR_USD",
                "initialUnits": "10",
                "price": "1.10",
                "averageClosePrice": "1.10",
                "realizedPL": "0",
                "openTime": "2026-01-10T00:00:00Z",
                "closeTime": "2026-01-10T12:00:00Z",
            }
            for i in range(500)
        ]
        return httpx.Response(200, json={"trades": batch})

    respx.get(BASE + ACCOUNT + "/trades").mock(side_effect=handler)
    result = await history.get_trade_history(
        client, start="2026-01-01T00:00:00Z", end="2026-01-02T00:00:00Z"
    )
    assert page_counter["n"] == history.MAX_TRADE_HISTORY_PAGES
    assert result["trades"] == []
    assert result["count"] == 0
    assert result["truncated"] is True


@pytest.mark.parametrize(
    ("start", "end"),
    [
        ("not-a-date", None),
        (None, "not-a-date"),
        ("2026-01-05T00:00:00Z", "2026-01-01T00:00:00Z"),
    ],
)
async def test_trade_history_invalid_time_filters_rejected(client, start, end):
    with pytest.raises(SafetyError):
        await history.get_trade_history(client, start=start, end=end)


async def test_mcp_trade_history_passes_start_end(broker):
    respx.get(BASE + ACCOUNT + "/trades").mock(
        return_value=httpx.Response(
            200,
            json={
                "trades": [
                    {
                        "id": "1",
                        "instrument": "EUR_USD",
                        "initialUnits": "100",
                        "price": "1.10",
                        "averageClosePrice": "1.11",
                        "realizedPL": "1.0",
                        "openTime": "2026-01-02T00:00:00Z",
                        "closeTime": "2026-01-02T06:00:00Z",
                    },
                    {
                        "id": "2",
                        "instrument": "EUR_USD",
                        "initialUnits": "100",
                        "price": "1.10",
                        "averageClosePrice": "1.11",
                        "realizedPL": "1.0",
                        "openTime": "2026-01-01T00:00:00Z",
                        "closeTime": "2026-01-01T06:00:00Z",
                    },
                ]
            },
        )
    )
    app = create_server(broker.service.client.settings)
    try:
        content = await app.call_tool(
            "get_trade_history",
            {
                "instrument": "EU",
                "start": "2026-01-02T00:00:00Z",
                "end": "2026-01-02T23:59:59Z",
            },
        )
        data = json.loads(content[0].text)
        assert data["count"] == 1
        assert data["trades"][0]["trade_id"] == "1"
    finally:
        async with app.settings.lifespan(app):
            pass
