import json
import os
from datetime import UTC, datetime
from types import SimpleNamespace

import httpx
import pytest
import respx

from oanda_mcp.client import OANDAClient
from oanda_mcp.config import Settings
from oanda_mcp.service import TradingService

BASE = "https://api-fxpractice.oanda.com"
ACCOUNT = "/v3/accounts/test-account"


def spec(name="EUR_USD", **changes):
    data = {
        "name": name,
        "displayName": name.replace("_", "/"),
        "pipLocation": -4,
        "displayPrecision": 5,
        "marginRate": "0.02",
        "tradeUnitsPrecision": 0,
        "minimumTradeSize": "1",
        "maximumOrderUnits": "100000000",
        "minimumTrailingStopDistance": "0.00050",
        "maximumTrailingStopDistance": "1.00000",
    }
    if name == "SPX500_USD":
        data.update(
            pipLocation=0,
            displayPrecision=1,
            tradeUnitsPrecision=1,
            minimumTradeSize="0.1",
            marginRate="0.05",
            minimumTrailingStopDistance="0.5",
            maximumTrailingStopDistance="10000.0",
        )
    data.update(changes)
    return data


def bar(time, low, high, close, complete=True):
    return {
        "time": time,
        "complete": complete,
        "volume": 42,
        "mid": {"o": close, "h": high, "l": low, "c": close},
        "bid": {"o": close, "h": high, "l": low, "c": close},
        "ask": {"o": close, "h": high, "l": low, "c": close},
    }


@pytest.fixture(autouse=True)
def isolated_environment(monkeypatch, request):
    if request.node.get_closest_marker("integration"):
        return
    for key in list(os.environ):
        if key.startswith("OANDA_") or key == "RUN_PRACTICE_TESTS":
            monkeypatch.delenv(key, raising=False)


@pytest.fixture(autouse=True)
def isolated_listener_db(isolated_environment, monkeypatch, tmp_path):
    # Tests never touch ~/.local/share/oanda-mcp or a real Orca CLI.
    monkeypatch.setenv("OANDA_LISTENER_DB", str(tmp_path / "listener.sqlite3"))
    monkeypatch.setenv("OANDA_ACTION_JOURNAL_PATH", str(tmp_path / "action-journal.jsonl"))
    monkeypatch.setenv("ORCA_CLI_COMMAND", "/nonexistent/orca-for-tests")


@pytest.fixture(autouse=True)
def no_network(request):
    if request.node.get_closest_marker("integration"):
        yield
    else:
        # Use the global router so respx.get/post registrations share the active scope.
        # Unmocked requests still fail; individual tests assert meaningful call counts.
        respx.mock.start()
        try:
            yield
        finally:
            respx.mock.stop(quiet=True)


@pytest.fixture
async def broker():
    now = datetime.now(UTC)
    state = SimpleNamespace(
        now=now,
        bid="1.09990",
        ask="1.10000",
        timestamp=now.isoformat(),
        pending=[],
        positions=[],
        open_trades=[],
        posted=[],
        puts=[],
        account={
            "id": "test-account",
            "currency": "USD",
            "balance": "10000",
            "NAV": "10000",
            "unrealizedPL": "10",
            "pl": "100",
            "marginUsed": "100",
            "marginAvailable": "100000",
            "hedgingEnabled": False,
            "positionValue": "0",
            "openTradeCount": 1,
            "openPositionCount": 1,
            "pendingOrderCount": 0,
        },
        instruments=[spec(), spec("SPX500_USD"), spec("GBP_USD")],
        conversions=[],
        complete=True,
    )
    settings = Settings(api_token="fake-test-token", account_id="test-account")
    service = TradingService(OANDAClient(settings))
    service.orders.clock = lambda: now
    state.service = service
    respx.get(BASE + ACCOUNT + "/instruments").mock(
        side_effect=lambda r: httpx.Response(200, json={"instruments": state.instruments})
    )
    respx.get(BASE + ACCOUNT + "/summary").mock(
        side_effect=lambda r: httpx.Response(200, json={"account": state.account})
    )
    respx.get(BASE + ACCOUNT + "/pendingOrders").mock(
        side_effect=lambda r: httpx.Response(200, json={"orders": state.pending})
    )
    respx.get(BASE + ACCOUNT + "/openPositions").mock(
        side_effect=lambda r: httpx.Response(200, json={"positions": state.positions})
    )
    respx.get(BASE + ACCOUNT + "/openTrades").mock(
        side_effect=lambda r: httpx.Response(200, json={"trades": state.open_trades})
    )

    def pricing(request):
        instrument = request.url.params["instruments"]
        bid, ask = ("6004.8", "6005.0") if instrument == "SPX500_USD" else (state.bid, state.ask)
        return httpx.Response(
            200,
            json={
                "prices": [
                    {
                        "instrument": instrument,
                        "time": state.timestamp,
                        "tradeable": True,
                        "bids": [{"price": bid}],
                        "asks": [{"price": ask}],
                    }
                ],
                "homeConversions": state.conversions,
            },
        )

    respx.get(BASE + ACCOUNT + "/pricing").mock(side_effect=pricing)

    def candle_response(request):
        if "SPX500_USD" in request.url.path:
            low, high, close = "6000.14", "6010.25", "6008.15"
        elif request.url.params["granularity"] == "D":
            low, high, close = "1.07000", "1.11000", "1.09000"
        else:
            low, high, close = "1.080004", "1.105006", "1.100005"
        return httpx.Response(
            200,
            json={
                "candles": [
                    bar("2026-01-01T09:30:00Z", "1.07", "1.11", "1.09"),
                    bar("2026-01-01T09:45:00Z", low, high, close, state.complete),
                    bar("2026-01-01T10:00:00Z", "0.00001", "999999", "1.2", False),
                ]
            },
        )

    respx.get(url__regex=BASE + r"/v3/instruments/[^/]+/candles").mock(side_effect=candle_response)

    def post(request):
        state.posted.append(json.loads(request.content))
        order = state.posted[-1]["order"]
        result = {"orderCreateTransaction": {"id": "101"}, "relatedTransactionIDs": ["101"]}
        if order["type"] == "MARKET":
            result["orderFillTransaction"] = {
                "id": "102",
                "orderID": "101",
                "type": "ORDER_FILL",
                "units": order["units"],
                "price": state.ask if not order["units"].startswith("-") else state.bid,
                "tradeOpened": {"tradeID": "102"},
            }
            result["relatedTransactionIDs"].append("102")
        return httpx.Response(201, json=result)

    state.post_route = respx.post(BASE + ACCOUNT + "/orders").mock(side_effect=post)
    yield state
    await service.client.close()


@pytest.fixture
def intent_data():
    return {
        "instrument": "EUR_USD",
        "direction": "buy",
        "order_type": "market",
        "stop_loss": {"kind": "distance", "value": "0.001"},
        "take_profit": {"kind": "risk_reward", "ratio": "3"},
        "size": {"kind": "units", "units": "1000"},
    }
