import asyncio
import json
from datetime import UTC, datetime, timedelta

import pytest

from oanda_mcp.config import Settings
from oanda_mcp.realtime.alerts import PriceAlertWatcher, crossed
from oanda_mcp.realtime.config import ListenerConfig
from oanda_mcp.realtime.store import Store
from oanda_mcp.realtime.streaming import ReadOnlyClient
from oanda_mcp.server import create_server

from .realtime_helpers import FakeResponse, FakeStreamHTTP


def price(instrument, bid, ask):
    return {
        "type": "PRICE",
        "instrument": instrument,
        "time": "2026-01-01T10:00:00.5Z",
        "bids": [{"price": bid, "liquidity": 1}],
        "asks": [{"price": ask, "liquidity": 1}],
        "tradeable": True,
    }


@pytest.mark.parametrize(
    "direction,level,bid,ask,expected",
    [
        ("above", "1.1000", "1.0999", "1.1001", False),  # ask above but bid not: no fire
        ("above", "1.1000", "1.1000", "1.1002", True),  # bid at level
        ("above", "1.1000", "1.1005", "1.1007", True),
        ("below", "1.1000", "1.0999", "1.1001", False),  # bid below but ask not: no fire
        ("below", "1.1000", "1.0998", "1.1000", True),  # ask at level
        ("below", "1.1000", "1.0990", "1.0992", True),
    ],
)
def test_trigger_side(direction, level, bid, ask, expected):
    from decimal import Decimal

    alert = {"direction": direction, "price": level}
    assert crossed(alert, Decimal(bid), Decimal(ask)) is expected


@pytest.fixture
async def watcher(tmp_path):
    store = Store(tmp_path / "a.sqlite3")
    store.seed_default_subscription("anda", "01b34d60-1ebe-4729-ad44-daea7f136783")
    rest = ReadOnlyClient(Settings(api_token="fake-test-token", account_id="test-account"))
    http = FakeStreamHTTP([])
    sleeps = []

    async def sleep(seconds):
        sleeps.append(seconds)
        await asyncio.sleep(0)

    w = PriceAlertWatcher(ListenerConfig(), store, rest, http, sleep=sleep)
    yield w
    await w.stop_stream()
    await rest.close()
    store.close()


async def test_alert_fires_once_and_is_marked_triggered(watcher):
    store = watcher.store
    alert = store.add_alert("EUR_USD", "above", "1.1000", note="breakout", bot="narwy")
    watcher.refresh()
    assert watcher.on_price(price("EUR_USD", "1.0990", "1.0992")) == []
    assert watcher.on_price(price("EUR_USD", "1.1001", "1.1003")) == [alert["id"]]
    assert watcher.on_price(price("EUR_USD", "1.1010", "1.1012")) == []
    watcher.refresh()  # even a reload never re-arms it
    assert watcher.on_price(price("EUR_USD", "1.1010", "1.1012")) == []
    (row,) = store.list_alerts("triggered")
    assert row["trigger_bid"] == "1.1001" and row["trigger_time"] == "2026-01-01T10:00:00.5Z"
    (message,) = store.queued_messages()
    assert message["bot"] == "narwy" and message["chat_id"] is None
    assert message["subject"] == ("EUR/USD price alert: bid 1.1001 is at or above 1.1000")
    assert "Alert ID" in message["body"] and "Note: breakout" in message["body"]
    assert message["event_id"] == f"oanda-alert-{alert['id']}"


async def test_alert_without_bot_routes_to_subscribers(watcher):
    store = watcher.store
    store.add_subscription("onda", event_kinds=["price_alert"], instruments=["GBP_USD"])
    store.add_subscription("narwy", event_kinds=["take_profit"])
    store.add_alert("GBP_USD", "below", "1.25")
    watcher.refresh()
    watcher.on_price(price("GBP_USD", "1.2490", "1.2495"))
    assert sorted(m["bot"] for m in store.queued_messages()) == ["anda", "onda"]


async def test_cancelled_alert_never_fires_even_if_cached(watcher):
    store = watcher.store
    alert = store.add_alert("EUR_USD", "above", "1.1")
    watcher.refresh()
    assert store.cancel_alert(alert["id"]) is True
    assert store.cancel_alert(alert["id"]) is False
    assert watcher.on_price(price("EUR_USD", "1.2", "1.2")) == []
    assert store.queued_count() == 0


async def test_expired_alerts_are_closed(watcher):
    store = watcher.store
    alert = store.add_alert("EUR_USD", "above", "1.1", expires_at=datetime.now(UTC) + timedelta(1))
    store.expire_alerts(datetime.now(UTC) + timedelta(2))
    assert store.get_alert(alert["id"])["status"] == "expired"
    assert watcher.refresh() == ()


def test_alert_validation(tmp_path):
    store = Store(tmp_path / "v.sqlite3")
    with pytest.raises(ValueError):
        store.add_alert("EUR_USD", "sideways", "1")
    with pytest.raises(ValueError):
        store.add_alert("EUR_USD", "above", "-1")
    with pytest.raises(ValueError):
        store.add_alert("EUR_USD", "above", "1", expires_at=datetime.now(UTC) - timedelta(1))
    with pytest.raises(ValueError):
        store.add_alert("EUR_USD", "above", "1", chat_id="abc")
    store.close()


async def test_stream_subscription_follows_active_alerts(watcher):
    store = watcher.store
    connected = asyncio.Event()

    def mark():
        connected.set()

    watcher.http.responses = [
        FakeResponse([{"type": "HEARTBEAT"}, mark], hang=True),
        FakeResponse([{"type": "HEARTBEAT"}, mark], hang=True),
    ]
    await watcher.reconcile()
    assert watcher.stream_task is None  # no alerts: no pricing stream at all
    assert store.get_meta("pricing_state") == "idle"

    first = store.add_alert("EUR_USD", "above", "2")
    await watcher.reconcile()
    await asyncio.wait_for(connected.wait(), 1)
    url, params = watcher.http.urls[-1]
    assert url.endswith("/v3/accounts/test-account/pricing/stream")
    assert params["instruments"] == "EUR_USD"
    assert url.startswith("https://stream-fxpractice.oanda.com/")

    await watcher.reconcile()  # nothing changed: same stream kept
    assert len(watcher.http.urls) == 1

    connected.clear()
    store.add_alert("USD_JPY", "below", "100")
    await watcher.reconcile()
    await asyncio.wait_for(connected.wait(), 1)
    assert watcher.http.urls[-1][1]["instruments"] == "EUR_USD,USD_JPY"

    store.cancel_alert(first["id"])
    store.cancel_alert(first["id"] + 1)
    await watcher.reconcile()
    assert watcher.stream_task is None and len(watcher.http.urls) == 2


async def test_price_stream_drives_one_shot(watcher):
    store = watcher.store
    store.add_alert("EUR_USD", "below", "1.05")
    watcher.http.responses = [
        FakeResponse(
            [
                {"type": "HEARTBEAT"},
                price("EUR_USD", "1.06", "1.0601"),
                price("EUR_USD", "1.0499", "1.0500"),
                price("EUR_USD", "1.0400", "1.0401"),
            ]
        )
    ]
    watcher.refresh()
    with pytest.raises(Exception, match="stream ended"):
        await watcher.connect_once(("EUR_USD",))
    assert store.queued_count() == 1
    assert store.get_meta("last_pricing_heartbeat_at")


async def test_alert_mcp_tools(broker, tmp_path):
    app = create_server(broker.service.client.settings, store_path=tmp_path / "t.sqlite3")

    async def call(name, args=None):
        return json.loads((await app.call_tool(name, args or {}))[0].text)

    created = await call(
        "set_price_alert",
        {"instrument": "EU", "direction": "above", "price": "1.0995", "note": "test"},
    )
    assert created["alert"]["instrument"] == "EUR_USD"
    assert created["current"] == {"bid": "1.09990", "ask": "1.10000"}
    assert created["already_met"] is True  # bid 1.09990 >= 1.0995
    assert "bid is at or above" in created["trigger_rule"]
    listed = await call("list_price_alerts")
    assert [a["id"] for a in listed["alerts"]] == [created["alert"]["id"]]
    cancelled = await call("cancel_price_alert", {"alert_id": created["alert"]["id"]})
    assert cancelled["cancelled"] is True
    assert (await call("list_price_alerts"))["alerts"] == []
    assert len((await call("list_price_alerts", {"status": "all"}))["alerts"]) == 1
    with pytest.raises(Exception, match="Unknown"):
        await app.call_tool(
            "set_price_alert", {"instrument": "NOPE", "direction": "above", "price": "1"}
        )
    assert not broker.posted
