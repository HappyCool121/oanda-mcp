import json

import pytest

from oanda_mcp.realtime import cli
from oanda_mcp.realtime.store import Store
from oanda_mcp.server import create_server


async def call(app, name, args=None):
    content = await app.call_tool(name, args or {})
    return json.loads(content[0].text)


async def test_subscription_tools_round_trip(broker, tmp_path):
    path = tmp_path / "events.sqlite3"
    app = create_server(broker.service.client.settings, store_path=path)
    listed = await call(app, "list_event_subscriptions")
    assert [sub["bot"] for sub in listed["subscriptions"]] == ["anda"]
    created = await call(
        app,
        "subscribe_events",
        {"bot": "narwy", "event_kinds": ["take_profit"], "instruments": ["EU"]},
    )
    sub = created["subscription"]
    assert sub["instruments"] == ["EUR_USD"] and sub["event_kinds"] == ["take_profit"]
    assert [
        s["bot"]
        for s in (await call(app, "list_event_subscriptions", {"bot": "narwy"}))["subscriptions"]
    ] == ["narwy"]
    removed = await call(app, "unsubscribe_events", {"subscription_id": sub["id"]})
    assert removed["removed"] is True
    # The listener sees the same database.
    store = Store(path)
    assert [s["bot"] for s in store.list_subscriptions()] == ["anda"]
    store.close()
    assert not broker.posted


async def test_subscribe_rejects_bad_input(broker, tmp_path):
    app = create_server(broker.service.client.settings, store_path=tmp_path / "e.sqlite3")
    with pytest.raises(Exception, match="event kinds|Unknown"):
        await app.call_tool("subscribe_events", {"bot": "anda", "event_kinds": ["all"]})
    with pytest.raises(Exception, match="chat_id"):
        await app.call_tool("subscribe_events", {"bot": "anda", "chat_id": "new"})


def test_trading_tools_do_not_create_the_listener_db(broker, tmp_path):
    create_server(broker.service.client.settings, store_path=tmp_path / "never.sqlite3")
    assert not (tmp_path / "never.sqlite3").exists()


@pytest.mark.parametrize("env", [None, "live", ""])
def test_listener_refuses_unless_practice(monkeypatch, env, capsys):
    monkeypatch.setenv("OANDA_API_TOKEN", "fake-test-token")
    monkeypatch.setenv("OANDA_ACCOUNT_ID", "test-account")
    if env is not None:
        monkeypatch.setenv("OANDA_ENV", env)
    with pytest.raises(SystemExit) as exit_info:
        cli.main(["run"])
    assert exit_info.value.code == 2
    err = capsys.readouterr().err
    assert "OANDA_ENV=practice" in err and "fake-test-token" not in err


def test_listener_requires_credentials(monkeypatch):
    monkeypatch.setenv("OANDA_ENV", "practice")
    with pytest.raises(SystemExit) as exit_info:
        cli.main(["run"])
    assert exit_info.value.code == 2
