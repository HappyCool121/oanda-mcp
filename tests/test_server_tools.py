import json
import os
import sys

import anyio
import pytest
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from oanda_mcp.config import Settings
from oanda_mcp.server import create_server

TOOLS = {
    "get_price",
    "get_candles",
    "get_instruments",
    "get_account",
    "get_orders",
    "get_positions",
    "get_risk_snapshot",
    "get_daily_summary",
    "prepare_order",
    "place_order",
    "modify_order",
    "cancel_order",
    "modify_position",
    "close_position",
    "get_transactions",
    "get_trade_history",
    "get_action_journal",
    "subscribe_events",
    "list_event_subscriptions",
    "unsubscribe_events",
    "set_price_alert",
    "list_price_alerts",
    "cancel_price_alert",
    "listener_status",
}


async def test_real_stdio_starts_and_lists_all_tools():
    env = {key: value for key, value in os.environ.items() if not key.startswith("OANDA_")}
    params = StdioServerParameters(command=sys.executable, args=["-m", "oanda_mcp.server"], env=env)
    with anyio.fail_after(30):
        async with stdio_client(params) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                tools = (await session.list_tools()).tools
                assert {tool.name for tool in tools} == TOOLS
                assert len(tools) == len(TOOLS)
                by_name = {tool.name: tool for tool in tools}
                assert by_name["prepare_order"].annotations.readOnlyHint is True
                assert by_name["get_daily_summary"].annotations.readOnlyHint is True
                assert by_name["get_risk_snapshot"].annotations.readOnlyHint is True
                assert by_name["get_action_journal"].annotations.readOnlyHint is True
                assert by_name["place_order"].annotations.destructiveHint is True
                assert "confirmation_token" in by_name["place_order"].inputSchema["required"]
                prep_schema = by_name["prepare_order"].inputSchema
                assert prep_schema["required"] == ["intent"]
                for field in (
                    "reference_price",
                    "max_drift_pips",
                    "max_drift_pct",
                    "approval_item_id",
                    "strategy",
                    "bot",
                ):
                    assert field in prep_schema["properties"]
                mod_pos_schema = by_name["modify_position"].inputSchema
                for field in (
                    "trailing_stop_pips",
                    "remove_trailing_stop",
                    "reason",
                    "bot",
                    "prepare_only",
                    "confirmation_token",
                ):
                    assert field in mod_pos_schema["properties"]
                hist_schema = by_name["get_trade_history"].inputSchema
                for field in ("start", "end", "bot", "strategy"):
                    assert field in hist_schema["properties"]
                hist_desc = by_name["get_trade_history"].description
                assert "closeTime" in hist_desc and "truncated" in hist_desc
                sum_schema = by_name["get_daily_summary"].inputSchema
                for field in ("bot", "strategy"):
                    assert field in sum_schema["properties"]
                sub_desc = by_name["subscribe_events"].description
                assert "MARGIN_CALL_ENTER/EXTEND/EXIT" in sub_desc
                assert "MARKET_ORDER_MARGIN_CLOSEOUT" in sub_desc
                assert "exit_changed" in sub_desc
                assert "unprotected_trade" in sub_desc
                missing = await session.call_tool("place_order", {})
                assert missing.isError is True
                bad = await session.call_tool("place_order", {"confirmation_token": "fake"})
                assert bad.isError is True
                assert "Invalid" in bad.content[0].text


@pytest.mark.parametrize("kind", ["market", "limit", "stop"])
async def test_fastmcp_prepare_and_place_json(broker, intent_data, kind):
    intent_data["order_type"] = kind
    if kind != "market":
        intent_data["entry"] = {
            "kind": "absolute",
            "price": "1.08000" if kind == "limit" else "1.10100",
        }
    app = create_server(broker.service.client.settings)
    try:
        preview_content = await app.call_tool("prepare_order", {"intent": intent_data})
        preview_json = json.loads(preview_content[0].text)
        assert preview_json["preview"]["quantity"] == "1000"
        assert (
            preview_json["preview"]["entry"]
            == {"market": "1.10000", "limit": "1.08000", "stop": "1.10100"}[kind]
        )
        assert "awaiting confirmation" in preview_json["preview_table"]
        assert not broker.posted
        execution_content = await app.call_tool(
            "place_order", {"confirmation_token": preview_json["confirmation_token"]}
        )
        execution = json.loads(execution_content[0].text)
        assert execution["status"] == ("filled" if kind == "market" else "pending")
        assert execution["trade_ids"] == (["102"] if kind == "market" else [])
        assert broker.posted[0] == preview_json["order_request"]
    finally:
        # Explicitly enter/exit lifespan to close its independently constructed HTTP client.
        async with app.settings.lifespan(app):
            pass


async def test_normalized_read_tools(broker):
    broker.pending = [
        {"id": "1", "instrument": "EUR_USD", "type": "LIMIT", "units": "-100", "price": "1.11"}
    ]
    broker.positions = [
        {
            "instrument": "EUR_USD",
            "unrealizedPL": "10",
            "long": {
                "units": "100",
                "averagePrice": "1.09",
                "tradeIDs": ["10"],
                "unrealizedPL": "10",
            },
            "short": {"units": "0"},
        }
    ]
    assert (await broker.service.get_orders("EU"))["orders"][0]["direction"] == "sell"
    assert (await broker.service.get_positions())["positions"][0]["long"]["trade_ids"] == ["10"]
    account = await broker.service.get_account()
    assert account["nav"] == "10000"
    assert account["realized_pl"] == "100"
    assert account["currency"] == "USD"
    instruments = await broker.service.get_instruments("SPX")
    assert instruments["instruments"][0]["trade_units_precision"] == 1


def test_env_config_secrets_and_defaults(monkeypatch):
    monkeypatch.setenv("OANDA_API_TOKEN", "super-secret-test")
    monkeypatch.setenv("INSTRUMENT_ALIASES", '{"E":"EUR_USD"}')
    settings = Settings.from_env()
    assert settings.environment == "practice"
    assert settings.confirmation_ttl_seconds == 300
    assert settings.instrument_aliases == {"E": "EUR_USD"}
    assert "super-secret-test" not in repr(settings)


@pytest.mark.parametrize(
    "name", ["OANDA_ENV", "DEFAULT_UNITS", "MAX_RISK_PER_TRADE", "DEFAULT_GRANULARITY"]
)
def test_invalid_env_rejected(monkeypatch, name):
    monkeypatch.setenv(name, "invalid")
    with pytest.raises(ValueError):
        Settings.from_env()
