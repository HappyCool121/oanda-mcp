"""Offline tests for OANDA_AUTONOMY approval levels, live-state classifier, and action journal."""

import json
import stat
from datetime import timedelta
from decimal import Decimal

import httpx
import pytest
import respx

from oanda_mcp.client import OANDAClient
from oanda_mcp.config import Settings
from oanda_mcp.models import OrderIntent
from oanda_mcp.safety import SafetyError
from oanda_mcp.server import create_server
from oanda_mcp.service import TradingService

from .conftest import ACCOUNT, BASE


def _make_service(broker, tmp_path, **overrides):
    defaults = {
        "api_token": "fake-test-token",
        "account_id": "test-account",
        "autonomy": "protective",
        "action_journal_path": str(tmp_path / "journal.jsonl"),
    }
    defaults.update(overrides)
    service = TradingService(OANDAClient(Settings(**defaults)))
    service.orders.clock = lambda: broker.now
    return service


def _mock_trades(instrument: str, trades: list[dict]):
    long_ids, short_ids = [], []
    long_units, short_units = Decimal(0), Decimal(0)
    for t in trades:
        u = Decimal(t["currentUnits"])
        if u > 0:
            long_ids.append(t["id"])
            long_units += u
        else:
            short_ids.append(t["id"])
            short_units += u
        respx.get(BASE + ACCOUNT + f"/trades/{t['id']}").mock(
            side_effect=lambda _, trade=t: httpx.Response(200, json={"trade": trade})
        )
    pos = {
        "long": {"units": str(long_units), "tradeIDs": long_ids},
        "short": {"units": str(short_units), "tradeIDs": short_ids},
    }
    respx.get(BASE + ACCOUNT + f"/positions/{instrument}").mock(
        side_effect=lambda _: httpx.Response(200, json={"position": pos})
    )


# ------------------------------------------------------------------ Config validation


def test_autonomy_defaults_off_and_rejects_invalid_values(monkeypatch):
    settings = Settings.from_env()
    assert settings.autonomy == "off"

    monkeypatch.setenv("OANDA_AUTONOMY", "protective")
    assert Settings.from_env().autonomy == "protective"

    for bad in ("full", "auto", "true", "1", "", "risk"):
        monkeypatch.setenv("OANDA_AUTONOMY", bad)
        with pytest.raises(ValueError):
            Settings.from_env()


# ------------------------------------------------------------------ OANDA_AUTONOMY=off (v2 parity)


async def test_autonomy_off_matches_v2_and_rejects_explicit_autonomous_flag(broker, tmp_path):
    service = _make_service(broker, tmp_path, autonomy="off")
    try:
        _mock_trades(
            "EUR_USD",
            [
                {
                    "id": "10",
                    "state": "OPEN",
                    "instrument": "EUR_USD",
                    "currentUnits": "1000",
                    "price": "1.09500",
                    "stopLossOrder": {"id": "11", "price": "1.09000", "timeInForce": "GTC"},
                }
            ],
        )
        route = respx.put(BASE + ACCOUNT + "/trades/10/orders").respond(
            200, json={"stopLossOrderTransaction": {"id": "12"}}
        )
        # Direct call without reason works just like v2 when OANDA_AUTONOMY=off.
        result = await service.modify_position("EUR_USD", stop_loss=Decimal("1.09200"))
        assert result["updated_trades"][0]["exits"] == {"stopLoss": "updated"}
        assert route.call_count == 1
        assert not (tmp_path / "journal.jsonl").exists()

        # Explicit autonomous=True is refused when OANDA_AUTONOMY=off.
        with pytest.raises(SafetyError, match="OANDA_AUTONOMY=off"):
            await service.modify_position(
                "EUR_USD",
                stop_loss=Decimal("1.09300"),
                reason="tighten",
                autonomous=True,
            )
        assert route.call_count == 1
    finally:
        await service.client.close()


# ------------------------------------------------------------------ Protective modify_position


@pytest.mark.parametrize(
    ("units", "old_sl", "new_sl", "should_pass"),
    [
        # Long: strictly higher SL is protective; equal or lower is risk-increasing.
        ("1000", "1.09000", "1.09500", True),
        ("1000", "1.09000", "1.09000", False),
        ("1000", "1.09000", "1.08500", False),
        # Short: strictly lower SL (toward ask 1.10000) is protective; equal/higher is not.
        ("-1000", "1.11000", "1.10500", True),
        ("-1000", "1.11000", "1.11000", False),
        ("-1000", "1.11000", "1.11500", False),
    ],
)
async def test_classifier_fixed_stop_tighten_vs_widen_long_and_short(
    broker, tmp_path, units, old_sl, new_sl, should_pass
):
    service = _make_service(broker, tmp_path, bot_name="onda")
    try:
        _mock_trades(
            "EUR_USD",
            [
                {
                    "id": "10",
                    "state": "OPEN",
                    "instrument": "EUR_USD",
                    "currentUnits": units,
                    "price": "1.10000",
                    "stopLossOrder": {"id": "11", "price": old_sl, "timeInForce": "GTC"},
                }
            ],
        )
        route = respx.put(BASE + ACCOUNT + "/trades/10/orders").respond(
            200, json={"stopLossOrderTransaction": {"id": "12"}}
        )
        if should_pass:
            res = await service.modify_position(
                "EUR_USD", stop_loss=Decimal(new_sl), reason="Lock in profit"
            )
            assert res["autonomy"]["executed_autonomously"] is True
            assert res["autonomy"]["classification"] == "protective"
            assert route.call_count == 1
        else:
            with pytest.raises(SafetyError, match="requires owner approval"):
                await service.modify_position(
                    "EUR_USD", stop_loss=Decimal(new_sl), reason="Move stop"
                )
            assert route.call_count == 0
    finally:
        await service.client.close()


async def test_classifier_add_missing_stop_and_trailing_stop_tighten_vs_loosen(broker, tmp_path):
    service = _make_service(broker, tmp_path, bot_name="onda")
    try:
        # 1. Adding missing fixed stop on an unprotected trade -> protective.
        trade = {
            "id": "10",
            "state": "OPEN",
            "instrument": "EUR_USD",
            "currentUnits": "1000",
            "price": "1.09500",
        }
        _mock_trades("EUR_USD", [trade])
        route = respx.put(BASE + ACCOUNT + "/trades/10/orders").respond(
            200, json={"stopLossOrderTransaction": {"id": "12"}}
        )
        res = await service.modify_position(
            "EUR_USD", stop_loss=Decimal("1.09200"), reason="Add missing stop"
        )
        assert res["autonomy"]["executed_autonomously"] is True
        assert route.call_count == 1

        # 2. Adding trailing stop -> protective.
        trade["stopLossOrder"] = {"id": "12", "price": "1.09200", "timeInForce": "GTC"}
        route.respond(200, json={"trailingStopLossOrderTransaction": {"id": "13"}})
        res2 = await service.modify_position(
            "EUR_USD", trailing_stop_pips=Decimal("20"), reason="Attach trailing stop"
        )
        assert res2["autonomy"]["executed_autonomously"] is True

        # 3. Tightening trailing stop (20 -> 12 pips) -> protective.
        trade["trailingStopLossOrder"] = {
            "id": "13",
            "distance": "0.00200",
            "trailingStopValue": "1.09790",
            "timeInForce": "GTC",
        }
        route.respond(200, json={"trailingStopLossOrderTransaction": {"id": "14"}})
        res3 = await service.modify_position(
            "EUR_USD", trailing_stop_pips=Decimal("12"), reason="Tighten trail"
        )
        assert res3["autonomy"]["executed_autonomously"] is True

        # 4. Loosening trailing stop (20 -> 25 pips) -> refused.
        with pytest.raises(SafetyError, match="requires owner approval"):
            await service.modify_position(
                "EUR_USD", trailing_stop_pips=Decimal("25"), reason="Give more room"
            )

        # 5. Unchanged trailing stop (20 -> 20 pips) -> refused (not strictly tightening).
        with pytest.raises(SafetyError, match="requires owner approval"):
            await service.modify_position(
                "EUR_USD", trailing_stop_pips=Decimal("20"), reason="Same distance"
            )

        # 6. Removing trailing stop -> refused (risk-increasing).
        with pytest.raises(SafetyError, match="requires owner approval"):
            await service.modify_position("EUR_USD", remove_trailing_stop=True, reason="Drop trail")
    finally:
        await service.client.close()


async def test_classifier_fails_closed_on_take_profit_and_mixed_effects(broker, tmp_path):
    service = _make_service(broker, tmp_path, bot_name="anda")
    try:
        _mock_trades(
            "EUR_USD",
            [
                {
                    "id": "10",
                    "state": "OPEN",
                    "instrument": "EUR_USD",
                    "currentUnits": "1000",
                    "price": "1.09500",
                    "stopLossOrder": {"id": "11", "price": "1.09000", "timeInForce": "GTC"},
                    "takeProfitOrder": {"id": "12", "price": "1.11000", "timeInForce": "GTC"},
                }
            ],
        )
        route = respx.put(BASE + ACCOUNT + "/trades/10/orders").respond(
            200, json={"takeProfitOrderTransaction": {"id": "13"}}
        )
        # TP-only change -> not in protective allowlist -> refused.
        with pytest.raises(SafetyError, match="requires owner approval"):
            await service.modify_position(
                "EUR_USD", take_profit=Decimal("1.11500"), reason="Move TP"
            )
        # Mixed protective SL tighten + TP change -> refused (mixed effects fail closed).
        with pytest.raises(SafetyError, match="requires owner approval"):
            await service.modify_position(
                "EUR_USD",
                stop_loss=Decimal("1.09400"),
                take_profit=Decimal("1.11500"),
                reason="Tighten SL and move TP",
            )
        assert route.call_count == 0
    finally:
        await service.client.close()


async def test_classifier_fails_closed_on_mixed_multi_trade_effects(broker, tmp_path):
    service = _make_service(broker, tmp_path, bot_name="onda")
    try:
        # Trade 10 has SL 1.085 (tightening to 1.090), Trade 11 has SL 1.095 (widening to 1.090!).
        _mock_trades(
            "EUR_USD",
            [
                {
                    "id": "10",
                    "state": "OPEN",
                    "instrument": "EUR_USD",
                    "currentUnits": "1000",
                    "price": "1.09000",
                    "stopLossOrder": {"id": "20", "price": "1.08500", "timeInForce": "GTC"},
                },
                {
                    "id": "11",
                    "state": "OPEN",
                    "instrument": "EUR_USD",
                    "currentUnits": "1000",
                    "price": "1.09600",
                    "stopLossOrder": {"id": "21", "price": "1.09500", "timeInForce": "GTC"},
                },
            ],
        )
        r10 = respx.put(BASE + ACCOUNT + "/trades/10/orders").respond(200, json={})
        r11 = respx.put(BASE + ACCOUNT + "/trades/11/orders").respond(200, json={})
        with pytest.raises(SafetyError, match="requires owner approval"):
            await service.modify_position(
                "EUR_USD", stop_loss=Decimal("1.09000"), reason="Set uniform SL"
            )
        assert r10.call_count == 0 and r11.call_count == 0
    finally:
        await service.client.close()


async def test_classifier_fails_closed_on_stale_quote_or_malformed_existing_stop(broker, tmp_path):
    service = _make_service(broker, tmp_path)
    try:
        # Stale quote refuses before any write.
        broker.timestamp = (broker.now - timedelta(seconds=120)).isoformat()
        _mock_trades(
            "EUR_USD",
            [
                {
                    "id": "10",
                    "state": "OPEN",
                    "instrument": "EUR_USD",
                    "currentUnits": "1000",
                    "price": "1.09500",
                    "stopLossOrder": {"id": "11", "price": "1.09000", "timeInForce": "GTC"},
                }
            ],
        )
        with pytest.raises(SafetyError, match="Stale"):
            await service.modify_position("EUR_USD", stop_loss=Decimal("1.09400"), reason="Tighten")

        # Fresh quote but existing stop lacks price (ambiguous/unknown) -> fails closed.
        broker.timestamp = broker.now.isoformat()
        _mock_trades(
            "EUR_USD",
            [
                {
                    "id": "10",
                    "state": "OPEN",
                    "instrument": "EUR_USD",
                    "currentUnits": "1000",
                    "price": "1.09500",
                    "stopLossOrder": {"id": "11", "timeInForce": "GTC"},
                }
            ],
        )
        with pytest.raises(SafetyError, match="requires owner approval"):
            await service.modify_position("EUR_USD", stop_loss=Decimal("1.09400"), reason="Tighten")
    finally:
        await service.client.close()


# ------------------------------------------------------------------ Protective close & cancel


async def test_autonomous_partial_and_full_close_requires_reason_and_journals(broker, tmp_path):
    service = _make_service(broker, tmp_path, bot_name="narwy")
    try:
        respx.get(BASE + ACCOUNT + "/positions/EUR_USD").respond(
            200,
            json={
                "position": {"long": {"units": "1000", "tradeIDs": ["10"]}, "short": {"units": "0"}}
            },
        )
        route = respx.put(BASE + ACCOUNT + "/positions/EUR_USD/close").respond(
            200,
            json={
                "longOrderCreateTransaction": {"id": "50"},
                "longOrderFillTransaction": {
                    "id": "51",
                    "orderID": "50",
                    "units": "-500",
                    "type": "ORDER_FILL",
                },
            },
        )
        # Missing/blank reason is refused before writing.
        with pytest.raises(SafetyError, match="non-empty reason"):
            await service.close_position("EUR_USD", "long", "50%")
        with pytest.raises(SafetyError, match="non-empty reason"):
            await service.close_position("EUR_USD", "long", "50%", reason="   ")
        assert route.call_count == 0

        # With reason: executes autonomously and journals.
        result = await service.close_position(
            "EUR_USD", "long", "50%", reason="Take half off at resistance"
        )
        assert result["status"] == "filled"
        assert result["autonomy"]["executed_autonomously"] is True
        assert result["autonomy"]["classification"] == "protective"

        journal = await service.get_action_journal()
        assert journal["count"] == 1
        entry = journal["entries"][0]
        assert entry["bot"] == "narwy"
        assert entry["tool"] == "close_position"
        assert entry["instrument"] == "EUR_USD"
        assert entry["reason"] == "Take half off at resistance"
        assert "51" in entry["transaction_ids"]
    finally:
        await service.client.close()


@pytest.mark.parametrize(
    ("order_type", "state", "allowed"),
    [
        ("LIMIT", "PENDING", True),
        ("STOP", "PENDING", True),
        ("MARKET_IF_TOUCHED", "PENDING", True),
        ("STOP_LOSS", "PENDING", False),
        ("TAKE_PROFIT", "PENDING", False),
        ("TRAILING_STOP_LOSS", "PENDING", False),
        ("GUARANTEED_STOP_LOSS", "PENDING", False),
        ("WEIRD_FUTURE_TYPE", "PENDING", False),
        ("LIMIT", "FILLED", False),
    ],
)
async def test_classifier_cancel_order_only_allows_pending_entry_orders(
    broker, tmp_path, order_type, state, allowed
):
    service = _make_service(broker, tmp_path, bot_name="onda")
    try:
        respx.get(BASE + ACCOUNT + "/orders/42").respond(
            200,
            json={
                "order": {
                    "id": "42",
                    "type": order_type,
                    "state": state,
                    "instrument": "EUR_USD",
                    "units": "1000",
                    "price": "1.08000",
                }
            },
        )
        route = respx.put(BASE + ACCOUNT + "/orders/42/cancel").respond(
            200, json={"orderCancelTransaction": {"id": "43"}}
        )
        if allowed:
            res = await service.cancel_order("42", reason="Setup invalidated")
            assert res["autonomy"]["executed_autonomously"] is True
            assert route.call_count == 1
        else:
            with pytest.raises(SafetyError, match="requires owner approval"):
                await service.cancel_order("42", reason="Cancel order")
            assert route.call_count == 0
    finally:
        await service.client.close()


async def test_cancel_all_refuses_autonomously_if_any_protective_order_present(broker, tmp_path):
    service = _make_service(broker, tmp_path, bot_name="onda")
    try:
        # Mix of entry order and protective STOP_LOSS order -> MUST refuse before cancelling ANY!
        broker.pending = [
            {
                "id": "1",
                "instrument": "EUR_USD",
                "type": "LIMIT",
                "state": "PENDING",
                "units": "1000",
                "price": "1.08000",
            },
            {
                "id": "2",
                "type": "STOP_LOSS",
                "state": "PENDING",
                "tradeID": "10",
                "price": "1.07000",
            },
        ]
        respx.get(BASE + ACCOUNT + "/trades/10").respond(
            200,
            json={"trade": {"id": "10", "instrument": "EUR_USD", "currentUnits": "1000"}},
        )
        r1 = respx.put(BASE + ACCOUNT + "/orders/1/cancel").respond(
            200, json={"orderCancelTransaction": {"id": "100"}}
        )
        r2 = respx.put(BASE + ACCOUNT + "/orders/2/cancel").respond(
            200, json={"orderCancelTransaction": {"id": "101"}}
        )
        with pytest.raises(SafetyError, match="requires owner approval"):
            await service.cancel_order(all_orders=True, instrument="EUR_USD", reason="Flatten")
        assert r1.call_count == 0 and r2.call_count == 0

        # When only pending entry orders exist: executes autonomously!
        broker.pending = [broker.pending[0]]
        res = await service.cancel_order(all_orders=True, instrument="EUR_USD", reason="No setups")
        assert res["autonomy"]["executed_autonomously"] is True
        assert r1.call_count == 1
    finally:
        await service.client.close()


# ------------------------------------------------------------------ Risk-increasing approval flow


async def test_risk_increasing_mutations_still_work_via_prepare_only_and_confirmation_token(
    broker, tmp_path
):
    service = _make_service(broker, tmp_path, bot_name="onda")
    try:
        _mock_trades(
            "EUR_USD",
            [
                {
                    "id": "10",
                    "state": "OPEN",
                    "instrument": "EUR_USD",
                    "currentUnits": "1000",
                    "price": "1.09500",
                    "stopLossOrder": {"id": "11", "price": "1.09000", "timeInForce": "GTC"},
                }
            ],
        )
        route = respx.put(BASE + ACCOUNT + "/trades/10/orders").respond(
            200, json={"stopLossOrderTransaction": {"id": "15"}}
        )
        # Step 1: Widening without token is refused.
        with pytest.raises(SafetyError, match="requires owner approval"):
            await service.modify_position(
                "EUR_USD", stop_loss=Decimal("1.08500"), reason="Widen stop"
            )
        assert route.call_count == 0

        # Step 2: prepare_only=True generates single-use confirmation_token without writing.
        prep = await service.modify_position(
            "EUR_USD", stop_loss=Decimal("1.08500"), prepare_only=True
        )
        assert prep["status"] == "awaiting confirmation"
        assert prep["classification"] == "risk_increasing"
        assert prep["confirmation_token"]
        assert route.call_count == 0

        # Wrong parameters with that token are refused.
        with pytest.raises(SafetyError, match="does not match"):
            await service.modify_position(
                "EUR_USD",
                stop_loss=Decimal("1.08000"),
                confirmation_token=prep["confirmation_token"],
            )

        # Fresh token + exact parameters succeeds (owner-approved, NOT autonomous).
        prep2 = await service.modify_position(
            "EUR_USD", stop_loss=Decimal("1.08500"), prepare_only=True
        )
        res = await service.modify_position(
            "EUR_USD",
            stop_loss=Decimal("1.08500"),
            confirmation_token=prep2["confirmation_token"],
        )
        assert res["updated_trades"][0]["exits"] == {"stopLoss": "updated"}
        assert route.call_count == 1
        # Token cannot be reused.
        with pytest.raises(SafetyError, match="already used|Invalid"):
            await service.modify_position(
                "EUR_USD",
                stop_loss=Decimal("1.08500"),
                confirmation_token=prep2["confirmation_token"],
            )

        # New entries ALWAYS require prepare -> place token even under OANDA_AUTONOMY=protective.
        prepared = await service.orders.prepare(
            OrderIntent(
                instrument="EUR_USD",
                direction="buy",
                order_type="market",
                stop_loss={"kind": "distance", "value": "0.001"},
                size={"kind": "units", "units": "1000"},
            )
        )
        assert prepared["confirmation_token"] and not broker.posted
    finally:
        await service.client.close()


# ------------------------------------------------------------------ Action journal & filtering


async def test_action_journal_permissions_bot_precedence_and_filtering(broker, tmp_path):
    journal_path = tmp_path / "subdir" / "action-journal.jsonl"

    # Case 1: OANDA_BOT_NAME unset -> explicit bot arg used, else "unknown".
    service_shared = _make_service(broker, tmp_path, action_journal_path=str(journal_path))
    # Case 2: OANDA_BOT_NAME set -> env var wins over explicit bot arg!
    service_pinned = _make_service(
        broker, tmp_path, bot_name="Gemma", action_journal_path=str(journal_path)
    )
    try:
        _mock_trades(
            "EUR_USD",
            [
                {
                    "id": "10",
                    "state": "OPEN",
                    "instrument": "EUR_USD",
                    "currentUnits": "1000",
                    "price": "1.09500",
                    "stopLossOrder": {"id": "11", "price": "1.09000", "timeInForce": "GTC"},
                }
            ],
        )
        respx.put(BASE + ACCOUNT + "/trades/10/orders").respond(
            200, json={"stopLossOrderTransaction": {"id": "31"}}
        )
        await service_shared.modify_position(
            "EUR_USD", stop_loss=Decimal("1.09100"), reason="Shared bot tighten", bot="onda"
        )
        await service_shared.modify_position(
            "EUR_USD", stop_loss=Decimal("1.09200"), reason="Anonymous tighten"
        )
        await service_pinned.modify_position(
            "EUR_USD",
            stop_loss=Decimal("1.09300"),
            reason="Env var wins",
            bot="spoofed-bot",
        )

        # File permissions must be strictly 0600 and no secrets stored.
        mode = stat.S_IMODE(journal_path.stat().st_mode)
        assert mode == 0o600
        raw_text = journal_path.read_text()
        assert "fake-test-token" not in raw_text
        assert "test-account" not in raw_text

        all_entries = await service_shared.get_action_journal()
        assert all_entries["count"] == 3
        # Newest first: Gemma, unknown, onda.
        assert [e["bot"] for e in all_entries["entries"]] == ["Gemma", "unknown", "onda"]

        # Filter by bot, instrument, tool, and limit.
        only_gemma = await service_shared.get_action_journal(bot="Gemma")
        assert only_gemma["count"] == 1
        assert only_gemma["entries"][0]["reason"] == "Env var wins"
        assert only_gemma["entries"][0]["before"][0]["stop_loss"] == "1.09000"
        assert only_gemma["entries"][0]["after"][0]["stop_loss"] == "1.09300"

        by_tool = await service_shared.get_action_journal(tool="close_position")
        assert by_tool["count"] == 0

        limited = await service_shared.get_action_journal(limit=2)
        assert limited["count"] == 2
        assert limited["total_matched"] == 3
        assert limited["truncated"] is True

        # MCP tool get_action_journal works cleanly.
        app = create_server(service_shared.client.settings)
        try:
            raw = await app.call_tool("get_action_journal", {"bot": "onda", "limit": 10})
            parsed = json.loads(raw[0].text)
            assert parsed["count"] == 1
            assert parsed["entries"][0]["bot"] == "onda"
        finally:
            async with app.settings.lifespan(app):
                pass
    finally:
        await service_shared.client.close()
        await service_pinned.client.close()


# ------------------------------------------------------------------ Safety review regressions


async def test_classifier_blocks_trailing_stop_pullback_widening_long_and_short(broker, tmp_path):
    """P1-1: Replacing a trailing stop with a smaller distance on a pullback can reset
    the active trigger wider than trailingStopValue. Must classify risk_increasing."""
    service = _make_service(broker, tmp_path, bot_name="onda")
    try:
        # LONG pullback: rallied to 1.10500 (20-pip trail locked trailingStopValue=1.10300),
        # pulled back to bid=1.10320. A 15-pip replacement resets trigger to 1.10170 (< 1.10300!).
        broker.bid = "1.10320"
        broker.ask = "1.10330"
        _mock_trades(
            "EUR_USD",
            [
                {
                    "id": "10",
                    "state": "OPEN",
                    "instrument": "EUR_USD",
                    "currentUnits": "1000",
                    "price": "1.10000",
                    "trailingStopLossOrder": {
                        "id": "20",
                        "distance": "0.00200",
                        "trailingStopValue": "1.10300",
                        "timeInForce": "GTC",
                    },
                }
            ],
        )
        route_long = respx.put(BASE + ACCOUNT + "/trades/10/orders").respond(200, json={})
        with pytest.raises(SafetyError, match="widen active trigger.*requires owner approval"):
            await service.modify_position(
                "EUR_USD", trailing_stop_pips=Decimal("15"), reason="Tighten trail on pullback"
            )
        assert route_long.call_count == 0

        # Missing trailingStopValue must also fail closed (unknown -> requires owner approval).
        _mock_trades(
            "EUR_USD",
            [
                {
                    "id": "10",
                    "state": "OPEN",
                    "instrument": "EUR_USD",
                    "currentUnits": "1000",
                    "price": "1.10000",
                    "trailingStopLossOrder": {
                        "id": "20",
                        "distance": "0.00200",
                        "timeInForce": "GTC",
                    },
                }
            ],
        )
        with pytest.raises(SafetyError, match="trailingStopValue.*requires owner approval"):
            await service.modify_position(
                "EUR_USD", trailing_stop_pips=Decimal("10"), reason="Tighten without trigger"
            )
        assert route_long.call_count == 0

        # SHORT pullback: fell to 1.09500 (20-pip trail locked trailingStopValue=1.09700),
        # bounced to ask=1.09680. A 15-pip replacement resets trigger to 1.09830 (> 1.09700!).
        broker.bid = "1.09670"
        broker.ask = "1.09680"
        _mock_trades(
            "EUR_USD",
            [
                {
                    "id": "11",
                    "state": "OPEN",
                    "instrument": "EUR_USD",
                    "currentUnits": "-1000",
                    "price": "1.10000",
                    "trailingStopLossOrder": {
                        "id": "21",
                        "distance": "0.00200",
                        "trailingStopValue": "1.09700",
                        "timeInForce": "GTC",
                    },
                }
            ],
        )
        route_short = respx.put(BASE + ACCOUNT + "/trades/11/orders").respond(200, json={})
        with pytest.raises(SafetyError, match="widen active trigger.*requires owner approval"):
            await service.modify_position(
                "EUR_USD", trailing_stop_pips=Decimal("15"), reason="Tighten short trail"
            )
        assert route_short.call_count == 0

        # SHORT genuine tightening: ask=1.09500, old=1.09700, 12-pip trail -> 1.09620 <= 1.09700.
        broker.bid = "1.09490"
        broker.ask = "1.09500"
        route_short.respond(200, json={"trailingStopLossOrderTransaction": {"id": "22"}})
        ok = await service.modify_position(
            "EUR_USD", trailing_stop_pips=Decimal("12"), reason="Lock profit on short"
        )
        assert ok["autonomy"]["executed_autonomously"] is True
        assert route_short.call_count == 1
    finally:
        await service.client.close()


async def test_autonomous_partial_error_and_unknown_mutation_are_journaled(broker, tmp_path):
    """P2-1: Partial failures and ambiguous timeouts (UnknownMutation) during autonomous
    broker writes must still append an audit record to the action journal before re-raising."""
    from oanda_mcp.client import BrokerError, UnknownMutation

    service = _make_service(broker, tmp_path, bot_name="onda")
    try:
        # 1. Partial failure on multi-trade modify_position: trade 10 succeeds, trade 11 fails 500.
        _mock_trades(
            "EUR_USD",
            [
                {
                    "id": "10",
                    "state": "OPEN",
                    "instrument": "EUR_USD",
                    "currentUnits": "1000",
                    "price": "1.09500",
                    "stopLossOrder": {"id": "20", "price": "1.08500", "timeInForce": "GTC"},
                },
                {
                    "id": "11",
                    "state": "OPEN",
                    "instrument": "EUR_USD",
                    "currentUnits": "1000",
                    "price": "1.09500",
                    "stopLossOrder": {"id": "21", "price": "1.08600", "timeInForce": "GTC"},
                },
            ],
        )
        respx.put(BASE + ACCOUNT + "/trades/10/orders").respond(
            200, json={"stopLossOrderTransaction": {"id": "301"}}
        )
        respx.put(BASE + ACCOUNT + "/trades/11/orders").respond(
            400, json={"errorMessage": "rejected"}
        )
        with pytest.raises(BrokerError, match="processed trade IDs: \\['10'\\]"):
            await service.modify_position(
                "EUR_USD", stop_loss=Decimal("1.09000"), reason="Tighten both"
            )
        entries = (await service.get_action_journal())["entries"]
        assert len(entries) == 1
        assert entries[0]["tool"] == "modify_position"
        assert entries[0]["status"] == "partial_error"
        assert entries[0]["transaction_ids"] == ["301"]
        assert "11" in entries[0]["error"]

        # 2. UnknownMutation (timeout) on autonomous close_position journals unknown_mutation.
        respx.get(BASE + ACCOUNT + "/positions/EUR_USD").respond(
            200,
            json={
                "position": {"long": {"units": "1000", "tradeIDs": ["10"]}, "short": {"units": "0"}}
            },
        )
        respx.put(BASE + ACCOUNT + "/positions/EUR_USD/close").mock(
            side_effect=httpx.ReadTimeout("timed out")
        )
        with pytest.raises(UnknownMutation):
            await service.close_position("EUR_USD", "long", "50%", reason="Reduce risk")
        entries = (await service.get_action_journal())["entries"]
        assert len(entries) == 2
        assert entries[0]["tool"] == "close_position"
        assert entries[0]["status"] == "unknown_mutation"
        assert "UnknownMutation" in entries[0]["error"]

        # 3. Partial failure on autonomous cancel_order(all_orders=True) records first cancel tx.
        broker.pending = [
            {
                "id": "51",
                "instrument": "EUR_USD",
                "type": "LIMIT",
                "state": "PENDING",
                "units": "1000",
                "price": "1.08000",
            },
            {
                "id": "52",
                "instrument": "EUR_USD",
                "type": "LIMIT",
                "state": "PENDING",
                "units": "1000",
                "price": "1.07500",
            },
        ]
        respx.put(BASE + ACCOUNT + "/orders/51/cancel").respond(
            200, json={"orderCancelTransaction": {"id": "401"}}
        )
        respx.put(BASE + ACCOUNT + "/orders/52/cancel").mock(
            side_effect=httpx.ReadTimeout("timed out")
        )
        with pytest.raises(BrokerError, match="previously processed IDs: \\['51'\\]"):
            await service.cancel_order(
                all_orders=True, instrument="EUR_USD", reason="Cancel stale entries"
            )
        entries = (await service.get_action_journal())["entries"]
        assert len(entries) == 3
        assert entries[0]["tool"] == "cancel_order"
        assert entries[0]["status"] == "unknown_mutation"
        assert entries[0]["transaction_ids"] == ["401"]
    finally:
        await service.client.close()


async def test_kill_switch_blocks_all_autonomous_protective_mutations(
    broker, tmp_path, monkeypatch
):
    """P3-3: OANDA_TRADING_DISABLED=1 must block every autonomous mutation even under
    OANDA_AUTONOMY=protective with a valid protective reason."""
    monkeypatch.setenv("OANDA_TRADING_DISABLED", "1")
    service = _make_service(broker, tmp_path, bot_name="onda", autonomy="protective")
    try:
        with pytest.raises(SafetyError, match="OANDA_TRADING_DISABLED"):
            await service.modify_position(
                "EUR_USD", stop_loss=Decimal("1.09500"), reason="Tighten stop"
            )
        with pytest.raises(SafetyError, match="OANDA_TRADING_DISABLED"):
            await service.close_position("EUR_USD", "long", "50%", reason="Partial close")
        with pytest.raises(SafetyError, match="OANDA_TRADING_DISABLED"):
            await service.cancel_order("42", reason="Cancel pending entry")
        assert not respx.calls
        assert not (tmp_path / "journal.jsonl").exists()
    finally:
        await service.client.close()


def test_action_journal_large_entry_writes_intact_under_flock(tmp_path):
    """P3-4: Entries larger than 4096 bytes write completely and parse cleanly under flock."""
    from datetime import UTC, datetime

    from oanda_mcp.autonomy import ActionJournal, ClassificationResult

    path = tmp_path / "large.jsonl"
    journal = ActionJournal(path)
    big_before = [{"trade_id": str(i), "stop_loss": "1.08000", "pad": "x" * 100} for i in range(60)]
    cls = ClassificationResult(
        classification="protective",
        reasons=tuple(f"trade {i}: tighten stop" for i in range(60)),
        before=big_before,
        after=big_before,
    )
    journal.append(
        timestamp=datetime(2026, 1, 1, tzinfo=UTC),
        bot="onda",
        tool="modify_position",
        reason="Batch tighten",
        instrument="EUR_USD",
        target_ids=[str(i) for i in range(60)],
        classification=cls,
        transaction_ids=[str(1000 + i) for i in range(60)],
        status="updated",
    )
    assert path.stat().st_size > 8192
    read_back = journal.read(limit=10)
    assert read_back["count"] == 1
    assert len(read_back["entries"][0]["target_ids"]) == 60


async def test_journal_oserror_on_error_path_never_masks_broker_or_unknown_mutation(
    broker, tmp_path, monkeypatch
):
    """If writing the error-path action journal fails with OSError (e.g. disk full),
    the original BrokerError / UnknownMutation and reconciliation details still propagate."""
    from oanda_mcp.client import BrokerError, UnknownMutation

    service = _make_service(broker, tmp_path, bot_name="onda")

    def boom(**_kwargs):
        raise OSError("No space left on device")

    monkeypatch.setattr(service.journal, "append", boom)
    try:
        # 1. modify_position BrokerError still propagates with processed trade IDs.
        _mock_trades(
            "EUR_USD",
            [
                {
                    "id": "10",
                    "state": "OPEN",
                    "instrument": "EUR_USD",
                    "currentUnits": "1000",
                    "price": "1.09500",
                    "stopLossOrder": {"id": "20", "price": "1.08500", "timeInForce": "GTC"},
                }
            ],
        )
        respx.put(BASE + ACCOUNT + "/trades/10/orders").respond(
            400, json={"errorMessage": "rejected"}
        )
        with pytest.raises(BrokerError, match="Protective update failed/unknown for 10"):
            await service.modify_position(
                "EUR_USD", stop_loss=Decimal("1.09000"), reason="Tighten stop"
            )

        # 2. close_position UnknownMutation still propagates untouched.
        respx.get(BASE + ACCOUNT + "/positions/EUR_USD").respond(
            200,
            json={
                "position": {"long": {"units": "1000", "tradeIDs": ["10"]}, "short": {"units": "0"}}
            },
        )
        respx.put(BASE + ACCOUNT + "/positions/EUR_USD/close").mock(
            side_effect=httpx.ReadTimeout("timed out")
        )
        with pytest.raises(UnknownMutation, match="Reconcile"):
            await service.close_position("EUR_USD", "long", "50%", reason="Partial close")

        # 3. cancel_order BrokerError still propagates with order ID.
        respx.get(BASE + ACCOUNT + "/orders/77").respond(
            200,
            json={
                "order": {
                    "id": "77",
                    "type": "LIMIT",
                    "state": "PENDING",
                    "instrument": "EUR_USD",
                    "units": "1000",
                    "price": "1.08000",
                }
            },
        )
        respx.put(BASE + ACCOUNT + "/orders/77/cancel").mock(
            side_effect=httpx.ReadTimeout("timed out")
        )
        with pytest.raises(BrokerError, match="Cancel failed/unknown for 77"):
            await service.cancel_order("77", reason="Cancel stale entry")
    finally:
        await service.client.close()
