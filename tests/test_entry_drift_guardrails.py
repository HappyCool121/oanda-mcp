"""Comprehensive offline tests for percentage-based entry drift guardrails,
decoupled market priceBound, pending-order spot-drift exemption, legacy pip precedence,
and preview confirmation TTL."""

import json
from datetime import timedelta
from decimal import Decimal

import httpx
import pytest
import respx
from pydantic import ValidationError

from oanda_mcp.client import OANDAClient
from oanda_mcp.config import Settings
from oanda_mcp.models import OrderIntent
from oanda_mcp.safety import SafetyError
from oanda_mcp.server import create_server
from oanda_mcp.service import TradingService

from .conftest import ACCOUNT, BASE, spec


def _multi_asset_broker(broker, quotes: dict[str, tuple[str, str]]):
    """Add USD_JPY, SPX500_USD, and NAS100_USD specs + per-instrument live quotes."""
    broker.instruments = [
        spec("EUR_USD"),
        spec(
            "USD_JPY",
            pipLocation=-2,
            displayPrecision=3,
            tradeUnitsPrecision=0,
            minimumTradeSize="1",
            marginRate="0.02",
            minimumTrailingStopDistance="0.050",
            maximumTrailingStopDistance="100.000",
        ),
        spec("SPX500_USD"),
        spec(
            "NAS100_USD",
            pipLocation=0,
            displayPrecision=1,
            tradeUnitsPrecision=1,
            minimumTradeSize="0.1",
            marginRate="0.05",
            minimumTrailingStopDistance="0.5",
            maximumTrailingStopDistance="10000.0",
        ),
    ]
    broker.quotes = dict(quotes)
    broker.conversions = [
        {"currency": "JPY", "accountLoss": "0.0065", "positionValue": "0.0065"},
    ]
    broker.account["marginAvailable"] = "1000000"

    def pricing(request):
        instrument = request.url.params["instruments"]
        bid, ask = broker.quotes.get(instrument, (broker.bid, broker.ask))
        return httpx.Response(
            200,
            json={
                "prices": [
                    {
                        "instrument": instrument,
                        "time": broker.timestamp,
                        "tradeable": getattr(broker, "tradeable", True),
                        "bids": [{"price": bid}],
                        "asks": [{"price": ask}],
                    }
                ],
                "homeConversions": broker.conversions,
            },
        )

    respx.get(BASE + ACCOUNT + "/pricing").mock(side_effect=pricing)


def _make_service(broker, **overrides) -> TradingService:
    settings = Settings(
        api_token="fake-test-token",
        account_id="test-account",
        max_exposure=Decimal("10000000"),
        max_risk_per_trade=Decimal("10000"),
        **overrides,
    )
    service = TradingService(OANDAClient(settings))
    service.orders.clock = lambda: broker.now
    return service


# --------------------------------------------------------------- 1. Pending orders skip spot drift


@pytest.mark.parametrize(
    ("instrument", "order_type", "direction", "entry", "stop", "init_q", "moved_q"),
    [
        # NAS100_USD buy LIMIT at 27200: spot rallies +500 pts (+1.82%) -> still valid!
        (
            "NAS100_USD",
            "limit",
            "buy",
            "27200.0",
            "27100.0",
            ("27398.0", "27400.0"),
            ("27898.0", "27900.0"),
        ),
        # NAS100_USD sell LIMIT at 27600: spot drops -500 pts (-1.82%) -> still valid!
        (
            "NAS100_USD",
            "limit",
            "sell",
            "27600.0",
            "27700.0",
            ("27398.0", "27400.0"),
            ("26898.0", "26900.0"),
        ),
        # SPX500_USD buy STOP at 7450: spot drops -200 pts (-2.71%) -> still valid!
        (
            "SPX500_USD",
            "stop",
            "buy",
            "7450.0",
            "7400.0",
            ("7379.5", "7380.0"),
            ("7179.5", "7180.0"),
        ),
        # USD_JPY sell STOP at 154.000: spot rallies +200 pips (+1.29%) -> still valid!
        (
            "USD_JPY",
            "stop",
            "sell",
            "154.000",
            "154.500",
            ("155.000", "155.010"),
            ("157.000", "157.010"),
        ),
        # EUR_USD buy LIMIT at 1.08000: spot rallies +200 pips (+1.82%) -> still valid!
        (
            "EUR_USD",
            "limit",
            "buy",
            "1.08000",
            "1.07800",
            ("1.09990", "1.10000"),
            ("1.11990", "1.12000"),
        ),
    ],
)
async def test_pending_limit_and_stop_skip_spot_drift_in_place_order(
    broker, instrument, order_type, direction, entry, stop, init_q, moved_q
):
    _multi_asset_broker(broker, {instrument: init_q})
    # Even with tight 0.01% drift tolerance, pending LIMIT/STOP entries do not reject on spot drift.
    service = _make_service(broker, price_drift_tolerance_pct=Decimal("0.01"))
    try:
        intent = OrderIntent(
            instrument=instrument,
            direction=direction,
            order_type=order_type,
            entry={"kind": "absolute", "price": entry},
            stop_loss={"kind": "absolute", "price": stop},
            size={"kind": "units", "units": "1"},
        )
        prepared = await service.orders.prepare(intent)
        assert prepared["preview"]["price_bound"] is None
        assert prepared["preview"]["market_price_bound_pct"] is None
        assert prepared["preview"]["drift_protection"]["spot_drift_enforced_on_place"] is False
        assert prepared["approval_context"]["spot_drift_enforced_on_place"] is False
        assert "skipped (pending order)" in prepared["preview_table"]

        # Move spot substantially before confirmation.
        broker.quotes[instrument] = moved_q
        execution = await service.orders.place(prepared["confirmation_token"])
        assert execution["status"] == "pending"
        assert broker.posted == [prepared["order_request"]]
    finally:
        await service.client.close()


async def test_market_if_touched_skips_spot_drift_in_place_order(broker):
    """ENTRY_ORDER_TYPES includes MARKET_IF_TOUCHED; verify place_order exempts it too."""
    _multi_asset_broker(broker, {"NAS100_USD": ("27398.0", "27400.0")})
    service = _make_service(broker, price_drift_tolerance_pct=Decimal("0.01"))
    try:
        intent = OrderIntent(
            instrument="NAS100_USD",
            direction="buy",
            order_type="limit",
            entry={"kind": "absolute", "price": "27200.0"},
            stop_loss={"kind": "absolute", "price": "27100.0"},
            size={"kind": "units", "units": "1"},
        )
        prepared = await service.orders.prepare(intent)
        # Convert stored prepared payload to MARKET_IF_TOUCHED to test ENTRY_ORDER_TYPES handling.
        tok = prepared["confirmation_token"]
        stored = service.orders.tokens[tok]
        stored.payload["order"]["type"] = "MARKET_IF_TOUCHED"
        stored.preview["order_type"] = "market_if_touched"

        broker.quotes["NAS100_USD"] = ("28000.0", "28002.0")  # +602 pts (+2.2%)
        execution = await service.orders.place(tok)
        assert execution["status"] == "pending"
        assert broker.posted[0]["order"]["type"] == "MARKET_IF_TOUCHED"
    finally:
        await service.client.close()


@pytest.mark.parametrize(
    ("order_type", "direction", "entry", "stop", "moved_q", "err_match"),
    [
        # Buy limit crossed: spot fell below limit price.
        ("limit", "buy", "27200.0", "27100.0", ("27150.0", "27152.0"), "Limit buy must be <= ask"),
        # Sell limit crossed: spot rose above limit price.
        (
            "limit",
            "sell",
            "27600.0",
            "27700.0",
            ("27650.0", "27652.0"),
            "limit sell must be >= bid",
        ),
        # Buy stop crossed: spot rose above stop price.
        ("stop", "buy", "27600.0", "27500.0", ("27650.0", "27652.0"), "Stop buy must be >= ask"),
        # Sell stop crossed: spot fell below stop price.
        ("stop", "sell", "27200.0", "27300.0", ("27150.0", "27152.0"), "stop sell must be <= bid"),
    ],
)
async def test_pending_orders_still_reject_side_crossing_and_consume_token(
    broker, order_type, direction, entry, stop, moved_q, err_match
):
    _multi_asset_broker(broker, {"NAS100_USD": ("27398.0", "27400.0")})
    service = _make_service(broker)
    try:
        intent = OrderIntent(
            instrument="NAS100_USD",
            direction=direction,
            order_type=order_type,
            entry={"kind": "absolute", "price": entry},
            stop_loss={"kind": "absolute", "price": stop},
            size={"kind": "units", "units": "1"},
        )
        prepared = await service.orders.prepare(intent)
        broker.quotes["NAS100_USD"] = moved_q
        with pytest.raises(SafetyError, match=err_match):
            await service.orders.place(prepared["confirmation_token"])
        # Single-use token was consumed even on failed revalidation!
        with pytest.raises(SafetyError, match="already used"):
            await service.orders.place(prepared["confirmation_token"])
        assert not broker.posted
    finally:
        await service.client.close()


async def test_pending_orders_still_enforce_stale_expiry_caps_and_dedup_on_place(broker):
    _multi_asset_broker(broker, {"NAS100_USD": ("27398.0", "27400.0")})
    broker.account["openPositionCount"] = 0
    service = _make_service(
        broker,
        max_open_positions=1,
        max_total_open_risk=Decimal("500"),
    )
    try:
        base_intent = OrderIntent(
            instrument="NAS100_USD",
            direction="buy",
            order_type="limit",
            entry={"kind": "absolute", "price": "27200.0"},
            stop_loss={"kind": "absolute", "price": "27100.0"},
            size={"kind": "units", "units": "1"},
            expires_in_seconds=60,
        )

        # (a) Expired GTD rejected in place_order even while confirmation TTL (300s) is active.
        prep_exp = await service.orders.prepare(base_intent)
        later = broker.now + timedelta(seconds=61)
        broker.timestamp = later.isoformat()
        service.orders.clock = lambda: later
        with pytest.raises(SafetyError, match="expiry has passed"):
            await service.orders.place(prep_exp["confirmation_token"])

        # Reset clock & quote.
        broker.timestamp = broker.now.isoformat()
        service.orders.clock = lambda: broker.now

        # (b) Stale quote rejected in place_order.
        prep_stale = await service.orders.prepare(base_intent)
        broker.timestamp = (broker.now - timedelta(seconds=31)).isoformat()
        with pytest.raises(SafetyError, match="Stale"):
            await service.orders.place(prep_stale["confirmation_token"])
        broker.timestamp = broker.now.isoformat()

        # (c) Risk cap breach (open trade added between prepare & place) rejected.
        prep_risk = await service.orders.prepare(base_intent)
        broker.open_trades = [
            {
                "id": "55",
                "state": "OPEN",
                "instrument": "NAS100_USD",
                "currentUnits": "1",
                "price": "27400.0",
                "stopLossOrder": {"id": "56", "price": "26950.0"},  # $450 risk + $100 > $500
            }
        ]
        with pytest.raises(SafetyError, match="MAX_TOTAL_OPEN_RISK"):
            await service.orders.place(prep_risk["confirmation_token"])
        broker.open_trades = []

        # (d) Insufficient margin rejected.
        prep_margin = await service.orders.prepare(base_intent)
        broker.account["marginAvailable"] = "1"
        with pytest.raises(SafetyError, match="margin"):
            await service.orders.place(prep_margin["confirmation_token"])
        broker.account["marginAvailable"] = "1000000"

        # (d2) MAX_OPEN_POSITIONS breached between prepare & place rejected.
        prep_pos = await service.orders.prepare(base_intent)
        broker.positions = [
            {
                "instrument": "EUR_USD",
                "long": {"units": "1000", "tradeIDs": ["77"]},
                "short": {"units": "0"},
            }
        ]
        broker.account["openPositionCount"] = 1
        with pytest.raises(SafetyError, match="MAX_OPEN_POSITIONS"):
            await service.orders.place(prep_pos["confirmation_token"])
        broker.positions = []
        broker.account["openPositionCount"] = 0

        # (d3) MAX_DAILY_LOSS breached between prepare & place on a pending order is rejected.
        svc_daily = _make_service(broker, max_daily_loss=Decimal("50"))
        try:
            respx.get(BASE + ACCOUNT + "/transactions").mock(
                return_value=httpx.Response(
                    200,
                    json={"pages": [], "count": 0, "lastTransactionID": "999"},
                )
            )
            prep_dl = await svc_daily.orders.prepare(base_intent)
            broker.account["unrealizedPL"] = "-60"
            with pytest.raises(SafetyError, match="MAX_DAILY_LOSS"):
                await svc_daily.orders.place(prep_dl["confirmation_token"])
            broker.account["unrealizedPL"] = "10"
        finally:
            await svc_daily.client.close()

        # (e) approval_item_id duplicate protection still enforced on pending orders.
        prep_id1 = await service.orders.prepare(base_intent, approval_item_id="orca-item-limit-1")
        prep_id2 = await service.orders.prepare(base_intent, approval_item_id="orca-item-limit-1")
        broker.quotes["NAS100_USD"] = ("27800.0", "27802.0")  # big spot move, still valid
        placed = await service.orders.place(prep_id1["confirmation_token"])
        assert placed["status"] == "pending"
        with pytest.raises(SafetyError, match="orca-item-limit-1"):
            await service.orders.place(prep_id2["confirmation_token"])
        assert len(broker.posted) == 1
    finally:
        await service.client.close()


async def test_pending_limit_reprepare_with_and_without_reference_price(broker):
    _multi_asset_broker(broker, {"NAS100_USD": ("27398.0", "27400.0")})
    service = _make_service(broker)
    try:
        intent = OrderIntent(
            instrument="NAS100_USD",
            direction="buy",
            order_type="limit",
            entry={"kind": "absolute", "price": "27200.0"},
            stop_loss={"kind": "absolute", "price": "27100.0"},
            size={"kind": "units", "units": "1"},
            expires_in_seconds=600,
        )
        first = await service.orders.prepare(intent)
        ref = first["approval_context"]["reference_price"]
        assert ref == "27400.0"
        assert first["approval_context"]["default_max_drift_pct"] == "0.30"
        assert first["approval_context"]["default_max_drift_pips"] == "82.2"

        # Spot moves +60 pts (0.219% <= 0.30%): re-prepare WITH reference_price succeeds!
        broker.quotes["NAS100_USD"] = ("27458.0", "27460.0")
        ok = await service.orders.prepare(
            OrderIntent(**first["canonical_intent"]),
            reference_price=ref,
        )
        assert ok["preview"]["entry"] == Decimal("27200.0")

        # Spot moves +120 pts (0.438% > 0.30%):
        broker.quotes["NAS100_USD"] = ("27518.0", "27520.0")
        # - Explicitly passing reference_price HONORS the drift check and rejects.
        with pytest.raises(SafetyError, match=r"drifted 120 pips.*limit 0\.30%"):
            await service.orders.prepare(
                OrderIntent(**first["canonical_intent"]),
                reference_price=ref,
            )
        # - Explicit max_drift_pct override (0.50% = 137 pts) passes!
        ok_override = await service.orders.prepare(
            OrderIntent(**first["canonical_intent"]),
            reference_price=ref,
            max_drift_pct=Decimal("0.50"),
        )
        assert ok_override["preview"]["entry"] == Decimal("27200.0")
        # - Omitting reference_price on fixed-price LIMIT re-prepare avoids spot-drift rejection!
        ok_no_ref = await service.orders.prepare(
            OrderIntent(**first["canonical_intent"]),
            approval_item_id="orca-item-limit-noref",
        )
        placed = await service.orders.place(ok_no_ref["confirmation_token"])
        assert placed["status"] == "pending"
    finally:
        await service.client.close()


# ------------------------------------------------------------------ 2. Proportional % drift scaling


@pytest.mark.parametrize(
    ("instrument", "init_q", "stop_dist", "within_place_q", "over_place_q", "exp_pips"),
    [
        # EUR_USD @ 1.10000: 0.25% = 0.00275 (27.5 pips). Favorable buy moves stay below priceBound.
        (
            "EUR_USD",
            ("1.09990", "1.10000"),
            "0.01000",
            ("1.09740", "1.09750"),  # -25 pips (0.227%) <= 0.25%
            ("1.09710", "1.09720"),  # -28 pips (0.255%) > 0.25%
            Decimal("27.5"),
        ),
        # USD_JPY @ 155.000: 0.25% = 0.3875 (38.75 pips).
        (
            "USD_JPY",
            ("154.990", "155.000"),
            "2.000",
            ("154.640", "154.650"),  # -35 pips (0.226%) <= 0.25%
            ("154.590", "154.600"),  # -40 pips (0.258%) > 0.25%
            Decimal("38.75"),
        ),
        # SPX500_USD @ 7380.0: 0.25% = 18.45 pts.
        (
            "SPX500_USD",
            ("7379.5", "7380.0"),
            "100.0",
            ("7361.5", "7362.0"),  # -18 pts (0.244%) <= 0.25%
            ("7360.5", "7361.0"),  # -19 pts (0.257%) > 0.25%
            Decimal("18.45"),
        ),
        # NAS100_USD @ 27400.0: 0.25% = 68.5 pts.
        (
            "NAS100_USD",
            ("27398.0", "27400.0"),
            "300.0",
            ("27333.0", "27335.0"),  # -65 pts (0.237%) <= 0.25%
            ("27328.0", "27330.0"),  # -70 pts (0.255%) > 0.25%
            Decimal("68.5"),
        ),
    ],
)
async def test_percentage_place_drift_scales_across_fx_and_indices(
    broker, instrument, init_q, stop_dist, within_place_q, over_place_q, exp_pips
):
    _multi_asset_broker(broker, {instrument: init_q})
    service = _make_service(broker)
    try:
        intent = OrderIntent(
            instrument=instrument,
            direction="buy",
            order_type="market",
            stop_loss={"kind": "distance", "value": stop_dist},
            size={"kind": "units", "units": "1"},
        )
        p1 = await service.orders.prepare(intent)
        dp = p1["preview"]["drift_protection"]
        assert dp["spot_drift_enforced_on_place"] is True
        assert dp["place_drift_mode"] == "pct"
        assert dp["place_drift_limit_pct"] == Decimal("0.25")
        assert dp["place_drift_limit_pips"] == exp_pips

        # Move beyond 0.25% -> rejected, token consumed.
        broker.quotes[instrument] = over_place_q
        with pytest.raises(SafetyError, match=r"Price drift exceeds tolerance.*0\.25%"):
            await service.orders.place(p1["confirmation_token"])
        assert not broker.posted

        # Reset quote, prepare fresh, move within 0.25% -> succeeds!
        broker.quotes[instrument] = init_q
        p2 = await service.orders.prepare(intent)
        broker.quotes[instrument] = within_place_q
        res = await service.orders.place(p2["confirmation_token"])
        assert res["status"] == "filled"
        assert len(broker.posted) == 1
    finally:
        await service.client.close()


@pytest.mark.parametrize(
    ("instrument", "init_q", "stop_dist", "within_appr_q", "over_appr_q", "exp_pips"),
    [
        # EUR_USD @ 1.10000: 0.30% = 33 pips.
        (
            "EUR_USD",
            ("1.09990", "1.10000"),
            "0.01000",
            ("1.10310", "1.10320"),  # +32 pips
            ("1.10330", "1.10340"),  # +34 pips
            "33",
        ),
        # USD_JPY @ 155.000: 0.30% = 46.5 pips.
        (
            "USD_JPY",
            ("154.990", "155.000"),
            "2.000",
            ("155.450", "155.460"),  # +46 pips
            ("155.460", "155.470"),  # +47 pips
            "46.5",
        ),
        # SPX500_USD @ 7380.0: 0.30% = 22.14 pts.
        (
            "SPX500_USD",
            ("7379.5", "7380.0"),
            "100.0",
            ("7401.5", "7402.0"),  # +22 pts
            ("7402.5", "7403.0"),  # +23 pts
            "22.14",
        ),
        # NAS100_USD @ 27400.0: 0.30% = 82.2 pts.
        (
            "NAS100_USD",
            ("27398.0", "27400.0"),
            "300.0",
            ("27480.0", "27482.0"),  # +82 pts
            ("27481.0", "27483.0"),  # +83 pts
            "82.2",
        ),
    ],
)
async def test_percentage_approval_drift_scales_across_fx_and_indices(
    broker, instrument, init_q, stop_dist, within_appr_q, over_appr_q, exp_pips
):
    _multi_asset_broker(broker, {instrument: init_q})
    service = _make_service(broker)
    try:
        intent = OrderIntent(
            instrument=instrument,
            direction="buy",
            order_type="market",
            stop_loss={"kind": "distance", "value": stop_dist},
            size={"kind": "units", "units": "1"},
        )
        first = await service.orders.prepare(intent)
        ctx = first["approval_context"]
        assert ctx["default_max_drift_mode"] == "pct"
        assert ctx["default_max_drift_pct"] == "0.30"
        assert ctx["default_max_drift_pips"] == exp_pips
        ref = ctx["reference_price"]

        # Within 0.30% -> re-prepare succeeds!
        broker.quotes[instrument] = within_appr_q
        reprep = await service.orders.prepare(
            OrderIntent(**first["canonical_intent"]),
            reference_price=ref,
        )
        assert reprep["preview"]["entry"] == Decimal(within_appr_q[1])

        # Beyond 0.30% -> fails closed, no token issued!
        tokens_before = len(service.orders.tokens)
        broker.quotes[instrument] = over_appr_q
        with pytest.raises(SafetyError, match=r"limit 0\.30%"):
            await service.orders.prepare(
                OrderIntent(**first["canonical_intent"]),
                reference_price=ref,
            )
        assert len(service.orders.tokens) == tokens_before
    finally:
        await service.client.close()


async def test_market_adverse_move_beyond_price_bound_rejected_while_favorable_within_drift_passes(
    broker,
):
    """On NAS100_USD @ 27400: MARKET_PRICE_BOUND_PCT=0.10% (+27.4 -> 27427.4) caps adverse fills
    even though PRICE_DRIFT_TOLERANCE_PCT=0.25% (68.5 pts) allows larger favorable moves."""
    _multi_asset_broker(broker, {"NAS100_USD": ("27398.0", "27400.0")})
    service = _make_service(broker)
    try:
        intent = OrderIntent(
            instrument="NAS100_USD",
            direction="buy",
            order_type="market",
            stop_loss={"kind": "distance", "value": "200.0"},
            size={"kind": "units", "units": "1"},
        )

        # (a) Adverse move +20 pts (within 0.10% bound 27427.4) -> succeeds, payload unchanged.
        p1 = await service.orders.prepare(intent)
        assert p1["order_request"]["order"]["priceBound"] == "27427.4"
        broker.quotes["NAS100_USD"] = ("27418.0", "27420.0")
        res1 = await service.orders.place(p1["confirmation_token"])
        assert res1["status"] == "filled"
        assert broker.posted[-1]["order"]["priceBound"] == "27427.4"

        # (b) Adverse move +40 pts (within 0.25% drift, but PAST confirmed priceBound 27427.4) ->
        # fails closed so we never post an unapproved-risk or guaranteed-to-cancel order!
        broker.quotes["NAS100_USD"] = ("27398.0", "27400.0")
        service.orders.recent.clear()
        p2 = await service.orders.prepare(intent)
        broker.quotes["NAS100_USD"] = ("27438.0", "27440.0")
        with pytest.raises(SafetyError, match="price bound"):
            await service.orders.place(p2["confirmation_token"])

        # (c) Favorable move -50 pts (within 0.25% drift AND below priceBound 27427.4) -> succeeds!
        broker.quotes["NAS100_USD"] = ("27398.0", "27400.0")
        service.orders.recent.clear()
        p3 = await service.orders.prepare(intent)
        broker.quotes["NAS100_USD"] = ("27348.0", "27350.0")
        res3 = await service.orders.place(p3["confirmation_token"])
        assert res3["status"] == "filled"
        assert broker.posted[-1]["order"]["priceBound"] == "27427.4"
    finally:
        await service.client.close()


# ----------------------------------------------------------- 3. Decoupled MARKET_PRICE_BOUND_PCT


@pytest.mark.parametrize(
    ("instrument", "direction", "quote", "stop_dist", "expected_bound"),
    [
        # 0.10% conservative rounding: FLOOR for buy, CEILING for sell.
        ("EUR_USD", "buy", ("1.09990", "1.10000"), "0.01000", "1.10110"),
        ("EUR_USD", "sell", ("1.09990", "1.10000"), "0.01000", "1.09881"),
        ("USD_JPY", "buy", ("154.990", "155.000"), "1.000", "155.155"),
        ("USD_JPY", "sell", ("154.990", "155.000"), "1.000", "154.836"),
        ("SPX500_USD", "buy", ("7379.5", "7380.0"), "50.0", "7387.3"),
        ("SPX500_USD", "sell", ("7379.5", "7380.0"), "50.0", "7372.2"),
        ("NAS100_USD", "buy", ("27398.0", "27400.0"), "100.0", "27427.4"),
        ("NAS100_USD", "sell", ("27398.0", "27400.0"), "100.0", "27370.7"),
    ],
)
async def test_market_price_bound_decoupled_from_drift_settings(
    broker, instrument, direction, quote, stop_dist, expected_bound
):
    _multi_asset_broker(broker, {instrument: quote})
    # Relax BOTH drift tolerances dramatically (including legacy PRICE_DRIFT_TOLERANCE=60):
    # MARKET priceBound MUST remain tightly bounded at MARKET_PRICE_BOUND_PCT (0.10%).
    service_wide_pct = _make_service(
        broker,
        price_drift_tolerance_pct=Decimal("2.0"),
        approval_max_drift_pct=Decimal("3.0"),
    )
    service_legacy_60 = _make_service(
        broker,
        price_drift_tolerance=Decimal("60"),
        approval_max_drift_pips=Decimal("100"),
    )
    service_tight_bound = _make_service(
        broker,
        market_price_bound_pct=Decimal("0.05"),
    )
    intent = OrderIntent(
        instrument=instrument,
        direction=direction,
        order_type="market",
        stop_loss={"kind": "distance", "value": stop_dist},
        size={"kind": "units", "units": "1"},
    )
    try:
        for svc in (service_wide_pct, service_legacy_60):
            res = await svc.orders.prepare(intent)
            assert res["order_request"]["order"]["priceBound"] == expected_bound
            assert res["preview"]["price_bound"] == Decimal(expected_bound)
            assert res["preview"]["market_price_bound_pct"] == Decimal("0.10")
            assert res["preview"]["drift_protection"]["market_price_bound"] == Decimal(
                expected_bound
            )
            assert res["preview"]["drift_protection"]["market_price_bound_pct"] == Decimal("0.10")
            assert f"| price_bound | {expected_bound} |" in res["preview_table"]

        # Tightening MARKET_PRICE_BOUND_PCT to 0.05% tightens bound strictly closer to entry.
        tight = await service_tight_bound.orders.prepare(intent)
        tight_bound = Decimal(tight["order_request"]["order"]["priceBound"])
        entry = tight["preview"]["entry"]
        assert abs(tight_bound - entry) < abs(Decimal(expected_bound) - entry)
        assert tight["preview"]["market_price_bound_pct"] == Decimal("0.05")
    finally:
        await service_wide_pct.client.close()
        await service_legacy_60.client.close()
        await service_tight_bound.client.close()


async def test_zero_drift_and_zero_market_bound_enforces_exact_quote(broker):
    _multi_asset_broker(broker, {"EUR_USD": ("1.09990", "1.10000")})
    service = _make_service(
        broker,
        price_drift_tolerance_pct=Decimal("0"),
        approval_max_drift_pct=Decimal("0"),
        market_price_bound_pct=Decimal("0"),
    )
    try:
        intent = OrderIntent(
            instrument="EUR_USD",
            direction="buy",
            order_type="market",
            stop_loss={"kind": "distance", "value": "0.00200"},
            size={"kind": "units", "units": "100"},
        )
        prepared = await service.orders.prepare(intent)
        assert prepared["order_request"]["order"]["priceBound"] == "1.10000"

        # 1 pipette move rejected on place_order.
        broker.quotes["EUR_USD"] = ("1.09989", "1.09999")
        with pytest.raises(SafetyError, match="Price drift exceeds tolerance"):
            await service.orders.place(prepared["confirmation_token"])

        # 1 pipette move rejected on re-prepare with reference_price.
        with pytest.raises(SafetyError, match="drifted"):
            await service.orders.prepare(intent, reference_price="1.10000")

        # Exact quote passes both re-prepare and place.
        broker.quotes["EUR_USD"] = ("1.09990", "1.10000")
        p2 = await service.orders.prepare(intent, reference_price="1.10000")
        res = await service.orders.place(p2["confirmation_token"])
        assert res["status"] == "filled"
    finally:
        await service.client.close()


# --------------------------------------------------------------- 4. Backwards compat & precedence


def test_env_precedence_between_pct_and_legacy_pip_settings(monkeypatch):
    # Clear any ambient drift env vars.
    for key in (
        "PRICE_DRIFT_TOLERANCE_PCT",
        "PRICE_DRIFT_TOLERANCE",
        "APPROVAL_MAX_DRIFT_PCT",
        "APPROVAL_MAX_DRIFT_PIPS",
        "MARKET_PRICE_BOUND_PCT",
        "CONFIRMATION_TTL_SECONDS",
    ):
        monkeypatch.delenv(key, raising=False)

    # 1. Defaults: *_PCT active.
    s_default = Settings.from_env()
    assert s_default.price_drift_mode == "pct"
    assert s_default.price_drift_tolerance_pct == Decimal("0.25")
    assert s_default.price_drift_tolerance is None
    assert s_default.approval_drift_mode == "pct"
    assert s_default.approval_max_drift_pct == Decimal("0.30")
    assert s_default.approval_max_drift_pips is None
    assert s_default.market_price_bound_pct == Decimal("0.10")
    assert s_default.confirmation_ttl_seconds == 300

    # 2. Legacy pip env vars ONLY -> legacy pip mode activates.
    monkeypatch.setenv("PRICE_DRIFT_TOLERANCE", "5")
    monkeypatch.setenv("APPROVAL_MAX_DRIFT_PIPS", "15")
    s_legacy = Settings.from_env()
    assert s_legacy.price_drift_mode == "pips"
    assert s_legacy.price_drift_tolerance == Decimal("5")
    assert s_legacy.approval_drift_mode == "pips"
    assert s_legacy.approval_max_drift_pips == Decimal("15")
    assert s_legacy.market_price_bound_pct == Decimal("0.10")

    # 3. Both legacy AND explicit *_PCT set (even equal to default!) -> *_PCT WINS!
    monkeypatch.setenv("PRICE_DRIFT_TOLERANCE_PCT", "0.25")
    monkeypatch.setenv("APPROVAL_MAX_DRIFT_PCT", "0.30")
    s_both = Settings.from_env()
    assert s_both.price_drift_mode == "pct"
    assert s_both.price_drift_tolerance_pct == Decimal("0.25")
    assert s_both.approval_drift_mode == "pct"
    assert s_both.approval_max_drift_pct == Decimal("0.30")

    # 4. Empty legacy strings act as unset -> *_PCT default applies.
    monkeypatch.delenv("PRICE_DRIFT_TOLERANCE_PCT")
    monkeypatch.delenv("APPROVAL_MAX_DRIFT_PCT")
    monkeypatch.setenv("PRICE_DRIFT_TOLERANCE", "")
    monkeypatch.setenv("APPROVAL_MAX_DRIFT_PIPS", "")
    s_cleared = Settings.from_env()
    assert s_cleared.price_drift_mode == "pct"
    assert s_cleared.approval_drift_mode == "pct"
    assert s_cleared.price_drift_tolerance is None
    assert s_cleared.approval_max_drift_pips is None


@pytest.mark.parametrize(
    ("env_name", "bad_val"),
    [
        ("PRICE_DRIFT_TOLERANCE_PCT", "-0.01"),
        ("PRICE_DRIFT_TOLERANCE_PCT", "10.01"),
        ("PRICE_DRIFT_TOLERANCE_PCT", "25"),
        ("PRICE_DRIFT_TOLERANCE_PCT", "NaN"),
        ("PRICE_DRIFT_TOLERANCE_PCT", "Infinity"),
        ("PRICE_DRIFT_TOLERANCE_PCT", ""),
        ("PRICE_DRIFT_TOLERANCE_PCT", "abc"),
        ("APPROVAL_MAX_DRIFT_PCT", "-0.1"),
        ("APPROVAL_MAX_DRIFT_PCT", "10.5"),
        ("APPROVAL_MAX_DRIFT_PCT", "NaN"),
        ("APPROVAL_MAX_DRIFT_PCT", ""),
        ("MARKET_PRICE_BOUND_PCT", "-0.05"),
        ("MARKET_PRICE_BOUND_PCT", "11"),
        ("MARKET_PRICE_BOUND_PCT", "NaN"),
        ("MARKET_PRICE_BOUND_PCT", ""),
        ("PRICE_DRIFT_TOLERANCE", "-1"),
        ("PRICE_DRIFT_TOLERANCE", "NaN"),
        ("CONFIRMATION_TTL_SECONDS", "0"),
        ("CONFIRMATION_TTL_SECONDS", "-10"),
        ("CONFIRMATION_TTL_SECONDS", "86401"),
        ("CONFIRMATION_TTL_SECONDS", "abc"),
    ],
)
def test_invalid_drift_bound_and_ttl_env_rejected_at_startup(monkeypatch, env_name, bad_val):
    monkeypatch.setenv(env_name, bad_val)
    with pytest.raises((ValidationError, ValueError)):
        Settings.from_env()


async def test_legacy_pip_runtime_behavior_and_pct_override_precedence(broker):
    _multi_asset_broker(broker, {"EUR_USD": ("1.09990", "1.10000")})
    intent = OrderIntent(
        instrument="EUR_USD",
        direction="buy",
        order_type="market",
        stop_loss={"kind": "distance", "value": "0.00500"},
        size={"kind": "units", "units": "100"},
    )

    # Legacy-only settings: 5 pips place drift, 12 pips approval drift; priceBound STILL 0.10%!
    svc_legacy = _make_service(
        broker,
        price_drift_tolerance=Decimal("5"),
        approval_max_drift_pips=Decimal("12"),
    )
    try:
        p = await svc_legacy.orders.prepare(intent)
        assert p["order_request"]["order"]["priceBound"] == "1.10110"  # 0.10%, NOT 5 pips!
        assert p["preview"]["drift_protection"]["place_drift_mode"] == "pips"
        assert p["preview"]["drift_protection"]["place_drift_limit_pct"] is None
        assert p["preview"]["drift_protection"]["place_drift_limit_pips"] == Decimal("5")
        assert p["approval_context"]["default_max_drift_mode"] == "pips"
        assert p["approval_context"]["default_max_drift_pct"] is None
        assert p["approval_context"]["default_max_drift_pips"] == "12"
        assert "5 pips (legacy)" in p["preview_table"]
        assert "12 pips (legacy)" in p["preview_table"]

        # -6 pips move exceeds legacy 5-pip place drift (even though < 0.25%!).
        broker.quotes["EUR_USD"] = ("1.09930", "1.09940")
        with pytest.raises(SafetyError, match=r"6 pips exceeds limit 5 pips"):
            await svc_legacy.orders.place(p["confirmation_token"])

        # +13 pips exceeds legacy 12-pip approval drift.
        broker.quotes["EUR_USD"] = ("1.10120", "1.10130")
        with pytest.raises(SafetyError, match=r"drifted 13 pips.*limit 12 pips"):
            await svc_legacy.orders.prepare(intent, reference_price="1.10000")

        # Tool arg max_drift_pct overrides legacy APPROVAL_MAX_DRIFT_PIPS!
        ok_pct_arg = await svc_legacy.orders.prepare(
            intent, reference_price="1.10000", max_drift_pct=Decimal("0.20")
        )
        assert ok_pct_arg["preview"]["entry"] == Decimal("1.10130")

        # Tool arg max_drift_pips also overrides!
        ok_pips_arg = await svc_legacy.orders.prepare(
            intent, reference_price="1.10000", max_drift_pips=Decimal("15")
        )
        assert ok_pips_arg["preview"]["entry"] == Decimal("1.10130")
    finally:
        await svc_legacy.client.close()

    # Both legacy AND explicit *_PCT set -> *_PCT wins at runtime!
    broker.quotes["EUR_USD"] = ("1.09990", "1.10000")
    svc_both = _make_service(
        broker,
        price_drift_tolerance=Decimal("5"),
        price_drift_tolerance_pct=Decimal("0.25"),
        approval_max_drift_pips=Decimal("12"),
        approval_max_drift_pct=Decimal("0.30"),
    )
    try:
        p = await svc_both.orders.prepare(intent)
        assert p["preview"]["drift_protection"]["place_drift_mode"] == "pct"
        assert p["approval_context"]["default_max_drift_mode"] == "pct"
        # -10 pips move (> legacy 5 pips, <= 0.25% = 27.5 pips) SUCCEEDS!
        broker.quotes["EUR_USD"] = ("1.09890", "1.09900")
        res = await svc_both.orders.place(p["confirmation_token"])
        assert res["status"] == "filled"
        # +20 pips move (> legacy 12 pips, <= 0.30% = 33 pips) SUCCEEDS on re-prepare!
        broker.quotes["EUR_USD"] = ("1.10190", "1.10200")
        p2 = await svc_both.orders.prepare(intent, reference_price="1.10000")
        assert p2["preview"]["entry"] == Decimal("1.10200")
    finally:
        await svc_both.client.close()


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"max_drift_pct": "0.25"}, "max_drift_pct requires reference_price"),
        (
            {"reference_price": "1.10000", "max_drift_pct": "0.25", "max_drift_pips": "10"},
            "not both",
        ),
        ({"reference_price": "1.10000", "max_drift_pct": "-0.1"}, "between 0 and 10"),
        ({"reference_price": "1.10000", "max_drift_pct": "10.1"}, "between 0 and 10"),
        ({"reference_price": "1.10000", "max_drift_pct": "NaN"}, "non-negative finite"),
        ({"reference_price": "1.10000", "max_drift_pct": "Infinity"}, "non-negative finite"),
    ],
)
async def test_prepare_rejects_invalid_or_conflicting_max_drift_pct(
    broker, intent_data, kwargs, match
):
    tokens_before = len(broker.service.orders.tokens)
    with pytest.raises(SafetyError, match=match):
        await broker.service.orders.prepare(OrderIntent(**intent_data), **kwargs)
    assert len(broker.service.orders.tokens) == tokens_before


# ------------------------------------------------------------------ 5. Preview confirmation TTL


async def test_confirmation_ttl_default_300s_and_custom_env(broker, intent_data, monkeypatch):
    # Default TTL = 300s: valid at +299s (with fresh quote), expired at +300s.
    prepared = await broker.service.orders.prepare(OrderIntent(**intent_data))
    assert prepared["expires_at"] == (broker.now + timedelta(seconds=300)).isoformat()
    assert prepared["preview"]["drift_protection"]["confirmation_ttl_seconds"] == 300
    assert prepared["approval_context"]["confirmation_ttl_seconds"] == 300

    t299 = broker.now + timedelta(seconds=299)
    broker.timestamp = t299.isoformat()
    broker.service.orders.clock = lambda: t299
    placed = await broker.service.orders.place(prepared["confirmation_token"])
    assert placed["status"] == "filled"

    # Token is single-use (replay fails even before expiry).
    with pytest.raises(SafetyError, match="already used"):
        await broker.service.orders.place(prepared["confirmation_token"])

    # Exact expiry boundary (+300s) fails closed.
    broker.timestamp = broker.now.isoformat()
    broker.service.orders.clock = lambda: broker.now
    broker.service.orders.recent.clear()
    p2 = await broker.service.orders.prepare(OrderIntent(**intent_data))
    t300 = broker.now + timedelta(seconds=300)
    broker.timestamp = t300.isoformat()
    broker.service.orders.clock = lambda: t300
    with pytest.raises(SafetyError, match="Expired"):
        await broker.service.orders.place(p2["confirmation_token"])

    # Custom CONFIRMATION_TTL_SECONDS via env honored by both Orders and MutationTokenStore.
    monkeypatch.setenv("OANDA_API_TOKEN", "fake-test-token")
    monkeypatch.setenv("OANDA_ACCOUNT_ID", "test-account")
    monkeypatch.setenv("CONFIRMATION_TTL_SECONDS", "45")
    custom_settings = Settings.from_env()
    assert custom_settings.confirmation_ttl_seconds == 45
    svc_custom = TradingService(OANDAClient(custom_settings))
    svc_custom.orders.clock = lambda: broker.now
    try:
        assert svc_custom.mutation_tokens.ttl_seconds == 45
        broker.timestamp = broker.now.isoformat()
        p_custom = await svc_custom.orders.prepare(OrderIntent(**intent_data))
        assert p_custom["expires_at"] == (broker.now + timedelta(seconds=45)).isoformat()
        t46 = broker.now + timedelta(seconds=46)
        broker.timestamp = t46.isoformat()
        svc_custom.orders.clock = lambda: t46
        with pytest.raises(SafetyError, match="Expired"):
            await svc_custom.orders.place(p_custom["confirmation_token"])
    finally:
        await svc_custom.client.close()


# --------------------------------------------------------- 6. MCP end-to-end & safety invariants


async def test_mcp_tool_prepare_order_supports_max_drift_pct_and_exposes_metadata(broker):
    _multi_asset_broker(broker, {"NAS100_USD": ("27398.0", "27400.0")})
    settings = Settings(
        api_token="fake-test-token",
        account_id="test-account",
        max_exposure=Decimal("1000000"),
        max_risk_per_trade=Decimal("1000"),
    )
    app = create_server(settings)
    assert "default_max_drift_pct" in app.instructions
    assert "max_drift_pct=default_max_drift_pct" in app.instructions
    try:
        market_intent = {
            "instrument": "NAS100_USD",
            "direction": "buy",
            "order_type": "market",
            "stop_loss": {"kind": "distance", "value": "100.0"},
            "size": {"kind": "units", "units": "1"},
        }
        first_raw = await app.call_tool("prepare_order", {"intent": market_intent})
        first = json.loads(first_raw[0].text)
        assert first["preview"]["price_bound"] == "27427.4"
        assert first["preview"]["market_price_bound_pct"] == "0.10"
        assert first["preview"]["drift_protection"]["place_drift_limit_pct"] == "0.25"
        assert first["preview"]["drift_protection"]["place_drift_limit_pips"] == "68.5"
        assert first["approval_context"]["default_max_drift_pct"] == "0.30"
        assert first["approval_context"]["default_max_drift_pips"] == "82.2"
        assert first["approval_context"]["confirmation_ttl_seconds"] == 300

        # Move +50 pts (0.182% <= 0.30%): one-tap re-prepare with max_drift_pct succeeds and
        # issues a fresh tight priceBound at the new spot (27450.0 + 27.45 -> 27477.4).
        broker.quotes["NAS100_USD"] = ("27448.0", "27450.0")
        reprep_raw = await app.call_tool(
            "prepare_order",
            {
                "intent": first["canonical_intent"],
                "reference_price": first["approval_context"]["reference_price"],
                "max_drift_pct": first["approval_context"]["default_max_drift_pct"],
                "approval_item_id": "orca-item-nas100-1",
            },
        )
        reprep = json.loads(reprep_raw[0].text)
        assert reprep["preview"]["entry"] == "27450.0"
        assert reprep["order_request"]["order"]["priceBound"] == "27477.4"

        placed_raw = await app.call_tool(
            "place_order", {"confirmation_token": reprep["confirmation_token"]}
        )
        placed = json.loads(placed_raw[0].text)
        assert placed["status"] == "filled"
        assert len(broker.posted) == 1
    finally:
        async with app.settings.lifespan(app):
            pass


async def test_safety_invariants_preserved_on_pending_orders_without_drift_check(broker):
    """Skipping spot drift on pending entries never weakens kill/live gates or stop requirement."""
    _multi_asset_broker(broker, {"NAS100_USD": ("27398.0", "27400.0")})
    # Mandatory stop-loss invariant.
    with pytest.raises(ValidationError, match="stop_loss"):
        OrderIntent(
            instrument="NAS100_USD",
            direction="buy",
            order_type="limit",
            entry={"kind": "absolute", "price": "27200.0"},
            size={"kind": "units", "units": "1"},
        )

    # Kill switch blocks place_order on pending order.
    svc_disabled = _make_service(broker, trading_disabled=True)
    # Live gate blocks place_order without OANDA_ALLOW_LIVE=1.
    svc_live = _make_service(broker, environment="live", allow_live=False)
    try:
        intent = OrderIntent(
            instrument="NAS100_USD",
            direction="buy",
            order_type="limit",
            entry={"kind": "absolute", "price": "27200.0"},
            stop_loss={"kind": "absolute", "price": "27100.0"},
            size={"kind": "units", "units": "1"},
        )
        p_dis = await svc_disabled.orders.prepare(intent)
        with pytest.raises(SafetyError, match="disabled"):
            await svc_disabled.orders.place(p_dis["confirmation_token"])

        respx.get("https://api-fxtrade.oanda.com" + ACCOUNT + "/instruments").mock(
            return_value=httpx.Response(200, json={"instruments": broker.instruments})
        )
        respx.get("https://api-fxtrade.oanda.com" + ACCOUNT + "/summary").mock(
            return_value=httpx.Response(200, json={"account": broker.account})
        )
        respx.get("https://api-fxtrade.oanda.com" + ACCOUNT + "/pendingOrders").mock(
            return_value=httpx.Response(200, json={"orders": []})
        )
        respx.get("https://api-fxtrade.oanda.com" + ACCOUNT + "/openPositions").mock(
            return_value=httpx.Response(200, json={"positions": []})
        )
        respx.get("https://api-fxtrade.oanda.com" + ACCOUNT + "/pricing").mock(
            return_value=httpx.Response(
                200,
                json={
                    "prices": [
                        {
                            "instrument": "NAS100_USD",
                            "time": broker.timestamp,
                            "tradeable": True,
                            "bids": [{"price": "27398.0"}],
                            "asks": [{"price": "27400.0"}],
                        }
                    ],
                    "homeConversions": [],
                },
            )
        )
        p_live = await svc_live.orders.prepare(intent)
        with pytest.raises(SafetyError, match="OANDA_ALLOW_LIVE"):
            await svc_live.orders.place(p_live["confirmation_token"])
        assert not broker.posted
    finally:
        await svc_disabled.client.close()
        await svc_live.client.close()
