"""Official MCP SDK FastMCP stdio entry point. Stdout is protocol-only."""

from contextlib import asynccontextmanager
from datetime import datetime
from decimal import Decimal
from typing import Literal

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from pydantic_core import to_jsonable_python

from . import history
from .client import OANDAClient
from .config import Settings
from .logging_utils import configure_logging
from .models import CandleQuery, OrderIntent
from .realtime.alerts import TRIGGER_RULE, best, crossed
from .realtime.config import db_path_from_env
from .realtime.health import listener_status as read_listener_status
from .realtime.store import EVENT_KINDS, Store
from .service import TradingService


def create_server(settings: Settings | None = None, store_path=None):
    service = TradingService(OANDAClient(settings or Settings.from_env()))
    stores = {}

    def event_store() -> Store:
        # Opened lazily so trading tools never touch the listener database. It is
        # created (or checked) bound to this server's environment and account, and the
        # listener is practice-only, so a live server never touches it.
        if "store" not in stores:
            settings_now = service.client.settings
            if settings_now.environment != "practice":
                raise ValueError("Listener tools are practice-only (OANDA_ENV=practice)")
            stores["store"] = Store(
                store_path or db_path_from_env(),
                binding=(settings_now.environment, settings_now.account_id),
                create=True,
            )
        return stores["store"]

    @asynccontextmanager
    async def lifespan(app):
        try:
            yield {"service": service}
        finally:
            await service.client.close()
            if "store" in stores:
                stores["store"].close()

    app = FastMCP(
        "OANDA execution (practice-first)",
        lifespan=lifespan,
        instructions=(
            "Execution only, not trading advice. Every new order ALWAYS requires prepare_order -> "
            "explicit owner approval -> place_order(confirmation_token). Never infer consent or "
            "auto-confirm. A confirmation token is not proof of human identity. "
            "Trailing stops: prepare_order accepts stop_loss and/or trailing_stop "
            "({distance_pips}); a trailing stop alone satisfies the required stop. "
            "modify_position supports stop_loss, take_profit, trailing_stop_pips, and "
            "remove_trailing_stop (refused unless a fixed stop-loss remains). "
            "Approval levels (OANDA_AUTONOMY, default 'off'): when 'off', obtain explicit owner "
            "approval before EVERY modify/cancel/close call. When a bot's launcher sets "
            "OANDA_AUTONOMY=protective, provably protective actions ONLY — strictly tightening or "
            "adding a fixed stop, adding or strictly tightening a trailing stop, partial/full "
            "close, and cancelling pending ENTRY orders (never protective SL/TP/trailing orders) "
            "— may execute without a confirmation token when a non-empty free-text `reason` is "
            "supplied; every autonomous action is recorded in the local action journal "
            "(inspectable via get_action_journal). Risk-increasing or unclassifiable actions "
            "(new entries, adding to positions, widening/removing stops, take_profit changes, "
            "cancelling protective orders, mixed multi-trade effects) always fail closed and "
            "require owner approval (use prepare_only=true -> owner approval -> "
            "confirmation_token). "
            "Bot & strategy tags: pass optional `strategy` on prepare_order; bot identity "
            "resolves from OANDA_BOT_NAME env var > explicit `bot` argument (for shared "
            "launchers) > 'unknown', written to order and trade client extensions and surfaced "
            "in get_trade_history, get_daily_summary, get_risk_snapshot, get_action_journal, and "
            "listener fill messages. "
            "Open-risk visibility: call get_risk_snapshot for live per-trade, per-instrument, "
            "pending-entry, and total open risk plus unprotected trades and cap headroom. "
            "Listener events: subscriptions with no event_kinds filter receive all event kinds, "
            "including folded exit changes (`exit_changed`) and `unprotected_trade` alerts. "
            "Universal one-tap approval workflow for Orca bots: "
            "(1) Prefer relative (distance/risk_reward/trailing_stop) exits on market orders "
            "unless the owner specified fixed prices. "
            "(2) Create an Orca Item containing preview_table plus a fenced JSON block holding "
            "canonical_intent, reference_price, and default_max_drift_pct "
            "(or default_max_drift_pips in legacy pip mode, from approval_context), and set "
            "--status needs-you with Approve and Reject buttons. "
            "(3) On Approve: verify the item is not already done/canceled, call "
            "prepare_order(intent=canonical_intent, reference_price=reference_price, "
            'max_drift_pct=default_max_drift_pct, approval_item_id="orca-item-<id>") '
            "(or max_drift_pips=default_max_drift_pips in legacy pip mode; reference_price is "
            "optional for fixed-price LIMIT/STOP orders), and immediately call "
            "place_order(confirmation_token=...); if re-prepare fails "
            "(drift/guardrail/margin), place nothing and re-ask on the item."
        ),
    )
    read = ToolAnnotations(readOnlyHint=True, destructiveHint=False, openWorldHint=True)
    local_read = ToolAnnotations(readOnlyHint=True, destructiveHint=False, openWorldHint=False)
    local_write = ToolAnnotations(
        readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False
    )
    write = ToolAnnotations(readOnlyHint=False, destructiveHint=True, idempotentHint=False)

    def clean(value):
        return to_jsonable_python(value)

    @app.tool(annotations=read)
    async def get_price(instrument: str | None = None) -> dict:
        """Get bid/ask/mid/spread/time; stale data is explicitly marked, never hidden."""
        return clean(await service.get_price(instrument))

    @app.tool(annotations=read)
    async def get_candles(query: CandleQuery) -> dict:
        """OHLC plus completed-candle helpers; query accepts count OR from/to, M/B/A."""
        return clean(await service.get_candles(query))

    @app.tool(annotations=read)
    async def get_instruments(instrument: str | None = None) -> dict:
        """Account-available specs; aliases resolve exactly or error, real names win conflicts."""
        return clean(await service.get_instruments(instrument))

    @app.tool(annotations=read)
    async def get_account() -> dict:
        """Balance/NAV/P&L, margin, currency and open trade/position counts."""
        return clean(await service.get_account())

    @app.tool(annotations=read)
    async def get_orders(instrument: str | None = None) -> dict:
        """Normalized pending orders, optionally filtered by exact instrument or alias."""
        return clean(await service.get_orders(instrument))

    @app.tool(annotations=read)
    async def get_positions(instrument: str | None = None) -> dict:
        """Open long/short positions with average prices, unrealized P&L and trade IDs."""
        return clean(await service.get_positions(instrument))

    @app.tool(annotations=read)
    async def get_risk_snapshot() -> dict:
        """Read-only open-risk snapshot across all open trades and pending entry orders:
        risk per trade, per pending entry, per instrument, and in total (in account currency
        and % NAV), plus unprotected trades and cap headroom."""
        return clean(await service.get_risk_snapshot())

    @app.tool(annotations=read)
    async def get_daily_summary(
        start: str | None = None,
        end: str | None = None,
        bot: str | None = None,
        strategy: str | None = None,
    ) -> dict:
        """Session P&L, fills, sanitized account snapshot, open positions, pending orders,
        and guardrail headroom. Defaults to the current FX session or just-completed 24h
        session within 3h of rollover; optional ISO start/end and bot/strategy filters."""
        return clean(await service.get_daily_summary(start, end, bot=bot, strategy=strategy))

    @app.tool(annotations=read)
    async def get_transactions(
        since_id: str | None = None,
        start: datetime | None = None,
        end: datetime | None = None,
        types: list[str] | None = None,
        limit: int = 100,
    ) -> dict:
        """Account transactions after since_id OR in [start, end]; filter by OANDA types
        (e.g. ORDER_FILL, ORDER_CANCEL); limit 1-1000. Balance/account fields are removed."""
        return clean(
            await history.get_transactions(service.client, since_id, start, end, types, limit)
        )

    @app.tool(annotations=read)
    async def get_trade_history(
        instrument: str | None = None,
        count: int = 50,
        start: str | None = None,
        end: str | None = None,
        bot: str | None = None,
        strategy: str | None = None,
    ) -> dict:
        """Closed trades, newest first, with realized P&L, bot, and strategy tags; optional
        instrument, bot, strategy, and start/end ISO timestamps filtering by closeTime (scans
        up to 10 pages of 500 closed trades and sets truncated=true if older pages remain);
        count 1-500."""
        name = (await service.instruments.resolve(instrument))[0].name if instrument else None
        return clean(
            await history.get_trade_history(
                service.client, name, count, start, end, bot=bot, strategy=strategy
            )
        )

    @app.tool(
        annotations=local_write,
        description=(
            "Send real-time OANDA events to an Orca bot, optionally to one chat id from "
            "`orca bot chats`. Filters are optional; omitted means everything. event_kinds: "
            + ", ".join(sorted(EVENT_KINDS))
            + ". Note: margin_call covers MARGIN_CALL_ENTER/EXTEND/EXIT; "
            "margin_closeout covers forced liquidation fills (MARKET_ORDER_MARGIN_CLOSEOUT). "
            "Touches only the local listener database."
        ),
    )
    async def subscribe_events(
        bot: str,
        chat_id: str | None = None,
        event_kinds: list[str] | None = None,
        instruments: list[str] | None = None,
    ) -> dict:
        names = None
        if instruments:
            names = [(await service.instruments.resolve(item))[0].name for item in instruments]
        return {"subscription": event_store().add_subscription(bot, chat_id, event_kinds, names)}

    @app.tool(annotations=local_read)
    async def list_event_subscriptions(bot: str | None = None) -> dict:
        """Event subscriptions (who receives which listener events), optionally for one bot."""
        return {"subscriptions": event_store().list_subscriptions(bot)}

    @app.tool(annotations=local_write)
    async def unsubscribe_events(subscription_id: int) -> dict:
        """Remove one event subscription by id (see list_event_subscriptions)."""
        removed = event_store().remove_subscription(subscription_id)
        return {"removed": removed, "subscription_id": subscription_id}

    @app.tool(
        annotations=local_write,
        description="Set a one-shot price alert. "
        + TRIGGER_RULE
        + " Optional expires_at, note, and recipient bot (+ chat_id); without a bot it goes to "
        "event subscribers that accept 'price_alert'. The oanda-listener process watches it.",
    )
    async def set_price_alert(
        instrument: str,
        direction: Literal["above", "below"],
        price: Decimal,
        note: str | None = None,
        expires_at: datetime | None = None,
        bot: str | None = None,
        chat_id: str | None = None,
    ) -> dict:
        store = event_store()
        spec, alias_note = await service.instruments.resolve(instrument)
        alert = store.add_alert(spec.name, direction, price, note, expires_at, bot, chat_id)
        result = {"alert": alert, "trigger_rule": TRIGGER_RULE, "alias_note": alias_note}
        try:
            raw = await service.client.get("/pricing", instruments=spec.name)
            quote = raw["prices"][0]
            bid, ask = best(quote.get("bids")), best(quote.get("asks"))
            result["current"] = {"bid": str(bid), "ask": str(ask)}
            result["already_met"] = crossed(alert, bid, ask)
        except Exception:  # noqa: BLE001 - the alert is stored either way
            result["current"] = None
        return clean(result)

    @app.tool(annotations=local_read)
    async def list_price_alerts(
        status: Literal["active", "triggered", "cancelled", "expired", "all"] = "active",
    ) -> dict:
        """Price alerts by status (default active), with trigger bid/ask once fired.
        Strictly read-only; alert expiry is owned by oanda-listener after M1 sleep backfill."""
        return {"alerts": event_store().list_alerts(status), "trigger_rule": TRIGGER_RULE}

    @app.tool(annotations=local_write)
    async def cancel_price_alert(alert_id: int) -> dict:
        """Cancel one active price alert by id."""
        return {"cancelled": event_store().cancel_alert(alert_id), "alert_id": alert_id}

    @app.tool(annotations=local_read)
    async def get_action_journal(
        limit: int = 50,
        bot: str | None = None,
        instrument: str | None = None,
        tool: str | None = None,
        start: str | None = None,
        end: str | None = None,
    ) -> dict:
        """Read-only local journal of autonomous protective actions executed under
        OANDA_AUTONOMY=protective, newest first; optional filters by bot, instrument,
        tool, and ISO start/end timestamps."""
        return clean(
            await service.get_action_journal(
                limit=limit,
                bot=bot,
                instrument=instrument,
                tool=tool,
                start=start,
                end=end,
            )
        )

    @app.tool(annotations=local_read)
    async def listener_status() -> dict:
        """oanda-listener health: connection state, last OANDA heartbeat and transaction ID,
        queued (undelivered) messages, active alerts, and whether it needs attention."""
        return read_listener_status(event_store())

    @app.tool(annotations=read)
    async def prepare_order(
        intent: OrderIntent,
        reference_price: Decimal | None = None,
        max_drift_pips: Decimal | None = None,
        max_drift_pct: Decimal | None = None,
        approval_item_id: str | None = None,
        strategy: str | None = None,
        bot: str | None = None,
    ) -> dict:
        """Read-only preview; never submits. Show preview and request user approval.
        Tags orders and opened trades with bot (OANDA_BOT_NAME > bot arg > 'unknown') and
        optional strategy in OANDA client extensions. On one-tap Approve, re-prepare with
        canonical_intent, optional reference_price (enforces APPROVAL_MAX_DRIFT_PCT or
        explicit max_drift_pct / legacy max_drift_pips; optional for fixed-price LIMIT/STOP),
        and approval_item_id before place_order."""
        return clean(
            await service.orders.prepare(
                intent,
                reference_price=reference_price,
                max_drift_pips=max_drift_pips,
                approval_item_id=approval_item_id,
                strategy=strategy,
                bot=bot,
                max_drift_pct=max_drift_pct,
            )
        )

    @app.tool(annotations=write)
    async def place_order(confirmation_token: str) -> dict:
        """Only after explicit user approval: consume exact preview token and submit once."""
        return clean(await service.orders.place(confirmation_token))

    @app.tool(annotations=write)
    async def modify_order(
        order_id: str,
        entry_price: Decimal | None = None,
        take_profit: Decimal | None = None,
        stop_loss: Decimal | None = None,
        expires_at: datetime | None = None,
        prepare_only: bool = False,
        confirmation_token: str | None = None,
    ) -> dict:
        """User-approved amendment of pending LIMIT/STOP; validates revised exits/size/risk.
        Always requires owner approval (never autonomous even under OANDA_AUTONOMY=protective)."""
        return clean(
            await service.modify_order(
                order_id,
                entry_price,
                take_profit,
                stop_loss,
                expires_at,
                prepare_only=prepare_only,
                confirmation_token=confirmation_token,
            )
        )

    @app.tool(annotations=write)
    async def cancel_order(
        order_id: str | None = None,
        all_orders: bool = False,
        instrument: str | None = None,
        reason: str | None = None,
        bot: str | None = None,
        prepare_only: bool = False,
        confirmation_token: str | None = None,
        autonomous: bool = False,
    ) -> dict:
        """Cancel pending order(s): exactly one ID OR explicit all_orders=true (optional filter).
        Under OANDA_AUTONOMY=protective, cancelling pending ENTRY orders only runs autonomously
        when a non-empty reason is given; protective SL/TP/trailing orders require approval."""
        return clean(
            await service.cancel_order(
                order_id,
                all_orders,
                instrument,
                reason=reason,
                bot=bot,
                prepare_only=prepare_only,
                confirmation_token=confirmation_token,
                autonomous=autonomous,
            )
        )

    @app.tool(annotations=write)
    async def modify_position(
        instrument: str,
        stop_loss: Decimal | None = None,
        take_profit: Decimal | None = None,
        side: Literal["long", "short"] | None = None,
        trailing_stop_pips: Decimal | None = None,
        remove_trailing_stop: bool = False,
        reason: str | None = None,
        bot: str | None = None,
        prepare_only: bool = False,
        confirmation_token: str | None = None,
        autonomous: bool = False,
    ) -> dict:
        """Protective updates on open trades (fixed stop_loss, take_profit, and/or native
        trailing_stop_pips / remove_trailing_stop). Under OANDA_AUTONOMY=protective, strictly
        tightening/adding stops or adding/tightening trailing stops runs autonomously with a
        non-empty reason; widening, removing stops, or changing take_profit requires approval."""
        return clean(
            await service.modify_position(
                instrument,
                stop_loss,
                take_profit,
                side,
                trailing_stop_pips=trailing_stop_pips,
                remove_trailing_stop=remove_trailing_stop,
                reason=reason,
                bot=bot,
                prepare_only=prepare_only,
                confirmation_token=confirmation_token,
                autonomous=autonomous,
            )
        )

    @app.tool(annotations=write)
    async def close_position(
        instrument: str,
        side: Literal["long", "short", "both"],
        units: str = "ALL",
        reason: str | None = None,
        bot: str | None = None,
        prepare_only: bool = False,
        confirmation_token: str | None = None,
        autonomous: bool = False,
    ) -> dict:
        """Close open units: ALL, explicit positive quantity, or percent e.g. 50%.
        Under OANDA_AUTONOMY=protective, partial or full closes run autonomously when a
        non-empty reason is provided."""
        return clean(
            await service.close_position(
                instrument,
                side,
                units,
                reason=reason,
                bot=bot,
                prepare_only=prepare_only,
                confirmation_token=confirmation_token,
                autonomous=autonomous,
            )
        )

    return app


def main():
    configure_logging()
    create_server().run(transport="stdio")


if __name__ == "__main__":
    main()
