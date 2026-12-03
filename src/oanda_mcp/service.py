"""Read tools and explicit order/position maintenance actions."""

import json
import logging
from datetime import UTC, datetime
from decimal import Decimal

from .autonomy import (
    ActionJournal,
    ClassificationResult,
    MutationTokenStore,
    action_journal_path_from_env,
    classify_cancel_orders,
    classify_close_position,
    classify_modify_position,
    resolve_bot_name,
    validate_reason,
)
from .client import BrokerError, OANDAClient, UnknownMutation, transaction_id
from .instruments import Instruments
from .models import Absolute, CandleQuery, OrderIntent, UnitsSize
from .orders import (
    Orders,
    extract_open_instruments,
    extract_pending_entry_instruments,
    pending_time_in_force,
    require_valid_expiry,
    resolve_trailing_distance,
)
from .outcomes import close_result, execution_result, protective_result, result_details, transaction
from .pnl import (
    compute_daily_loss,
    default_summary_window,
    fetch_period_pnl,
    format_rfc3339,
    parse_utc_timestamp,
    trading_day_start,
)
from .pricing import candles, dec, price, require_fresh, round_price
from .risk import compute_risk_snapshot
from .safety import SafetyError, broker_id, mutation_allowed
from .sizing import conversion, floor_units

log = logging.getLogger(__name__)


def protective_details(existing, price):
    existing = existing or {}
    if existing.get("triggerCondition", "DEFAULT") not in {"DEFAULT", "TRIGGER_DEFAULT"}:
        raise SafetyError("Cannot replace a protective order with a non-default trigger")
    if existing.get("guaranteed"):
        raise SafetyError("Cannot replace a guaranteed stop with a standard stop")
    tif = existing.get("timeInForce", "GTC")
    if tif not in {"GTC", "GFD", "GTD"}:
        raise SafetyError("Unsupported protective order time-in-force")
    details = {"price": str(price), "timeInForce": tif}
    if tif == "GTD" and existing.get("gtdTime"):
        details["gtdTime"] = existing["gtdTime"]
    if existing.get("clientExtensions") is not None:
        details["clientExtensions"] = existing["clientExtensions"]
    return details


def trailing_protective_details(existing, distance):
    existing = existing or {}
    if existing.get("triggerCondition", "DEFAULT") not in {"DEFAULT", "TRIGGER_DEFAULT"}:
        raise SafetyError("Cannot replace a protective order with a non-default trigger")
    tif = existing.get("timeInForce", "GTC")
    if tif not in {"GTC", "GFD", "GTD"}:
        raise SafetyError("Unsupported protective order time-in-force")
    details = {"distance": str(distance), "timeInForce": tif}
    if tif == "GTD" and existing.get("gtdTime"):
        details["gtdTime"] = existing["gtdTime"]
    if existing.get("clientExtensions") is not None:
        details["clientExtensions"] = existing["clientExtensions"]
    return details


class TradingService:
    def __init__(self, client: OANDAClient):
        self.client = client
        self.instruments = Instruments(client)
        self.orders = Orders(client, self.instruments)
        self.mutation_tokens = MutationTokenStore(client.settings.confirmation_ttl_seconds)
        self.journal = ActionJournal(action_journal_path_from_env(client.settings))

    @staticmethod
    def _mutation_fingerprint(tool: str, data: dict) -> str:
        return json.dumps({"tool": tool, "data": data}, sort_keys=True, separators=(",", ":"))

    def _safe_append_error_journal(
        self,
        *,
        bot: str,
        tool: str,
        reason: str,
        instrument: str | None,
        target_ids: list[str],
        classification: ClassificationResult,
        transaction_ids: list[str],
        error: Exception,
        detail: str,
    ) -> None:
        """Best-effort error-path journal append; never masks BrokerError / UnknownMutation."""
        err_status = "unknown_mutation" if isinstance(error, UnknownMutation) else "partial_error"
        try:
            self.journal.append(
                timestamp=self.orders.clock(),
                bot=bot,
                tool=tool,
                reason=reason,
                instrument=instrument,
                target_ids=target_ids,
                classification=classification,
                transaction_ids=transaction_ids,
                status=err_status,
                error=detail,
            )
        except OSError as journal_err:
            log.warning(
                "action_journal_append_failed tool=%s status=%s error=%s",
                tool,
                err_status,
                type(journal_err).__name__,
            )

    def _gate_mutation(
        self,
        *,
        tool: str,
        fingerprint: str,
        classification: ClassificationResult,
        reason: str | None,
        bot: str | None,
        prepare_only: bool,
        confirmation_token: str | None,
        autonomous: bool,
    ) -> tuple[dict | None, bool, str | None, str]:
        """Enforce OANDA_AUTONOMY gate before executing a mutation.

        Returns (prepare_response_or_None, is_autonomous, validated_reason, resolved_bot).
        """
        settings = self.client.settings
        now = self.orders.clock()
        resolved_bot = resolve_bot_name(settings, bot)

        if prepare_only:
            token, expiry = self.mutation_tokens.issue(tool, fingerprint, now)
            return (
                {
                    "status": "awaiting confirmation",
                    "tool": tool,
                    "classification": classification.classification,
                    "classification_details": list(classification.reasons),
                    "before": classification.before,
                    "after": classification.after,
                    "confirmation_token": token,
                    "expires_at": format_rfc3339(expiry),
                    "confirmation_required": (
                        "Show the before/after details and obtain explicit owner approval before "
                        f"re-calling {tool} with confirmation_token."
                    ),
                },
                False,
                None,
                resolved_bot,
            )

        if confirmation_token is not None:
            self.mutation_tokens.consume(confirmation_token, tool, fingerprint, now)
            return None, False, None, resolved_bot

        if settings.autonomy == "off":
            if autonomous:
                raise SafetyError(
                    "Autonomous execution is disabled (OANDA_AUTONOMY=off); "
                    "obtain explicit owner approval first"
                )
            return None, False, None, resolved_bot

        # OANDA_AUTONOMY == "protective"
        if classification.classification != "protective":
            detail = "; ".join(classification.reasons) or "could not prove protective effect"
            raise SafetyError(
                f"Action classified as {classification.classification} ({detail}); "
                "requires owner approval. Call with prepare_only=true to generate a "
                "confirmation_token, obtain explicit owner approval, then re-call with "
                "confirmation_token."
            )
        clean_reason = validate_reason(reason)
        return None, True, clean_reason, resolved_bot

    async def get_action_journal(
        self,
        limit: int = 50,
        bot: str | None = None,
        instrument: str | None = None,
        tool: str | None = None,
        start: str | datetime | None = None,
        end: str | datetime | None = None,
    ) -> dict:
        canonical_instrument = None
        if instrument is not None:
            canonical_instrument = (await self.instruments.resolve(instrument))[0].name
        return self.journal.read(
            limit=limit,
            bot=bot,
            instrument=canonical_instrument,
            tool=tool,
            start=start,
            end=end,
        )

    async def get_price(self, instrument=None):
        spec, note = await self.instruments.resolve(instrument)
        result = await price(self.client, spec)
        result.pop("home_conversions")
        result["alias_note"] = note
        return result

    async def get_candles(self, query: CandleQuery):
        spec, note = await self.instruments.resolve(query.instrument)
        result = await candles(self.client, spec, query)
        result["alias_note"] = note
        return result

    async def get_instruments(self, instrument=None):
        if instrument is not None:
            spec, note = await self.instruments.resolve(instrument)
            return {"instruments": [spec.model_dump(mode="json")], "alias_note": note}
        return {"instruments": [s.model_dump(mode="json") for s in await self.instruments.all()]}

    async def get_account(self):
        raw = (await self.client.get("/summary"))["account"]
        fields = {
            "id": "id",
            "currency": "currency",
            "balance": "balance",
            "nav": "NAV",
            "unrealized_pl": "unrealizedPL",
            "realized_pl": "pl",
            "margin_used": "marginUsed",
            "margin_available": "marginAvailable",
            "open_trade_count": "openTradeCount",
            "open_position_count": "openPositionCount",
            "pending_order_count": "pendingOrderCount",
        }
        return {name: raw.get(key) for name, key in fields.items()}

    async def get_orders(self, instrument=None):
        name = None
        if instrument is not None:
            name = (await self.instruments.resolve(instrument))[0].name
        rows = (await self.client.get("/pendingOrders"))["orders"]
        normalized, trades = [], {}
        for item in rows:
            instrument_name, units = item.get("instrument"), item.get("units")
            # OANDA dependent exits have a tradeID, not instrument/units fields.
            if instrument_name is None and item.get("tradeID"):
                trade_id = broker_id(item["tradeID"])
                if trade_id not in trades:
                    trades[trade_id] = (await self.client.get(f"/trades/{trade_id}"))["trade"]
                trade = trades[trade_id]
                instrument_name = trade["instrument"]
                if units is None and trade.get("currentUnits"):
                    units = str(-dec(trade["currentUnits"]))
            if name is not None and instrument_name != name:
                continue
            normalized.append(
                {
                    "id": item["id"],
                    "instrument": instrument_name,
                    "type": item["type"],
                    "state": item.get("state", "PENDING"),
                    "units": units,
                    "direction": ("buy" if dec(units) > 0 else "sell") if units else None,
                    "price": item.get("price"),
                    "price_bound": item.get("priceBound"),
                    "time_in_force": item.get("timeInForce"),
                    "expires_at": item.get("gtdTime"),
                    "created_at": item.get("createTime"),
                    "take_profit": item.get("takeProfitOnFill"),
                    "stop_loss": item.get("stopLossOnFill"),
                    "trailing_stop": item.get("trailingStopLossOnFill"),
                    "distance": item.get("distance"),
                    "trailing_stop_value": item.get("trailingStopValue"),
                    "trade_id": item.get("tradeID"),
                }
            )
        return {"orders": normalized}

    async def get_positions(self, instrument=None):
        name = None
        if instrument is not None:
            name = (await self.instruments.resolve(instrument))[0].name
        rows = (await self.client.get("/openPositions"))["positions"]
        return {
            "positions": [
                {
                    "instrument": item["instrument"],
                    "unrealized_pl": item["unrealizedPL"],
                    **{
                        side: {
                            "units": item[side]["units"],
                            "average_price": item[side].get("averagePrice"),
                            "unrealized_pl": item[side].get("unrealizedPL", "0"),
                            "trade_ids": item[side].get("tradeIDs", []),
                        }
                        for side in ("long", "short")
                    },
                }
                for item in rows
                if name is None or item["instrument"] == name
            ]
        }

    async def get_risk_snapshot(self):
        account = (await self.client.get("/summary"))["account"]
        raw_trades = await self.client.get("/openTrades")
        open_trades = raw_trades.get("trades", [])
        if not isinstance(open_trades, list):
            raise SafetyError("Malformed broker /openTrades response")
        raw_pending = await self.client.get("/pendingOrders")
        pending_orders = raw_pending.get("orders", [])
        if not isinstance(pending_orders, list):
            raise SafetyError("Malformed broker /pendingOrders response")
        return await compute_risk_snapshot(
            self.client,
            account=account,
            open_trades=open_trades,
            pending_orders=pending_orders,
            settings=self.client.settings,
        )

    async def get_daily_summary(
        self,
        start: str | datetime | None = None,
        end: str | datetime | None = None,
        bot: str | None = None,
        strategy: str | None = None,
    ):
        settings = self.client.settings
        now = self.orders.clock()
        if start is None and end is None:
            start_utc, end_utc, window_kind = default_summary_window(
                now, settings.daily_loss_reset_tz, settings.daily_loss_reset_hour
            )
        elif start is None:
            raise SafetyError("end requires start")
        else:
            start_utc = parse_utc_timestamp(start, "start")
            end_utc = parse_utc_timestamp(end, "end") if end is not None else now.astimezone(UTC)
            if start_utc >= end_utc:
                raise SafetyError("start must be before end")
            window_kind = "custom"

        raw_account = (await self.client.get("/summary"))["account"]
        account_fields = {
            "currency": "currency",
            "balance": "balance",
            "nav": "NAV",
            "unrealized_pl": "unrealizedPL",
            "realized_pl": "pl",
            "margin_used": "marginUsed",
            "margin_available": "marginAvailable",
            "open_trade_count": "openTradeCount",
            "open_position_count": "openPositionCount",
            "pending_order_count": "pendingOrderCount",
        }
        sanitized_account = {name: raw_account.get(key) for name, key in account_fields.items()}
        open_positions = (await self.get_positions())["positions"]
        raw_pending_orders = (await self.client.get("/pendingOrders")).get("orders", [])
        raw_open_trades = (await self.client.get("/openTrades")).get("trades", [])
        pending_orders = (await self.get_orders())["orders"]
        risk_snapshot = await compute_risk_snapshot(
            self.client,
            account=raw_account,
            open_trades=raw_open_trades if isinstance(raw_open_trades, list) else [],
            pending_orders=raw_pending_orders if isinstance(raw_pending_orders, list) else [],
            settings=settings,
        )
        pnl = await fetch_period_pnl(
            self.client,
            start_utc,
            end_utc,
            fail_on_truncation=False,
            bot=bot,
            strategy=strategy,
        )

        current_day_start = trading_day_start(
            now, settings.daily_loss_reset_tz, settings.daily_loss_reset_hour
        )
        raw_unrealized = raw_account.get("unrealizedPL")
        unrealized_pl = dec(raw_unrealized) if raw_unrealized is not None else Decimal("0")
        daily_loss_truncated = False
        is_tag_filtered = bot is not None or strategy is not None
        if window_kind == "current_session" and not is_tag_filtered:
            daily_loss_used = compute_daily_loss(
                pnl["net_realized_pl"], unrealized_pl, settings.daily_loss_mode
            )
            daily_loss_truncated = pnl["truncated"]
        elif settings.max_daily_loss is not None:
            live_pnl = await fetch_period_pnl(
                self.client, current_day_start, now, fail_on_truncation=False
            )
            daily_loss_used = compute_daily_loss(
                live_pnl["net_realized_pl"], unrealized_pl, settings.daily_loss_mode
            )
            daily_loss_truncated = live_pnl["truncated"]
        else:
            daily_loss_used = None

        daily_loss_remaining = (
            max(Decimal("0"), settings.max_daily_loss - daily_loss_used)
            if settings.max_daily_loss is not None and daily_loss_used is not None
            else None
        )
        open_instruments = extract_open_instruments(open_positions)
        pending_entry_instruments = extract_pending_entry_instruments(pending_orders)
        guardrails = {
            "allowed_instruments": (
                list(settings.allowed_instruments)
                if settings.allowed_instruments is not None
                else None
            ),
            "max_open_positions": settings.max_open_positions,
            "max_open_positions_include_pending": settings.max_open_positions_include_pending,
            "open_positions_count": len(open_instruments),
            "pending_entry_instruments_count": len(pending_entry_instruments),
            "max_risk_per_trade": str(settings.max_risk_per_trade),
            "max_units": str(settings.max_units),
            "max_exposure": str(settings.max_exposure),
            "max_daily_loss": (
                str(settings.max_daily_loss) if settings.max_daily_loss is not None else None
            ),
            "daily_loss_mode": settings.daily_loss_mode,
            "daily_loss_include_prospective": settings.daily_loss_include_prospective,
            "daily_loss_used": str(daily_loss_used) if daily_loss_used is not None else None,
            "daily_loss_remaining": (
                str(daily_loss_remaining) if daily_loss_remaining is not None else None
            ),
            "daily_loss_window_start": format_rfc3339(current_day_start),
            "max_total_open_risk": (
                str(settings.max_total_open_risk)
                if settings.max_total_open_risk is not None
                else None
            ),
            "max_total_open_risk_pct_nav": (
                str(settings.max_total_open_risk_pct_nav)
                if settings.max_total_open_risk_pct_nav is not None
                else None
            ),
            "total_open_risk": str(risk_snapshot["total_open_risk"]),
            "total_open_risk_pct_nav": (
                str(risk_snapshot["total_open_risk_pct_nav"])
                if risk_snapshot["total_open_risk_pct_nav"] is not None
                else None
            ),
            "open_risk_effective_cap": (
                str(risk_snapshot["caps"]["effective_cap"])
                if risk_snapshot["caps"]["effective_cap"] is not None
                else None
            ),
            "open_risk_headroom": (
                str(risk_snapshot["caps"]["headroom"])
                if risk_snapshot["caps"]["headroom"] is not None
                else None
            ),
            "has_unprotected_trades": risk_snapshot["has_unprotected"],
            "unprotected_trades_count": len(risk_snapshot["unprotected_trades"]),
            "unprotected_pending_orders_count": len(risk_snapshot["unprotected_pending_orders"]),
            "unprotected_trades": risk_snapshot["unprotected_trades"],
        }
        realized = {
            "trading_pl": str(pnl["trading_pl"]),
            "financing": str(pnl["financing"]),
            "commission": str(pnl["commission"]),
            "guaranteed_execution_fee": str(pnl["guaranteed_execution_fee"]),
            "dividend_adjustment": str(pnl["dividend_adjustment"]),
            "net_realized_pl": str(pnl["net_realized_pl"]),
            "fill_count": pnl["fill_count"],
            "opening_fills": pnl["opening_fills"],
            "closing_fills": pnl["closing_fills"],
            "winning_closes": pnl["winning_closes"],
            "losing_closes": pnl["losing_closes"],
        }
        return {
            "window": {
                "start": format_rfc3339(start_utc),
                "end": format_rfc3339(end_utc),
                "tz": settings.daily_loss_reset_tz,
                "reset_hour": settings.daily_loss_reset_hour,
                "kind": window_kind,
            },
            "account": sanitized_account,
            "realized": realized,
            "fills": pnl["fills"],
            "open_positions": open_positions,
            "pending_orders": pending_orders,
            "guardrails": guardrails,
            "truncated": bool(pnl["truncated"] or daily_loss_truncated),
        }

    async def modify_order(
        self,
        order_id,
        entry_price=None,
        take_profit=None,
        stop_loss=None,
        expires_at: datetime | None = None,
        *,
        prepare_only: bool = False,
        confirmation_token: str | None = None,
        autonomous: bool = False,
    ):
        if not prepare_only:
            mutation_allowed(self.client.settings)
        broker_id(order_id)
        if all(v is None for v in (entry_price, take_profit, stop_loss, expires_at)):
            raise SafetyError("Specify at least one amendment")
        async with self.orders.lock:
            original = (await self.client.get(f"/orders/{order_id}"))["order"]
            if original.get("state") != "PENDING" or original["type"] not in {"LIMIT", "STOP"}:
                raise SafetyError("Only pending entry LIMIT/STOP orders can be amended")
            if original.get("guaranteedStopLossOnFill") or original.get("trailingStopLossOnFill"):
                raise SafetyError(
                    "Guaranteed/trailing stop amendments are unsupported; do not drop protection"
                )
            if original.get("triggerCondition", "DEFAULT") != "DEFAULT":
                raise SafetyError("Only DEFAULT-trigger entry orders can be amended safely")
            for exit_name in ("stopLossOnFill", "takeProfitOnFill"):
                exit_ = original.get(exit_name)
                if exit_ and (not exit_.get("price") or exit_.get("distance") is not None):
                    raise SafetyError("Only price-based protective exits can be amended")
            old_stop = (original.get("stopLossOnFill") or {}).get("price")
            old_take = (original.get("takeProfitOnFill") or {}).get("price")
            stop_value = stop_loss if stop_loss is not None else old_stop
            take_value = take_profit if take_profit is not None else old_take
            if stop_value is None:
                raise SafetyError("Amendment requires a protective stop price")
            units = dec(original["units"])
            intent = OrderIntent(
                instrument=original["instrument"],
                direction="buy" if units > 0 else "sell",
                order_type=original["type"].lower(),
                entry=Absolute(price=entry_price if entry_price is not None else original["price"]),
                stop_loss=Absolute(price=stop_value),
                take_profit=Absolute(price=take_value) if take_value is not None else None,
                size=UnitsSize(kind="units", units=abs(units)),
                expires_at=expires_at,
            )
            payload, preview = await self.orders.build(intent, original=original)
            order = payload["order"]
            for key, changed, previous in (
                ("entry", entry_price, original["price"]),
                ("stop_loss", stop_loss, old_stop),
                ("take_profit", take_profit, old_take),
            ):
                if changed is None and previous is not None and preview[key] != dec(previous):
                    raise SafetyError(
                        f"Unchanged {key} cannot be represented at instrument precision"
                    )
            for exit_name in ("stopLossOnFill", "takeProfitOnFill"):
                if exit_name in order:
                    order[exit_name] = protective_details(
                        original.get(exit_name), order[exit_name]["price"]
                    )
                    require_valid_expiry(order[exit_name], self.orders.clock())
            require_valid_expiry(order, self.orders.clock())
            require_valid_expiry(
                {**original, "timeInForce": pending_time_in_force(original)}, self.orders.clock()
            )
            classification = ClassificationResult(
                classification="risk_increasing",
                reasons=("amending a pending entry order requires owner approval",),
                before=[
                    {
                        "order_id": order_id,
                        "entry": original["price"],
                        "stop_loss": old_stop,
                        "take_profit": old_take,
                    }
                ],
                after=[
                    {
                        "order_id": order_id,
                        "entry": str(preview["entry"]),
                        "stop_loss": str(preview["stop_loss"]),
                        "take_profit": (
                            str(preview["take_profit"])
                            if preview["take_profit"] is not None
                            else None
                        ),
                    }
                ],
            )
            fp = self._mutation_fingerprint(
                "modify_order",
                {
                    "order_id": order_id,
                    "entry": str(preview["entry"]),
                    "stop_loss": str(preview["stop_loss"]),
                    "take_profit": (
                        str(preview["take_profit"]) if preview["take_profit"] is not None else None
                    ),
                    "expires_at": order.get("gtdTime"),
                },
            )
            prep, _, _, _ = self._gate_mutation(
                tool="modify_order",
                fingerprint=fp,
                classification=classification,
                reason=None,
                bot=None,
                prepare_only=prepare_only,
                confirmation_token=confirmation_token,
                autonomous=autonomous,
            )
            if prep is not None:
                return {**prep, "validated_preview": preview}
            scope = ("entry", order["instrument"])
            async with self.orders.write_guard(scope):
                raw = await self.client.mutate("PUT", f"/orders/{order_id}", payload)
                result = execution_result(raw, order, replaced_id=order_id)
                self.orders.record_outcome(scope, result)
            return {
                **result,
                "amended_order_id": order_id,
                "replacement_order_id": result["order_id"],
                "validated_preview": preview,
            }

    async def cancel_order(
        self,
        order_id=None,
        all_orders=False,
        instrument=None,
        *,
        reason: str | None = None,
        bot: str | None = None,
        prepare_only: bool = False,
        confirmation_token: str | None = None,
        autonomous: bool = False,
    ):
        if not prepare_only:
            mutation_allowed(self.client.settings)
        if bool(order_id) == bool(all_orders):
            raise SafetyError("Specify exactly one order_id OR all_orders=true explicitly")
        if instrument is not None and not all_orders:
            raise SafetyError("Instrument filter only applies to all_orders=true")
        need_live_classify = (
            self.client.settings.autonomy == "protective"
            or prepare_only
            or autonomous
            or confirmation_token is not None
        )
        canonical_instrument = None
        if instrument is not None:
            canonical_instrument = (await self.instruments.resolve(instrument))[0].name
        live_orders_raw: list[dict] = []
        if order_id:
            ids = [broker_id(order_id)]
            if need_live_classify:
                live_order = (await self.client.get(f"/orders/{ids[0]}"))["order"]
                live_orders_raw = [live_order]
                canonical_instrument = live_order.get("instrument")
        else:
            normalized_orders = (await self.get_orders(instrument))["orders"]
            ids = [broker_id(o["id"]) for o in normalized_orders]
            if need_live_classify:
                live_orders_raw = [
                    {
                        "id": o["id"],
                        "type": o["type"],
                        "state": o.get("state", "PENDING"),
                        "instrument": o.get("instrument"),
                        "units": o.get("units"),
                        "price": o.get("price"),
                        "tradeID": o.get("trade_id"),
                    }
                    for o in normalized_orders
                ]
        results = []
        async with self.orders.lock:
            is_autonomous = False
            validated_reason: str | None = None
            resolved_bot = resolve_bot_name(self.client.settings, bot)
            classification = (
                classify_cancel_orders(live_orders_raw)
                if need_live_classify
                else ClassificationResult("unknown", ())
            )
            if need_live_classify:
                fp = self._mutation_fingerprint(
                    "cancel_order",
                    {
                        "ids": sorted(ids),
                        "all_orders": bool(all_orders),
                        "instrument": canonical_instrument,
                    },
                )
                prep, is_autonomous, validated_reason, resolved_bot = self._gate_mutation(
                    tool="cancel_order",
                    fingerprint=fp,
                    classification=classification,
                    reason=reason,
                    bot=bot,
                    prepare_only=prepare_only,
                    confirmation_token=confirmation_token,
                    autonomous=autonomous,
                )
                if prep is not None:
                    return prep
            # Hold the same lock as write_guard so no other call can add a reservation
            # between checking all selected orders and sending the first cancel.
            for id_ in ids:
                try:
                    self.orders.require_resolved(("cancel", id_))
                except SafetyError as error:
                    raise SafetyError(f"Cancellation blocked for order {id_}. {error}") from None
            for id_ in ids:
                scope = ("cancel", id_)
                try:
                    async with self.orders.write_guard(scope):
                        raw = await self.client.mutate("PUT", f"/orders/{id_}/cancel")
                        cancelled = transaction(raw, "orderCancelTransaction")
                        rejected = transaction(raw, "orderCancelRejectTransaction")
                        status = "unknown"
                        if cancelled and not rejected:
                            status = "cancelled"
                        elif rejected and not cancelled:
                            status = "rejected"
                        result = {
                            "order_id": id_,
                            "status": status,
                            "transaction_id": transaction_id((cancelled or rejected).get("id")),
                            **result_details(raw, reconcile=status == "unknown"),
                        }
                        self.orders.record_outcome(scope, result)
                    results.append(result)
                    if status != "cancelled":
                        break
                except (BrokerError, SafetyError) as error:
                    if is_autonomous:
                        tx_ids = [r["transaction_id"] for r in results if r.get("transaction_id")]
                        self._safe_append_error_journal(
                            bot=resolved_bot,
                            tool="cancel_order",
                            reason=validated_reason or "",
                            instrument=canonical_instrument,
                            target_ids=ids,
                            classification=classification,
                            transaction_ids=tx_ids,
                            error=error,
                            detail=f"{type(error).__name__} on order {id_}: {error}",
                        )
                    raise BrokerError(
                        f"Cancel failed/unknown for {id_}; previously processed IDs: "
                        f"{[r['order_id'] for r in results]}; {error}"
                    ) from None
            response = {
                "cancelled": [result for result in results if result["status"] == "cancelled"],
                "results": results,
                "unattempted_order_ids": ids[len(results) :],
            }
            if is_autonomous:
                tx_ids = [r["transaction_id"] for r in results if r.get("transaction_id")]
                journal_status = (
                    "cancelled"
                    if results and all(r["status"] == "cancelled" for r in results)
                    else "partial_or_rejected"
                )
                entry = self.journal.append(
                    timestamp=self.orders.clock(),
                    bot=resolved_bot,
                    tool="cancel_order",
                    reason=validated_reason or "",
                    instrument=canonical_instrument,
                    target_ids=ids,
                    classification=classification,
                    transaction_ids=tx_ids,
                    status=journal_status,
                )
                response["autonomy"] = {
                    "mode": self.client.settings.autonomy,
                    "executed_autonomously": True,
                    "classification": classification.classification,
                    "classification_details": list(classification.reasons),
                    "bot": resolved_bot,
                    "reason": validated_reason,
                    "journal_entry_id": entry["id"],
                }
            return response

    async def modify_position(
        self,
        instrument,
        stop_loss=None,
        take_profit=None,
        side=None,
        trailing_stop_pips=None,
        remove_trailing_stop: bool = False,
        *,
        reason: str | None = None,
        bot: str | None = None,
        prepare_only: bool = False,
        confirmation_token: str | None = None,
        autonomous: bool = False,
    ):
        if not prepare_only:
            mutation_allowed(self.client.settings)
        if (
            stop_loss is None
            and take_profit is None
            and trailing_stop_pips is None
            and not remove_trailing_stop
        ):
            raise SafetyError(
                "Specify stop_loss, take_profit, trailing_stop_pips, and/or remove_trailing_stop"
            )
        if trailing_stop_pips is not None and remove_trailing_stop:
            raise SafetyError("Cannot specify both trailing_stop_pips and remove_trailing_stop")
        if side not in (None, "long", "short"):
            raise SafetyError("side must be long or short")
        async with self.orders.lock:
            spec, _ = await self.instruments.resolve(instrument)
            new_trailing_distance = (
                resolve_trailing_distance(trailing_stop_pips, spec)
                if trailing_stop_pips is not None
                else None
            )
            rounded_stop_req = (
                round_price(dec(stop_loss), spec.display_precision)
                if stop_loss is not None
                else None
            )
            rounded_take_req = (
                round_price(dec(take_profit), spec.display_precision)
                if take_profit is not None
                else None
            )
            quote = await price(self.client, spec, self.orders.clock())
            require_fresh(quote, self.orders.clock(), self.client.settings.stale_data_seconds)
            account = (await self.client.get("/summary"))["account"]
            position = (await self.client.get(f"/positions/{spec.name}"))["position"]
            ids = [
                broker_id(t)
                for s in ("long", "short")
                if side is None or s == side
                for t in position[s].get("tradeIDs", [])
            ]
            if not ids:
                raise SafetyError("No open trades for selected position/side")
            # Validate every trade before any write. Subsequent broker failures are not atomic.
            updates, live_trades, total_risk = [], [], Decimal(0)
            for id_ in ids:
                trade = (await self.client.get(f"/trades/{id_}"))["trade"]
                if "id" not in trade:
                    trade = {**trade, "id": id_}
                live_trades.append(trade)
                if trade.get("state") != "OPEN" or trade["instrument"] != spec.name:
                    raise SafetyError("Position changed; refetch before modifying")
                units = dec(trade["currentUnits"])
                sign = 1 if units > 0 else -1
                current = quote["bid"] if units > 0 else quote["ask"]
                existing_stop = trade.get("stopLossOrder") or {}
                existing_take = trade.get("takeProfitOrder") or {}
                existing_trailing = trade.get("trailingStopLossOrder") or {}
                if stop_loss is not None and trade.get("guaranteedStopLossOrder"):
                    raise SafetyError("Cannot replace a guaranteed stop")
                if remove_trailing_stop and not existing_trailing:
                    raise SafetyError(f"Trade {id_} has no trailing stop to remove")
                stop = rounded_stop_req if stop_loss is not None else existing_stop.get("price")
                take = rounded_take_req if take_profit is not None else existing_take.get("price")
                has_trailing_after = (
                    False
                    if remove_trailing_stop
                    else (new_trailing_distance is not None or bool(existing_trailing))
                )
                if stop is None and not has_trailing_after:
                    if remove_trailing_stop:
                        raise SafetyError(
                            "Cannot remove trailing stop unless a fixed stop-loss remains"
                        )
                    raise SafetyError("Every open trade requires a protective stop")
                stop = round_price(dec(stop), spec.display_precision) if stop is not None else None
                take = round_price(dec(take), spec.display_precision) if take is not None else None
                if stop is not None and (stop <= 0 or (current - stop) * sign <= 0):
                    raise SafetyError("Stop is crossed or on the wrong side of current market")
                if take is not None and (take <= 0 or (take - current) * sign <= 0):
                    raise SafetyError(
                        "Take profit is crossed or on the wrong side of current market"
                    )
                trade_entry = dec(trade["price"])
                stop_losses_per_unit: list[Decimal] = []
                if stop is not None:
                    stop_losses_per_unit.append(max((trade_entry - stop) * sign, Decimal(0)))
                if has_trailing_after:
                    if new_trailing_distance is not None:
                        trigger = current - sign * new_trailing_distance
                        if trigger <= 0:
                            raise SafetyError("Trailing stop trigger must be positive")
                    elif existing_trailing.get("trailingStopValue") is not None:
                        trigger = dec(existing_trailing["trailingStopValue"])
                    elif existing_trailing.get("distance") is not None:
                        trigger = current - sign * dec(existing_trailing["distance"])
                    else:
                        raise SafetyError("Existing trailing stop lacks trigger/distance")
                    stop_losses_per_unit.append(max((trade_entry - trigger) * sign, Decimal(0)))
                total_risk += min(stop_losses_per_unit) * abs(units)
                body: dict = {}
                if stop_loss is not None:
                    body["stopLoss"] = protective_details(existing_stop, stop)
                if take_profit is not None:
                    body["takeProfit"] = protective_details(existing_take, take)
                if new_trailing_distance is not None:
                    body["trailingStopLoss"] = trailing_protective_details(
                        existing_trailing, new_trailing_distance
                    )
                elif remove_trailing_stop:
                    body["trailingStopLoss"] = None
                for details in body.values():
                    if details is not None:
                        require_valid_expiry(details, self.orders.clock())
                updates.append((id_, body))
            total_risk *= conversion(quote, spec, account, "accountLoss")
            if total_risk > self.client.settings.max_risk_per_trade:
                raise SafetyError("Amended position risk exceeds MAX_RISK_PER_TRADE")

            classification = classify_modify_position(
                live_trades,
                spec.name,
                stop_loss=rounded_stop_req,
                take_profit=rounded_take_req,
                trailing_distance=new_trailing_distance,
                remove_trailing_stop=remove_trailing_stop,
                quote=quote,
            )
            fp = self._mutation_fingerprint(
                "modify_position",
                {
                    "instrument": spec.name,
                    "side": side,
                    "stop_loss": str(rounded_stop_req) if rounded_stop_req is not None else None,
                    "take_profit": str(rounded_take_req) if rounded_take_req is not None else None,
                    "trailing_distance": (
                        str(new_trailing_distance) if new_trailing_distance is not None else None
                    ),
                    "remove_trailing_stop": bool(remove_trailing_stop),
                    "trade_ids": sorted(ids),
                },
            )
            prep, is_autonomous, validated_reason, resolved_bot = self._gate_mutation(
                tool="modify_position",
                fingerprint=fp,
                classification=classification,
                reason=reason,
                bot=bot,
                prepare_only=prepare_only,
                confirmation_token=confirmation_token,
                autonomous=autonomous,
            )
            if prep is not None:
                return {**prep, "instrument": spec.name, "risk_amount": total_risk}

            results = []
            for id_, body in updates:
                scope = ("protect", id_)
                try:
                    require_fresh(
                        quote, self.orders.clock(), self.client.settings.stale_data_seconds
                    )
                    for details in body.values():
                        if details is not None:
                            require_valid_expiry(details, self.orders.clock())
                    async with self.orders.write_guard(scope):
                        raw = await self.client.mutate("PUT", f"/trades/{id_}/orders", body)
                        result = protective_result(raw, id_, body)
                        self.orders.record_outcome(scope, result)
                    results.append(result)
                    if result["reconciliation_required"]:
                        break
                except (BrokerError, SafetyError) as error:
                    if is_autonomous:
                        tx_ids = [
                            tx_id
                            for r in results
                            for tx_id in (r.get("exit_transaction_ids") or {}).values()
                            if tx_id
                        ]
                        self._safe_append_error_journal(
                            bot=resolved_bot,
                            tool="modify_position",
                            reason=validated_reason or "",
                            instrument=spec.name,
                            target_ids=ids,
                            classification=classification,
                            transaction_ids=tx_ids,
                            error=error,
                            detail=f"{type(error).__name__} on trade {id_}: {error}",
                        )
                    raise BrokerError(
                        f"Protective update failed/unknown for {id_}; processed trade IDs: "
                        f"{[r['trade_id'] for r in results]}; {error}"
                    ) from None
            response = {
                "updated_trades": [
                    result for result in results if not result["reconciliation_required"]
                ],
                "results": results,
                "unattempted_trade_ids": [id_ for id_, _ in updates[len(results) :]],
                "risk_amount": total_risk,
            }
            if is_autonomous:
                tx_ids = [
                    tx_id
                    for r in results
                    for tx_id in (r.get("exit_transaction_ids") or {}).values()
                    if tx_id
                ]
                journal_status = (
                    "updated"
                    if results and all(not r["reconciliation_required"] for r in results)
                    else "reconciliation_required"
                )
                entry = self.journal.append(
                    timestamp=self.orders.clock(),
                    bot=resolved_bot,
                    tool="modify_position",
                    reason=validated_reason or "",
                    instrument=spec.name,
                    target_ids=ids,
                    classification=classification,
                    transaction_ids=tx_ids,
                    status=journal_status,
                )
                response["autonomy"] = {
                    "mode": self.client.settings.autonomy,
                    "executed_autonomously": True,
                    "classification": classification.classification,
                    "classification_details": list(classification.reasons),
                    "bot": resolved_bot,
                    "reason": validated_reason,
                    "journal_entry_id": entry["id"],
                }
            return response

    async def close_position(
        self,
        instrument,
        side,
        units="ALL",
        *,
        reason: str | None = None,
        bot: str | None = None,
        prepare_only: bool = False,
        confirmation_token: str | None = None,
        autonomous: bool = False,
    ):
        if not prepare_only:
            mutation_allowed(self.client.settings)
        if side not in ("long", "short", "both"):
            raise SafetyError("side must be long, short or both")
        if side == "both" and units.upper() != "ALL":
            raise SafetyError("Closing both sides requires explicit units=ALL")
        async with self.orders.lock:
            spec, _ = await self.instruments.resolve(instrument)
            position = (await self.client.get(f"/positions/{spec.name}"))["position"]
            body, expected_units, available_by_side, target_ids = {}, {}, {}, []
            for selected in ("long", "short") if side == "both" else (side,):
                available = abs(dec(position[selected]["units"]))
                if available == 0:
                    if side == "both":
                        continue
                    raise SafetyError("Selected side has no open units")
                if units.upper() == "ALL":
                    resolved = "ALL"
                    quantity = available
                else:
                    try:
                        if units.endswith("%"):
                            percent = dec(units[:-1])
                            if not 0 < percent <= 100:
                                raise SafetyError("Partial percentage must be >0 and <=100")
                            quantity = available * percent / 100
                        else:
                            quantity = dec(units)
                    except ArithmeticError:
                        raise SafetyError("Invalid close quantity") from None
                    quantity = floor_units(quantity, spec.trade_units_precision)
                    if quantity <= 0 or quantity > available:
                        raise SafetyError("Close quantity rounds to zero or exceeds open units")
                    resolved = str(quantity)
                body[f"{selected}Units"] = resolved
                expected_units[selected] = quantity
                available_by_side[selected] = available
                target_ids.extend(str(t) for t in position[selected].get("tradeIDs", []))
            if not body:
                raise SafetyError("Position has no open units")

            classification = classify_close_position(spec.name, expected_units, available_by_side)
            fp = self._mutation_fingerprint(
                "close_position",
                {"instrument": spec.name, "side": side, "body": body},
            )
            prep, is_autonomous, validated_reason, resolved_bot = self._gate_mutation(
                tool="close_position",
                fingerprint=fp,
                classification=classification,
                reason=reason,
                bot=bot,
                prepare_only=prepare_only,
                confirmation_token=confirmation_token,
                autonomous=autonomous,
            )
            if prep is not None:
                return {**prep, "instrument": spec.name, "resolved_close": body}

            scope = ("close", spec.name)
            try:
                async with self.orders.write_guard(scope):
                    raw = await self.client.mutate("PUT", f"/positions/{spec.name}/close", body)
                    result = close_result(raw, body, expected_units)
                    self.orders.record_outcome(scope, result)
            except (BrokerError, SafetyError) as error:
                if is_autonomous:
                    self._safe_append_error_journal(
                        bot=resolved_bot,
                        tool="close_position",
                        reason=validated_reason or "",
                        instrument=spec.name,
                        target_ids=target_ids,
                        classification=classification,
                        transaction_ids=[],
                        error=error,
                        detail=f"{type(error).__name__}: {error}",
                    )
                raise
            if is_autonomous:
                tx_ids = [
                    side_res["transaction_id"]
                    for side_res in (result.get("sides") or {}).values()
                    if side_res.get("transaction_id")
                ]
                entry = self.journal.append(
                    timestamp=self.orders.clock(),
                    bot=resolved_bot,
                    tool="close_position",
                    reason=validated_reason or "",
                    instrument=spec.name,
                    target_ids=target_ids,
                    classification=classification,
                    transaction_ids=tx_ids,
                    status=result["status"],
                )
                result["autonomy"] = {
                    "mode": self.client.settings.autonomy,
                    "executed_autonomously": True,
                    "classification": classification.classification,
                    "classification_details": list(classification.reasons),
                    "bot": resolved_bot,
                    "reason": validated_reason,
                    "journal_entry_id": entry["id"],
                }
            return result
