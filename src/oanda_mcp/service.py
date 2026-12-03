"""Read tools and explicit order/position maintenance actions."""

from datetime import UTC, datetime
from decimal import Decimal

from .client import BrokerError, OANDAClient, transaction_id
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
from .safety import SafetyError, broker_id, mutation_allowed
from .sizing import conversion, floor_units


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

    async def get_daily_summary(
        self,
        start: str | datetime | None = None,
        end: str | datetime | None = None,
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
        pending_orders = (await self.get_orders())["orders"]
        pnl = await fetch_period_pnl(self.client, start_utc, end_utc, fail_on_truncation=False)

        current_day_start = trading_day_start(
            now, settings.daily_loss_reset_tz, settings.daily_loss_reset_hour
        )
        raw_unrealized = raw_account.get("unrealizedPL")
        unrealized_pl = dec(raw_unrealized) if raw_unrealized is not None else Decimal("0")
        daily_loss_truncated = False
        if window_kind == "current_session":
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
    ):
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

    async def cancel_order(self, order_id=None, all_orders=False, instrument=None):
        mutation_allowed(self.client.settings)
        if bool(order_id) == bool(all_orders):
            raise SafetyError("Specify exactly one order_id OR all_orders=true explicitly")
        if instrument is not None and not all_orders:
            raise SafetyError("Instrument filter only applies to all_orders=true")
        if order_id:
            ids = [broker_id(order_id)]
        else:
            ids = [broker_id(o["id"]) for o in (await self.get_orders(instrument))["orders"]]
        results = []
        async with self.orders.lock:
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
                    raise BrokerError(
                        f"Cancel failed/unknown for {id_}; previously processed IDs: "
                        f"{[r['order_id'] for r in results]}; {error}"
                    ) from None
        return {
            "cancelled": [result for result in results if result["status"] == "cancelled"],
            "results": results,
            "unattempted_order_ids": ids[len(results) :],
        }

    async def modify_position(
        self,
        instrument,
        stop_loss=None,
        take_profit=None,
        side=None,
        trailing_stop_pips=None,
        remove_trailing_stop: bool = False,
    ):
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
            quote = await price(self.client, spec)
            require_fresh(quote)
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
            updates, total_risk = [], Decimal(0)
            for id_ in ids:
                trade = (await self.client.get(f"/trades/{id_}"))["trade"]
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
                stop = stop_loss if stop_loss is not None else existing_stop.get("price")
                take = take_profit if take_profit is not None else existing_take.get("price")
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
                    raise BrokerError(
                        f"Protective update failed/unknown for {id_}; processed trade IDs: "
                        f"{[r['trade_id'] for r in results]}; {error}"
                    ) from None
            return {
                "updated_trades": [
                    result for result in results if not result["reconciliation_required"]
                ],
                "results": results,
                "unattempted_trade_ids": [id_ for id_, _ in updates[len(results) :]],
                "risk_amount": total_risk,
            }

    async def close_position(self, instrument, side, units="ALL"):
        mutation_allowed(self.client.settings)
        if side not in ("long", "short", "both"):
            raise SafetyError("side must be long, short or both")
        if side == "both" and units.upper() != "ALL":
            raise SafetyError("Closing both sides requires explicit units=ALL")
        async with self.orders.lock:
            spec, _ = await self.instruments.resolve(instrument)
            position = (await self.client.get(f"/positions/{spec.name}"))["position"]
            body, expected_units = {}, {}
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
            if not body:
                raise SafetyError("Position has no open units")
            scope = ("close", spec.name)
            async with self.orders.write_guard(scope):
                raw = await self.client.mutate("PUT", f"/positions/{spec.name}/close", body)
                result = close_result(raw, body, expected_units)
                self.orders.record_outcome(scope, result)
            return result
