"""Read tools and explicit order/position maintenance actions."""

from datetime import datetime
from decimal import Decimal

from .client import BrokerError, OANDAClient, transaction_id
from .instruments import Instruments
from .models import Absolute, CandleQuery, OrderIntent, UnitsSize
from .orders import Orders, pending_time_in_force, require_valid_expiry
from .outcomes import close_result, execution_result, protective_result, result_details, transaction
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

    async def modify_position(self, instrument, stop_loss=None, take_profit=None, side=None):
        mutation_allowed(self.client.settings)
        if stop_loss is None and take_profit is None:
            raise SafetyError("Specify stop_loss and/or take_profit price")
        if side not in (None, "long", "short"):
            raise SafetyError("side must be long or short")
        async with self.orders.lock:
            spec, _ = await self.instruments.resolve(instrument)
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
                if stop_loss is not None and (
                    trade.get("guaranteedStopLossOrder") or trade.get("trailingStopLossOrder")
                ):
                    raise SafetyError("Cannot replace a guaranteed or trailing stop")
                stop = stop_loss if stop_loss is not None else existing_stop.get("price")
                take = take_profit if take_profit is not None else existing_take.get("price")
                if stop is None:
                    raise SafetyError("Every open trade requires a protective stop")
                stop = round_price(dec(stop), spec.display_precision)
                take = round_price(dec(take), spec.display_precision) if take is not None else None
                if stop <= 0 or (current - stop) * sign <= 0:
                    raise SafetyError("Stop is crossed or on the wrong side of current market")
                if take is not None and (take <= 0 or (take - current) * sign <= 0):
                    raise SafetyError(
                        "Take profit is crossed or on the wrong side of current market"
                    )
                total_risk += max((dec(trade["price"]) - stop) * sign, Decimal(0)) * abs(units)
                body = {}
                if stop_loss is not None:
                    body["stopLoss"] = protective_details(existing_stop, stop)
                if take_profit is not None:
                    body["takeProfit"] = protective_details(existing_take, take)
                for details in body.values():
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
