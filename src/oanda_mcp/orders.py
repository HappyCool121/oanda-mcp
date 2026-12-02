"""Deterministic preparation and single-use confirmed execution.

State is process-local. One server process per account is required in v1.
"""

import asyncio
import copy
import secrets
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from .client import OANDAClient
from .instruments import Instruments
from .models import Absolute, Distance, OrderIntent, RiskReward
from .pricing import dec, price, reference, require_fresh, round_price
from .safety import SafetyError, mutation_allowed
from .sizing import calculate_size, conversion, validate_limits


def resolve_exits(intent: OrderIntent, entry: Decimal, precision: int):
    sign = Decimal(1) if intent.direction == "buy" else Decimal(-1)

    def ordinary(exit_, protective):
        if isinstance(exit_, Absolute):
            return exit_.price
        if isinstance(exit_, Distance):
            return entry + (-sign if protective else sign) * exit_.value
        return None

    stop = ordinary(intent.stop_loss, True)
    take = ordinary(intent.take_profit, False)
    if isinstance(intent.take_profit, RiskReward):
        take = entry + sign * abs(entry - stop) * intent.take_profit.ratio
    if isinstance(intent.stop_loss, RiskReward):
        stop = entry - sign * abs(take - entry) / intent.stop_loss.ratio
    stop = round_price(stop, precision)
    take = round_price(take, precision) if take is not None else None
    validate_sides(intent.direction, entry, stop, take)
    return stop, take


def validate_sides(direction, entry, stop, take):
    sign = 1 if direction == "buy" else -1
    if entry <= 0 or stop <= 0 or (entry - stop) * sign <= 0:
        raise SafetyError("Stop loss must be positive and on the protective side of entry")
    if take is not None and (take <= 0 or (take - entry) * sign <= 0):
        raise SafetyError("Take profit must be positive and on the profit side of entry")


def validate_entry(order_type, direction, entry, quote):
    if entry <= 0:
        raise SafetyError("Entry must be positive")
    current = quote["ask"] if direction == "buy" else quote["bid"]
    if order_type == "limit" and (
        (direction == "buy" and entry > current) or (direction == "sell" and entry < current)
    ):
        raise SafetyError("Limit buy must be <= ask; limit sell must be >= bid")
    if order_type == "stop" and (
        (direction == "buy" and entry < current) or (direction == "sell" and entry > current)
    ):
        raise SafetyError("Stop buy must be >= ask; stop sell must be <= bid")


@dataclass
class Prepared:
    payload: dict
    preview: dict
    expires_at: datetime
    used: bool = False


class Orders:
    def __init__(self, client: OANDAClient, instruments: Instruments, clock=None):
        self.client = client
        self.instruments = instruments
        self.settings = client.settings
        self.clock = clock or (lambda: datetime.now(UTC))
        self.tokens: dict[str, Prepared] = {}
        self.recent: dict[tuple, datetime] = {}
        self.lock = asyncio.Lock()

    def prune(self):
        now = self.clock()
        self.tokens = {
            token: value
            for token, value in self.tokens.items()
            if value.expires_at + timedelta(seconds=self.settings.duplicate_window_seconds) > now
        }
        self.recent = {key: expiry for key, expiry in self.recent.items() if expiry > now}

    @staticmethod
    def fingerprint(instrument, direction, entry):
        return instrument, direction, dec(entry)

    async def duplicate(self, instrument, direction, entry, exclude_id=None):
        self.prune()
        key = self.fingerprint(instrument, direction, entry)
        if key in self.recent:
            raise SafetyError("Duplicate logical order within duplicate window")
        raw = await self.client.get("/pendingOrders")
        for order in raw.get("orders", []):
            if order.get("id") == exclude_id or order.get("instrument") != instrument:
                continue
            if not order.get("units") or not order.get("price"):
                continue
            side = "buy" if dec(order["units"]) > 0 else "sell"
            if side == direction and dec(order["price"]) == entry:
                raise SafetyError(
                    "Duplicate live pending order for instrument, direction and price"
                )

    async def build(self, intent: OrderIntent, exclude_id=None):
        spec, alias_note = await self.instruments.resolve(intent.instrument)
        quote = await price(self.client, spec, self.clock())
        require_fresh(quote)
        account = (await self.client.get("/summary"))["account"]
        reference_used = {"kind": "executable_quote", "timestamp": quote["timestamp"]}
        if intent.order_type == "market":
            entry = quote["ask"] if intent.direction == "buy" else quote["bid"]
        elif isinstance(intent.entry, Absolute):
            entry = round_price(intent.entry.price, spec.display_precision)
            reference_used = {"kind": "absolute", "raw_price": intent.entry.price}
        else:
            entry, reference_used = await reference(self.client, spec, intent.entry)
        validate_entry(intent.order_type, intent.direction, entry, quote)
        stop, take = resolve_exits(intent, entry, spec.display_precision)
        units, risk = calculate_size(intent.size, entry, stop, spec, account, quote, self.settings)
        await self.duplicate(spec.name, intent.direction, entry, exclude_id)
        require_fresh(quote, self.clock(), self.settings.stale_data_seconds)
        signed = units if intent.direction == "buy" else -units
        order = {
            "type": intent.order_type.upper(),
            "instrument": spec.name,
            "units": str(signed),
            "positionFill": "DEFAULT",
            "timeInForce": "FOK" if intent.order_type == "market" else "GTD",
            "stopLossOnFill": {"price": str(stop), "timeInForce": "GTC"},
        }
        if take is not None:
            order["takeProfitOnFill"] = {"price": str(take), "timeInForce": "GTC"}
        if intent.order_type == "market":
            drift = self.settings.price_drift_tolerance * Decimal(1).scaleb(spec.pip_location)
            bound = entry + (drift if intent.direction == "buy" else -drift)
            if bound <= 0:
                raise SafetyError("Price bound is not positive")
            order["priceBound"] = str(round_price(bound, spec.display_precision))
        else:
            expiry = intent.expires_at or self.clock() + timedelta(
                seconds=self.settings.default_order_expiry
            )
            if expiry <= self.clock():
                raise SafetyError("Order expiry must be in the future")
            order.update(price=str(entry), gtdTime=expiry.isoformat())
        rr = abs(take - entry) / abs(entry - stop) if take is not None else None
        preview = {
            "instrument": spec.name,
            "alias_note": alias_note,
            "direction": intent.direction,
            "order_type": intent.order_type,
            "reference_used": reference_used,
            "entry": entry,
            "take_profit": take,
            "stop_loss": stop,
            "quantity": units,
            "risk_amount": risk,
            "currency": account["currency"],
            "risk_reward": rr,
            "market_price_at_prepare": quote["ask"] if intent.direction == "buy" else quote["bid"],
            "status": "awaiting confirmation",
        }
        return {"order": order}, preview

    async def prepare(self, intent: OrderIntent):
        # Preparation is read-only even with the kill switch engaged.
        payload, preview = await self.build(intent)
        token = secrets.token_urlsafe(32)
        expiry = self.clock() + timedelta(seconds=self.settings.confirmation_ttl_seconds)
        self.tokens[token] = Prepared(copy.deepcopy(payload), copy.deepcopy(preview), expiry)
        return {
            "preview": preview,
            "preview_table": preview_table(preview),
            "order_request": payload,
            "confirmation_token": token,
            "expires_at": expiry.isoformat(),
            "confirmation_required": (
                "Show the preview and obtain explicit user approval before place_order"
            ),
        }

    async def place(self, confirmation_token: str):
        mutation_allowed(self.settings)
        async with self.lock:
            self.prune()
            prepared = self.tokens.get(confirmation_token)
            if not prepared:
                raise SafetyError("Invalid or expired confirmation_token; prepare a new order")
            if prepared.used:
                raise SafetyError("Confirmation token already used; never retry it")
            if prepared.expires_at <= self.clock():
                raise SafetyError("Expired confirmation token; prepare a new order")
            # Any attempt with a valid token consumes it, including failed revalidation.
            prepared.used = True
            preview, payload = prepared.preview, prepared.payload
            spec, _ = await self.instruments.resolve(preview["instrument"])
            quote = await price(self.client, spec, self.clock())
            require_fresh(quote)
            current = quote["ask"] if preview["direction"] == "buy" else quote["bid"]
            drift = self.settings.price_drift_tolerance * Decimal(1).scaleb(spec.pip_location)
            if abs(current - preview["market_price_at_prepare"]) > drift:
                raise SafetyError(
                    "Price drift exceeds tolerance; obtain a fresh prepare and confirmation"
                )
            entry = current if preview["order_type"] == "market" else preview["entry"]
            validate_entry(preview["order_type"], preview["direction"], entry, quote)
            validate_sides(
                preview["direction"], entry, preview["stop_loss"], preview["take_profit"]
            )
            if payload["order"].get("gtdTime"):
                if datetime.fromisoformat(payload["order"]["gtdTime"]) <= self.clock():
                    raise SafetyError("Pending order expiry has passed; prepare a fresh order")
            account = (await self.client.get("/summary"))["account"]
            per_unit = abs(entry - preview["stop_loss"]) * conversion(
                quote, spec, account, "accountLoss"
            )
            validate_limits(
                preview["quantity"], entry, per_unit, spec, account, quote, self.settings
            )
            await self.duplicate(preview["instrument"], preview["direction"], preview["entry"])
            if prepared.expires_at <= self.clock():
                raise SafetyError("Expired confirmation token during revalidation; prepare again")
            require_fresh(quote, self.clock(), self.settings.stale_data_seconds)
            # Reserve before POST: a timeout is ambiguous, not permission to resubmit.
            key = self.fingerprint(preview["instrument"], preview["direction"], preview["entry"])
            self.recent[key] = self.clock() + timedelta(
                seconds=self.settings.duplicate_window_seconds
            )
            raw = await self.client.mutate("POST", "/orders", payload)
            return execution_result(raw)


def preview_table(preview: dict):
    rows = [
        (key, preview[key])
        for key in (
            "instrument",
            "direction",
            "order_type",
            "entry",
            "take_profit",
            "stop_loss",
            "quantity",
            "risk_amount",
            "currency",
            "risk_reward",
            "status",
        )
    ]
    rows.insert(3, ("reference_used", preview["reference_used"]["kind"]))
    return "| Field | Value |\n| --- | --- |\n" + "\n".join(
        f"| {key} | {value if value is not None else 'none'} |" for key, value in rows
    )


def execution_result(raw: dict):
    created = raw.get("orderCreateTransaction", {})
    fill = raw.get("orderFillTransaction", {})
    status = "unknown"
    if created:
        status = "pending"
    if fill:
        status = "filled"
    if raw.get("orderCancelTransaction"):
        status = "cancelled"
    if raw.get("orderRejectTransaction"):
        status = "rejected"
    trades = []
    if fill.get("tradeOpened"):
        trades.append(fill["tradeOpened"]["tradeID"])
    trades.extend(t["tradeID"] for t in fill.get("tradesClosed", []))
    if fill.get("tradeReduced"):
        trades.append(fill["tradeReduced"]["tradeID"])
    return {
        "status": status,
        "order_id": created.get("id") or fill.get("orderID"),
        "trade_ids": trades,
        "fill_price": fill.get("price"),
        "related_transaction_ids": raw.get("relatedTransactionIDs", []),
        "broker_response": raw,
    }
