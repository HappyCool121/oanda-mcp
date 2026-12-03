"""Deterministic preparation and single-use confirmed execution.

State is process-local. One server process per account is required in v1.
"""

import asyncio
import copy
import secrets
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal

from .autonomy import build_client_extensions, resolve_bot_name, validate_strategy
from .client import RECONCILE, BrokerError, OANDAClient, UnknownMutation
from .config import MAX_DRIFT_BOUND_PCT
from .instruments import Instruments
from .models import Absolute, OrderIntent, Size
from .outcomes import execution_result
from .pnl import compute_daily_loss, fetch_period_pnl, format_rfc3339, trading_day_start
from .pricing import dec, price, reference, require_fresh, round_price, timestamp
from .risk import compute_risk_snapshot
from .safety import SafetyError, mutation_allowed
from .sizing import calculate_size, conversion, risk_budget, validate_limits

ENTRY_ORDER_TYPES = frozenset({"LIMIT", "STOP", "MARKET_IF_TOUCHED"})

CONFIRMATION_REQUIRED = (
    "Show the preview table and obtain explicit user approval before place_order. "
    "For Orca one-tap approval: create an Orca Item with preview_table plus a fenced JSON "
    "block containing canonical_intent, reference_price, and default_max_drift_pct "
    "(or default_max_drift_pips in legacy pip mode, from approval_context), and set "
    "--status needs-you with Approve and Reject buttons. "
    "On Approve, verify the item is not already done/canceled, call "
    "prepare_order(intent=canonical_intent, reference_price=reference_price, "
    'max_drift_pct=default_max_drift_pct, approval_item_id="orca-item-<id>") '
    "(or max_drift_pips=default_max_drift_pips in legacy pip mode; reference_price is "
    "optional for fixed-price LIMIT/STOP orders) and immediately call "
    "place_order(confirmation_token=...); if re-prepare fails "
    "(drift, guardrail, or margin), place nothing and re-ask on the item."
)


def resolve_trailing_distance(distance_pips: Decimal, spec) -> Decimal:
    """Convert trailing distance in pips to price distance and validate broker bounds."""
    try:
        pips = dec(distance_pips)
    except (ArithmeticError, SafetyError):
        raise SafetyError("Trailing stop distance_pips must be a positive finite number") from None
    if pips <= 0:
        raise SafetyError("Trailing stop distance_pips must be positive")
    if (
        spec.minimum_trailing_stop_distance is None
        or spec.maximum_trailing_stop_distance is None
        or spec.minimum_trailing_stop_distance > spec.maximum_trailing_stop_distance
    ):
        raise SafetyError(
            f"Instrument {spec.name} trailing stop distance bounds unavailable or invalid; "
            "refusing unsafe trailing stop"
        )
    pip_size = Decimal(1).scaleb(spec.pip_location)
    distance = round_price(pips * pip_size, spec.display_precision)
    if distance <= 0:
        raise SafetyError("Trailing stop distance rounds to zero at instrument precision")
    if distance < spec.minimum_trailing_stop_distance:
        raise SafetyError(
            f"Trailing stop distance ({distance}, {pips} pips) is below instrument minimum "
            f"({spec.minimum_trailing_stop_distance})"
        )
    if distance > spec.maximum_trailing_stop_distance:
        raise SafetyError(
            f"Trailing stop distance ({distance}, {pips} pips) exceeds instrument maximum "
            f"({spec.maximum_trailing_stop_distance})"
        )
    return distance


def nearest_stop_distance(
    entry: Decimal, stop: Decimal | None, trailing_distance: Decimal | None
) -> Decimal:
    """Modeled stop distance from entry using whichever protective stop is nearer."""
    distances: list[Decimal] = []
    if stop is not None:
        distances.append(abs(entry - stop))
    if trailing_distance is not None:
        distances.append(trailing_distance)
    if not distances:
        raise SafetyError("Order requires a protective stop (fixed or trailing)")
    return min(distances)


def resolve_exits(
    intent: OrderIntent,
    entry: Decimal,
    precision: int,
    trailing_distance: Decimal | None = None,
):
    sign = Decimal(1) if intent.direction == "buy" else Decimal(-1)

    def ordinary(exit_, protective):
        if isinstance(exit_, Absolute):
            return exit_.price
        if exit_ is not None and exit_.kind == "distance":
            return entry + (-sign if protective else sign) * exit_.value
        return None

    stop = ordinary(intent.stop_loss, True) if intent.stop_loss is not None else None
    take = ordinary(intent.take_profit, False)
    if intent.take_profit is not None and intent.take_profit.kind == "risk_reward":
        stop_dist = nearest_stop_distance(
            entry,
            round_price(stop, precision) if stop is not None else None,
            trailing_distance,
        )
        take = entry + sign * stop_dist * intent.take_profit.ratio
    if intent.stop_loss is not None and intent.stop_loss.kind == "risk_reward":
        stop = entry - sign * abs(take - entry) / intent.stop_loss.ratio
    stop = round_price(stop, precision) if stop is not None else None
    take = round_price(take, precision) if take is not None else None
    validate_sides(intent.direction, entry, stop, take, trailing_distance=trailing_distance)
    return stop, take


def validate_sides(direction, entry, stop, take, *, trailing_distance: Decimal | None = None):
    sign = 1 if direction == "buy" else -1
    if entry <= 0:
        raise SafetyError("Entry must be positive")
    if stop is None and trailing_distance is None:
        raise SafetyError("Order requires stop_loss and/or trailing_stop")
    if stop is not None and (stop <= 0 or (entry - stop) * sign <= 0):
        raise SafetyError("Stop loss must be positive and on the protective side of entry")
    if trailing_distance is not None:
        if trailing_distance <= 0:
            raise SafetyError("Trailing stop distance must be positive")
        if entry - sign * trailing_distance <= 0:
            raise SafetyError("Trailing stop starting trigger must be positive")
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


def validate_market_stop(direction, stop, quote):
    if (direction == "buy" and stop >= quote["bid"]) or (
        direction == "sell" and stop <= quote["ask"]
    ):
        raise SafetyError("Market stop is crossed at the exit-side quote")


def model_prices(direction, entry, bound, stop, take, precision, *, trailing_distance=None):
    if bound is None:
        return entry, entry
    try:
        bound = dec(bound)
    except ArithmeticError:
        raise SafetyError("Invalid order price bound") from None
    adverse = bound >= entry if direction == "buy" else bound <= entry
    if not adverse or bound <= 0 or round_price(bound, precision) != bound:
        raise SafetyError("Order price bound is invalid or entry is beyond the bound")
    validate_sides(direction, bound, stop, take, trailing_distance=trailing_distance)
    return bound, max(entry, bound)


def require_valid_expiry(order, now):
    if order["timeInForce"] == "GTD":
        try:
            expiry = timestamp(order["gtdTime"])
        except (KeyError, AttributeError, ValueError):
            raise SafetyError("GTD order requires a valid expiry") from None
        if expiry <= now:
            raise SafetyError("Pending order expiry has passed; prepare a fresh order")


def pending_time_in_force(order):
    return order.get("timeInForce", "GTD" if order.get("gtdTime") else "GTC")


def extract_open_instruments(open_positions: list[dict]) -> set[str]:
    result: set[str] = set()
    for row in open_positions:
        if not isinstance(row, dict):
            raise SafetyError("Malformed broker /openPositions entry")
        instrument = row.get("instrument")
        long_side = row.get("long")
        short_side = row.get("short")
        if (
            not isinstance(instrument, str)
            or not instrument
            or not isinstance(long_side, dict)
            or not isinstance(short_side, dict)
        ):
            raise SafetyError("Malformed broker /openPositions entry")
        try:
            long_units = dec(long_side["units"])
            short_units = dec(short_side["units"])
        except (KeyError, ArithmeticError, SafetyError):
            raise SafetyError("Malformed broker /openPositions units") from None
        if long_units != 0 or short_units != 0:
            result.add(instrument)
    return result


def extract_pending_entry_instruments(
    pending_orders: list[dict], exclude_order_id: str | None = None
) -> set[str]:
    result: set[str] = set()
    for order in pending_orders:
        if not isinstance(order, dict):
            raise SafetyError("Malformed broker /pendingOrders entry")
        if order.get("type") not in ENTRY_ORDER_TYPES:
            continue
        if exclude_order_id is not None and order.get("id") == exclude_order_id:
            continue
        instrument = order.get("instrument")
        if not isinstance(instrument, str) or not instrument:
            raise SafetyError("Malformed pending entry order missing instrument")
        result.add(instrument)
    return result


def _repricing_mode(intent: OrderIntent) -> str:
    exits = []
    if intent.stop_loss is not None:
        exits.append(intent.stop_loss)
    if intent.take_profit is not None:
        exits.append(intent.take_profit)
    if intent.trailing_stop is not None:
        exits.append(intent.trailing_stop)
    if all(isinstance(item, Absolute) for item in exits):
        return "fixed_exits"
    if all(not isinstance(item, Absolute) for item in exits):
        return "relative_exits"
    return "mixed"


def _validate_approval_item_id(value: str | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise SafetyError("approval_item_id must be a string")
    cleaned = value.strip()
    if not cleaned or len(cleaned) > 128 or any(ord(ch) < 32 or ord(ch) == 127 for ch in cleaned):
        raise SafetyError(
            "approval_item_id must be a non-empty string without control characters (max 128 chars)"
        )
    return cleaned


def _validate_reference_price(value) -> Decimal | None:
    if value is None:
        return None
    try:
        parsed = dec(value)
    except (ArithmeticError, SafetyError):
        raise SafetyError("reference_price must be a positive finite number") from None
    if parsed <= 0:
        raise SafetyError("reference_price must be a positive finite number")
    return parsed


def _format_decimal(value: Decimal) -> str:
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text or "0"


def _clean_decimal(value: Decimal) -> Decimal:
    return Decimal(_format_decimal(value))


def _validate_max_drift_pips(value) -> Decimal | None:
    if value is None:
        return None
    try:
        parsed = dec(value)
    except (ArithmeticError, SafetyError):
        raise SafetyError("max_drift_pips must be a non-negative finite number") from None
    if parsed < 0:
        raise SafetyError("max_drift_pips must be >= 0")
    return parsed


def _validate_max_drift_pct(value) -> Decimal | None:
    if value is None:
        return None
    try:
        parsed = dec(value)
    except (ArithmeticError, SafetyError):
        raise SafetyError("max_drift_pct must be a non-negative finite number") from None
    if parsed < 0 or parsed > MAX_DRIFT_BOUND_PCT:
        raise SafetyError(f"max_drift_pct must be between 0 and {MAX_DRIFT_BOUND_PCT}")
    return parsed


def _compute_market_price_bound(
    entry: Decimal, direction: str, spec, bound_pct: Decimal
) -> Decimal:
    """Compute OANDA market priceBound from MARKET_PRICE_BOUND_PCT with conservative rounding."""
    sign = Decimal(1) if direction == "buy" else Decimal(-1)
    bound_distance = entry * bound_pct / Decimal("100")
    return (entry + sign * bound_distance).quantize(
        Decimal(1).scaleb(-spec.display_precision),
        rounding=ROUND_FLOOR if sign > 0 else ROUND_CEILING,
    )


def _resolve_drift_spec(
    base_price: Decimal,
    spec,
    *,
    mode: str,
    pct: Decimal | None = None,
    pips: Decimal | None = None,
) -> dict:
    pip_size = Decimal(1).scaleb(spec.pip_location)
    if mode == "pct":
        assert pct is not None
        limit_price = base_price * pct / Decimal("100")
        limit_pips = limit_price / pip_size
        return {
            "mode": "pct",
            "pct": pct,
            "pips": limit_pips,
            "price": limit_price,
        }
    assert pips is not None
    limit_price = pips * pip_size
    return {
        "mode": "pips",
        "pct": None,
        "pips": pips,
        "price": limit_price,
    }


@dataclass
class Prepared:
    payload: dict
    preview: dict
    expires_at: datetime
    size: Size | None
    used: bool = False
    approval_item_id: str | None = None


class Orders:
    def __init__(self, client: OANDAClient, instruments: Instruments, clock=None):
        self.client = client
        self.instruments = instruments
        self.settings = client.settings
        self.clock = clock or (lambda: datetime.now(UTC))
        self.tokens: dict[str, Prepared] = {}
        self.recent: dict[tuple, datetime] = {}
        self.unresolved: set[tuple] = set()
        self.placed_approval_ids: set[str] = set()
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
        self.require_resolved(("entry", instrument))
        key = self.fingerprint(instrument, direction, entry)
        if key in self.recent:
            raise SafetyError("Duplicate logical order within duplicate window")
        raw = await self.client.get("/pendingOrders")
        orders = raw.get("orders", [])
        if not isinstance(orders, list):
            raise SafetyError("Malformed broker /pendingOrders response")
        for order in orders:
            if order.get("id") == exclude_id or order.get("instrument") != instrument:
                continue
            if not order.get("units") or not order.get("price"):
                continue
            side = "buy" if dec(order["units"]) > 0 else "sell"
            if side == direction and dec(order["price"]) == entry:
                raise SafetyError(
                    "Duplicate live pending order for instrument, direction and price"
                )
        return orders

    def require_resolved(self, scope):
        if scope in self.unresolved:
            raise SafetyError(f"Duplicate action blocked by unresolved mutation. {RECONCILE}")

    @asynccontextmanager
    async def write_guard(self, scope):
        self.require_resolved(scope)
        try:
            yield
        except (UnknownMutation, asyncio.CancelledError):
            self.unresolved.add(scope)
            raise

    def record_outcome(self, scope, result):
        if result["reconciliation_required"]:
            self.unresolved.add(scope)

    async def _position_effect(self, order, account_snapshot):
        raw = await self.client.get("/openPositions")
        account_version = account_snapshot.get("lastTransactionID")
        position_version = raw.get("lastTransactionID")
        if account_version and position_version and account_version != position_version:
            raise SafetyError("Account changed during preflight; prepare again")
        positions = raw.get("positions")
        if not isinstance(positions, list):
            raise SafetyError("Malformed broker /openPositions response")
        position = next(
            (row for row in positions if row["instrument"] == order["instrument"]), None
        )
        sides = {}
        for side in ("long", "short"):
            data = position[side] if position is not None else {"units": "0"}
            sides[side] = {
                "units": abs(dec(data["units"])),
                "trade_ids": sorted(data.get("tradeIDs") or []),
            }
        units = dec(order["units"])
        opposite = sides["short" if units > 0 else "long"]["units"]
        mode = account_snapshot["account"].get("hedgingEnabled")
        if mode is not None and type(mode) is not bool:
            raise SafetyError("Invalid account hedging mode")
        policy = order["positionFill"]
        if policy == "DEFAULT":
            if mode is None and opposite:
                raise SafetyError("Account hedging mode unavailable for existing exposure")
            policy = "OPEN_ONLY" if mode is True else "REDUCE_FIRST"
        if policy not in {"OPEN_ONLY", "REDUCE_FIRST", "REDUCE_ONLY"}:
            raise SafetyError("Unsupported position fill policy")
        reduction = 0 if policy == "OPEN_ONLY" else min(abs(units), opposite)
        effect = {
            "hedging_enabled": mode,
            "position_fill": order["positionFill"],
            "effective_position_fill": policy
            if mode is not None or order["positionFill"] != "DEFAULT"
            else None,
            "existing_position": sides,
            "estimated_units_reduced": reduction,
            "estimated_units_opened": 0 if policy == "REDUCE_ONLY" else abs(units) - reduction,
            "note": (
                "On-fill exits apply to newly opened trades only. Exposure may change before fill."
            ),
        }
        return effect, positions

    async def position_effect(self, order, account_snapshot):
        effect, _ = await self._position_effect(order, account_snapshot)
        return effect

    async def _enforce_guardrails(
        self,
        *,
        spec,
        order_type: str,
        effect: dict,
        open_positions: list[dict],
        pending_orders: list[dict] | None,
        account: dict,
        modeled_stop_risk: Decimal,
        exclude_order_id: str | None,
    ) -> dict:
        settings = self.settings
        is_pure_reducing = order_type == "market" and effect["estimated_units_opened"] == 0
        summary = {
            "allowed_instruments": (
                list(settings.allowed_instruments)
                if settings.allowed_instruments is not None
                else None
            ),
            "max_open_positions": settings.max_open_positions,
            "max_open_positions_include_pending": settings.max_open_positions_include_pending,
            "max_daily_loss": settings.max_daily_loss,
            "daily_loss_mode": settings.daily_loss_mode,
            "daily_loss_include_prospective": settings.daily_loss_include_prospective,
            "max_total_open_risk": settings.max_total_open_risk,
            "max_total_open_risk_pct_nav": settings.max_total_open_risk_pct_nav,
            "bypassed_pure_reducing": is_pure_reducing,
        }
        if is_pure_reducing:
            return summary

        # 1. Allowed instruments allowlist
        if settings.allowed_instruments is not None and (
            spec.name not in settings.allowed_instruments
        ):
            raise SafetyError(
                f"Instrument {spec.name} is not in ALLOWED_INSTRUMENTS "
                f"({', '.join(settings.allowed_instruments)})"
            )

        # 2. Max open positions (reusing /openPositions and /pendingOrders)
        if settings.max_open_positions is not None:
            open_instruments = extract_open_instruments(open_positions)
            reported_open = account.get("openPositionCount")
            if reported_open is not None:
                if isinstance(reported_open, bool):
                    raise SafetyError("Invalid broker openPositionCount; refusing unsafe trade")
                try:
                    reported_count = int(reported_open)
                except (TypeError, ValueError):
                    raise SafetyError(
                        "Invalid broker openPositionCount; refusing unsafe trade"
                    ) from None
                if reported_count > len(open_instruments):
                    raise SafetyError(
                        f"Broker summary reports {reported_count} open positions but "
                        f"/openPositions returned {len(open_instruments)}; refusing unsafe trade"
                    )
            if spec.name not in open_instruments:
                pending_entry_instruments: set[str] = set()
                if settings.max_open_positions_include_pending:
                    if pending_orders is None:
                        raw_pending = await self.client.get("/pendingOrders")
                        pending_orders = raw_pending.get("orders", [])
                        if not isinstance(pending_orders, list):
                            raise SafetyError("Malformed broker /pendingOrders response")
                    pending_entry_instruments = extract_pending_entry_instruments(
                        pending_orders, exclude_order_id=exclude_order_id
                    )
                projected = open_instruments | pending_entry_instruments | {spec.name}
                if len(projected) > settings.max_open_positions:
                    pending_only = len(pending_entry_instruments - open_instruments)
                    raise SafetyError(
                        f"MAX_OPEN_POSITIONS ({settings.max_open_positions}) would be exceeded: "
                        f"{len(open_instruments)} open + {pending_only} pending-only instruments, "
                        f"adding {spec.name} makes {len(projected)}"
                    )

        # 3. Max daily loss (transaction-based, never account["pl"])
        if settings.max_daily_loss is not None:
            now = self.clock()
            start_utc = trading_day_start(
                now, settings.daily_loss_reset_tz, settings.daily_loss_reset_hour
            )
            pnl = await fetch_period_pnl(self.client, start_utc, now, fail_on_truncation=True)
            raw_unrealized = account.get("unrealizedPL")
            if raw_unrealized is None:
                if settings.daily_loss_mode == "realized":
                    unrealized_pl = Decimal("0")
                else:
                    raise SafetyError("Account unrealizedPL unavailable for daily loss check")
            else:
                try:
                    unrealized_pl = dec(raw_unrealized)
                except (ArithmeticError, SafetyError):
                    raise SafetyError("Invalid account unrealizedPL for daily loss check") from None
            daily_loss = compute_daily_loss(
                pnl["net_realized_pl"], unrealized_pl, settings.daily_loss_mode
            )
            currency = account.get("currency", "")
            if daily_loss >= settings.max_daily_loss:
                raise SafetyError(
                    f"Daily loss ({daily_loss} {currency}) reached MAX_DAILY_LOSS "
                    f"({settings.max_daily_loss} {currency}; mode={settings.daily_loss_mode})"
                )
            if settings.daily_loss_include_prospective and (
                daily_loss + modeled_stop_risk > settings.max_daily_loss
            ):
                projected_loss = daily_loss + modeled_stop_risk
                raise SafetyError(
                    f"Daily loss ({daily_loss} {currency}) plus prospective stop risk "
                    f"({modeled_stop_risk} {currency}) = {projected_loss} {currency} "
                    f"exceeds MAX_DAILY_LOSS ({settings.max_daily_loss} {currency})"
                )
            summary.update(
                {
                    "daily_loss_used": daily_loss,
                    "daily_loss_remaining": max(Decimal("0"), settings.max_daily_loss - daily_loss),
                    "daily_loss_window_start": format_rfc3339(start_utc),
                }
            )

        # 4. Total open-risk cap (optional; unset by default)
        if (
            settings.max_total_open_risk is not None
            or settings.max_total_open_risk_pct_nav is not None
        ):
            raw_trades = await self.client.get("/openTrades")
            open_trades = raw_trades.get("trades", [])
            if not isinstance(open_trades, list):
                raise SafetyError("Malformed broker /openTrades response")
            if pending_orders is None:
                raw_pending = await self.client.get("/pendingOrders")
                pending_orders = raw_pending.get("orders", [])
                if not isinstance(pending_orders, list):
                    raise SafetyError("Malformed broker /pendingOrders response")
            if settings.max_total_open_risk_pct_nav is not None:
                raw_nav = account.get("NAV")
                nav = dec(raw_nav) if raw_nav is not None else Decimal("0")
                if nav <= 0:
                    raise SafetyError(
                        "Account NAV must be positive for MAX_TOTAL_OPEN_RISK_PCT_NAV"
                    )
            snap = await compute_risk_snapshot(
                self.client,
                account=account,
                open_trades=open_trades,
                pending_orders=pending_orders,
                settings=settings,
                exclude_order_id=exclude_order_id,
            )
            if snap["has_unprotected"]:
                trade_ids = [t["trade_id"] for t in snap["unprotected_trades"]]
                order_ids = [o["order_id"] for o in snap["unprotected_pending_orders"]]
                details = []
                if trade_ids:
                    details.append(f"open trade(s) {', '.join(trade_ids)}")
                if order_ids:
                    details.append(f"pending entry order(s) {', '.join(order_ids)}")
                raise SafetyError(
                    f"Unprotected {' and '.join(details)} have no stop-loss or trailing stop "
                    "(unlimited risk); blocking new entry while total open-risk cap is set"
                )
            effective_cap = snap["caps"]["effective_cap"]
            projected = snap["total_open_risk"] + modeled_stop_risk
            currency = snap["currency"]
            if effective_cap is not None and projected > effective_cap:
                raise SafetyError(
                    f"Total open risk ({snap['total_open_risk']} {currency}) plus prospective "
                    f"order risk ({modeled_stop_risk} {currency}) = {projected} {currency} "
                    f"exceeds MAX_TOTAL_OPEN_RISK effective cap ({effective_cap} {currency})"
                )
            summary.update(
                {
                    "total_open_risk": snap["total_open_risk"],
                    "projected_total_open_risk": projected,
                    "open_risk_effective_cap": effective_cap,
                    "open_risk_headroom": (
                        max(Decimal("0"), effective_cap - projected)
                        if effective_cap is not None
                        else None
                    ),
                }
            )

        return summary

    def _resolve_place_drift(self, base_price: Decimal, spec) -> dict:
        if self.settings.price_drift_mode == "pct":
            return _resolve_drift_spec(
                base_price,
                spec,
                mode="pct",
                pct=self.settings.price_drift_tolerance_pct,
            )
        return _resolve_drift_spec(
            base_price,
            spec,
            mode="pips",
            pips=self.settings.price_drift_tolerance,
        )

    def _resolve_approval_drift(
        self,
        base_price: Decimal,
        spec,
        *,
        max_drift_pips: Decimal | None = None,
        max_drift_pct: Decimal | None = None,
    ) -> dict:
        if max_drift_pct is not None:
            return _resolve_drift_spec(base_price, spec, mode="pct", pct=max_drift_pct)
        if max_drift_pips is not None:
            return _resolve_drift_spec(base_price, spec, mode="pips", pips=max_drift_pips)
        if self.settings.approval_drift_mode == "pct":
            return _resolve_drift_spec(
                base_price,
                spec,
                mode="pct",
                pct=self.settings.approval_max_drift_pct,
            )
        return _resolve_drift_spec(
            base_price,
            spec,
            mode="pips",
            pips=self.settings.approval_max_drift_pips,
        )

    async def _build(
        self,
        intent: OrderIntent,
        original=None,
        *,
        reference_price: Decimal | None = None,
        max_drift_pips: Decimal | None = None,
        max_drift_pct: Decimal | None = None,
        strategy: str | None = None,
        bot: str | None = None,
    ):
        if max_drift_pips is not None and max_drift_pct is not None:
            raise SafetyError("Specify either max_drift_pct or max_drift_pips, not both")
        if max_drift_pips is not None and reference_price is None:
            raise SafetyError("max_drift_pips requires reference_price")
        if max_drift_pct is not None and reference_price is None:
            raise SafetyError("max_drift_pct requires reference_price")
        resolved_bot = resolve_bot_name(self.settings, bot if bot is not None else intent.bot)
        clean_strategy = validate_strategy(strategy if strategy is not None else intent.strategy)
        spec, alias_note = await self.instruments.resolve(intent.instrument)
        quote = await price(self.client, spec, self.clock())
        require_fresh(quote)
        exec_price = quote["ask"] if intent.direction == "buy" else quote["bid"]
        if reference_price is not None:
            approval_drift = self._resolve_approval_drift(
                reference_price,
                spec,
                max_drift_pips=max_drift_pips,
                max_drift_pct=max_drift_pct,
            )
            move_price = abs(exec_price - reference_price)
            if move_price > approval_drift["price"]:
                pip_size = Decimal(1).scaleb(spec.pip_location)
                move_pips = move_price / pip_size
                move_pct = (move_price / reference_price) * Decimal("100")
                if approval_drift["mode"] == "pct":
                    raise SafetyError(
                        f"Price drifted {_format_decimal(move_pips)} pips ({move_pct:.4f}%) "
                        f"from reference_price {reference_price} to current {exec_price} "
                        f"(limit {approval_drift['pct']}% = "
                        f"{_format_decimal(approval_drift['pips'])} pips); "
                        "obtain fresh confirmation"
                    )
                raise SafetyError(
                    f"Price drifted {_format_decimal(move_pips)} pips ({move_pct:.4f}%) "
                    f"from reference_price {reference_price} to current {exec_price} "
                    f"(limit {approval_drift['pips']} pips); obtain fresh confirmation"
                )
        account_snapshot = await self.client.get("/summary")
        account = account_snapshot["account"]
        reference_used = {"kind": "executable_quote", "timestamp": quote["timestamp"]}
        if intent.order_type == "market":
            entry = exec_price
        elif isinstance(intent.entry, Absolute):
            entry = round_price(intent.entry.price, spec.display_precision)
            reference_used = {"kind": "absolute", "raw_price": intent.entry.price}
        else:
            entry, reference_used = await reference(self.client, spec, intent.entry)
        validate_entry(intent.order_type, intent.direction, entry, quote)
        trailing_pips = intent.trailing_stop.distance_pips if intent.trailing_stop else None
        trailing_distance = (
            resolve_trailing_distance(trailing_pips, spec) if trailing_pips is not None else None
        )
        stop, take = resolve_exits(
            intent, entry, spec.display_precision, trailing_distance=trailing_distance
        )
        sign = 1 if intent.direction == "buy" else -1
        trailing_trigger = (
            round_price(entry - sign * trailing_distance, spec.display_precision)
            if trailing_distance is not None
            else None
        )
        order = {
            "type": intent.order_type.upper(),
            "instrument": spec.name,
            "positionFill": "DEFAULT",
            "timeInForce": "FOK" if intent.order_type == "market" else "GTD",
        }
        if stop is not None:
            order["stopLossOnFill"] = {"price": str(stop), "timeInForce": "GTC"}
        if trailing_distance is not None:
            order["trailingStopLossOnFill"] = {
                "distance": str(trailing_distance),
                "timeInForce": "GTC",
            }
        if take is not None:
            order["takeProfitOnFill"] = {"price": str(take), "timeInForce": "GTC"}
        if original is None:
            order["clientExtensions"] = build_client_extensions(resolved_bot, clean_strategy)
            order["tradeClientExtensions"] = build_client_extensions(resolved_bot, clean_strategy)
        if intent.order_type == "market":
            if stop is not None:
                validate_market_stop(intent.direction, stop, quote)
            bound = _compute_market_price_bound(
                entry, intent.direction, spec, self.settings.market_price_bound_pct
            )
            order["priceBound"] = str(bound)
        else:
            order["price"] = str(entry)
            if original and intent.expires_at is None and intent.expires_in_seconds is None:
                order["timeInForce"] = pending_time_in_force(original)
                if order["timeInForce"] == "GTD" and original.get("gtdTime"):
                    order["gtdTime"] = original["gtdTime"]
            else:
                if intent.expires_at is not None:
                    expiry = intent.expires_at
                else:
                    seconds = (
                        intent.expires_in_seconds
                        if intent.expires_in_seconds is not None
                        else self.settings.default_order_expiry
                    )
                    try:
                        expiry = self.clock() + timedelta(seconds=seconds)
                    except OverflowError:
                        raise SafetyError("Invalid pending order expiry duration") from None
                order["gtdTime"] = expiry.isoformat()
            if order["timeInForce"] not in {"GTC", "GFD", "GTD"}:
                raise SafetyError("Unsupported pending order time-in-force")
            if original:
                for key in (
                    "positionFill",
                    "clientExtensions",
                    "tradeClientExtensions",
                    "triggerCondition",
                ):
                    if original.get(key) is not None:
                        order[key] = original[key]
                if original.get("priceBound") is not None:
                    if order["type"] != "STOP":
                        raise SafetyError("Only STOP replacements support a price bound")
                    order["priceBound"] = original["priceBound"]
        require_valid_expiry(order, self.clock())
        risk_entry, notional_entry = model_prices(
            intent.direction,
            entry,
            order.get("priceBound"),
            stop,
            take,
            spec.display_precision,
            trailing_distance=trailing_distance,
        )
        loss = conversion(quote, spec, account, "accountLoss")
        entry_stop_distance = nearest_stop_distance(entry, stop, trailing_distance)
        adverse_stop_distance = nearest_stop_distance(risk_entry, stop, trailing_distance)
        worst_loss = adverse_stop_distance * loss
        budget = risk_budget(intent.size, account, self.settings)
        units = calculate_size(intent.size, worst_loss, budget, spec, self.settings)
        notional, margin = validate_limits(
            units, notional_entry, worst_loss, spec, account, quote, self.settings, budget
        )
        if original and units != abs(dec(original["units"])):
            raise SafetyError("Replacement quantity cannot be represented at instrument precision")
        order["units"] = str(sign * units)
        exclude_id = original["id"] if original else None
        pending_orders = await self.duplicate(spec.name, intent.direction, entry, exclude_id)
        effect, open_positions = await self._position_effect(order, account_snapshot)
        modeled_stop_risk = units * worst_loss
        guardrails = await self._enforce_guardrails(
            spec=spec,
            order_type=intent.order_type,
            effect=effect,
            open_positions=open_positions,
            pending_orders=pending_orders,
            account=account,
            modeled_stop_risk=modeled_stop_risk,
            exclude_order_id=exclude_id,
        )
        require_fresh(quote, self.clock(), self.settings.stale_data_seconds)
        require_valid_expiry(order, self.clock())
        rr = abs(take - entry) / entry_stop_distance if take is not None else None
        raw_nav = account.get("NAV")
        nav = dec(raw_nav) if raw_nav is not None else Decimal("0")
        modeled_risk_pct_nav = round_price(modeled_stop_risk / nav * 100, 2) if nav > 0 else None
        is_pending_entry = order["type"] in ENTRY_ORDER_TYPES
        place_drift = None if is_pending_entry else self._resolve_place_drift(exec_price, spec)
        default_approval_drift = self._resolve_approval_drift(exec_price, spec)
        price_bound_val = dec(order["priceBound"]) if order.get("priceBound") is not None else None
        market_bound_pct = (
            self.settings.market_price_bound_pct if intent.order_type == "market" else None
        )
        drift_protection = {
            "spot_drift_enforced_on_place": not is_pending_entry,
            "place_drift_mode": place_drift["mode"] if place_drift else None,
            "place_drift_limit_pct": place_drift["pct"] if place_drift else None,
            "place_drift_limit_pips": (
                _clean_decimal(place_drift["pips"]) if place_drift else None
            ),
            "place_drift_limit_price": (
                _clean_decimal(place_drift["price"]) if place_drift else None
            ),
            "market_price_bound_pct": market_bound_pct,
            "market_price_bound": price_bound_val if intent.order_type == "market" else None,
            "approval_drift_mode": default_approval_drift["mode"],
            "approval_drift_limit_pct": default_approval_drift["pct"],
            "approval_drift_limit_pips": _clean_decimal(default_approval_drift["pips"]),
            "approval_drift_limit_price": _clean_decimal(default_approval_drift["price"]),
            "confirmation_ttl_seconds": self.settings.confirmation_ttl_seconds,
        }
        preview = {
            "instrument": spec.name,
            "alias_note": alias_note,
            "direction": intent.direction,
            "order_type": intent.order_type,
            "reference_used": reference_used,
            "entry": entry,
            "price_bound": price_bound_val,
            "market_price_bound_pct": market_bound_pct,
            "take_profit": take,
            "stop_loss": stop,
            "trailing_stop_pips": trailing_pips,
            "trailing_stop_distance": trailing_distance,
            "trailing_stop_trigger": trailing_trigger,
            "quantity": units,
            "risk_amount": units * entry_stop_distance * loss,
            "modeled_adverse_entry": risk_entry,
            "modeled_stop_risk": modeled_stop_risk,
            "modeled_risk_pct_nav": modeled_risk_pct_nav,
            "modeled_notional_entry": notional_entry,
            "modeled_notional": notional,
            "modeled_margin": margin,
            "risk_budget": budget,
            "position_effect": effect,
            "guardrails": guardrails,
            "drift_protection": drift_protection,
            "currency": account["currency"],
            "risk_reward": rr,
            "market_price_at_prepare": exec_price,
            "bot": resolved_bot,
            "strategy": clean_strategy,
            "status": "preflight validated" if original else "awaiting confirmation",
        }
        return {"order": order}, preview, spec

    async def build(self, intent: OrderIntent, original=None):
        payload, preview, _ = await self._build(intent, original=original)
        return payload, preview

    async def prepare(
        self,
        intent: OrderIntent,
        reference_price: Decimal | str | None = None,
        max_drift_pips: Decimal | str | None = None,
        approval_item_id: str | None = None,
        strategy: str | None = None,
        bot: str | None = None,
        max_drift_pct: Decimal | str | None = None,
    ):
        # Preparation is read-only even with the kill switch engaged.
        ref_price = _validate_reference_price(reference_price)
        max_drift = _validate_max_drift_pips(max_drift_pips)
        max_drift_pct_val = _validate_max_drift_pct(max_drift_pct)
        if max_drift is not None and max_drift_pct_val is not None:
            raise SafetyError("Specify either max_drift_pct or max_drift_pips, not both")
        if max_drift is not None and ref_price is None:
            raise SafetyError("max_drift_pips requires reference_price")
        if max_drift_pct_val is not None and ref_price is None:
            raise SafetyError("max_drift_pct requires reference_price")
        item_id = _validate_approval_item_id(approval_item_id)
        if item_id and item_id in self.placed_approval_ids:
            raise SafetyError(f"Approval item {item_id} was already submitted; refusing duplicate")
        intent = intent.model_copy(deep=True)
        payload, preview, spec = await self._build(
            intent,
            reference_price=ref_price,
            max_drift_pips=max_drift,
            max_drift_pct=max_drift_pct_val,
            strategy=strategy,
            bot=bot,
        )
        prepared_at = self.clock()
        token = secrets.token_urlsafe(32)
        expiry = prepared_at + timedelta(seconds=self.settings.confirmation_ttl_seconds)
        self.tokens[token] = Prepared(
            copy.deepcopy(payload),
            copy.deepcopy(preview),
            expiry,
            intent.size,
            approval_item_id=item_id,
        )
        canonical_updates = {"instrument": spec.name}
        if strategy is not None:
            canonical_updates["strategy"] = preview["strategy"]
        if bot is not None:
            canonical_updates["bot"] = bot
        canonical = intent.model_copy(update=canonical_updates)
        canonical_intent = canonical.model_dump(mode="json", exclude_none=True)
        dp = preview["drift_protection"]
        approval_context = {
            "prepared_at": prepared_at.isoformat(),
            "reference_price": str(preview["market_price_at_prepare"]),
            "default_max_drift_mode": dp["approval_drift_mode"],
            "default_max_drift_pct": (
                str(dp["approval_drift_limit_pct"])
                if dp["approval_drift_limit_pct"] is not None
                else None
            ),
            "default_max_drift_pips": _format_decimal(dp["approval_drift_limit_pips"]),
            "default_max_drift_price": _format_decimal(dp["approval_drift_limit_price"]),
            "spot_drift_enforced_on_place": dp["spot_drift_enforced_on_place"],
            "confirmation_ttl_seconds": self.settings.confirmation_ttl_seconds,
            "repricing_mode": _repricing_mode(intent),
        }
        return {
            "preview": preview,
            "preview_table": preview_table(preview),
            "order_request": payload,
            "canonical_intent": canonical_intent,
            "approval_context": approval_context,
            "confirmation_token": token,
            "expires_at": expiry.isoformat(),
            "confirmation_required": CONFIRMATION_REQUIRED,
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
            if prepared.approval_item_id and prepared.approval_item_id in self.placed_approval_ids:
                raise SafetyError(
                    f"Approval item {prepared.approval_item_id} was already submitted; "
                    "refusing duplicate"
                )
            preview, payload = prepared.preview, prepared.payload
            order = payload["order"]
            spec, _ = await self.instruments.resolve(preview["instrument"])
            quote = await price(self.client, spec, self.clock())
            require_fresh(quote)
            current = quote["ask"] if preview["direction"] == "buy" else quote["bid"]
            is_pending_entry = order["type"] in ENTRY_ORDER_TYPES
            if not is_pending_entry:
                base_price = preview["market_price_at_prepare"]
                place_drift = self._resolve_place_drift(base_price, spec)
                move_price = abs(current - base_price)
                if move_price > place_drift["price"]:
                    pip_size = Decimal(1).scaleb(spec.pip_location)
                    move_pips = move_price / pip_size
                    move_pct = (move_price / base_price) * Decimal("100")
                    if place_drift["mode"] == "pct":
                        raise SafetyError(
                            f"Price drift exceeds tolerance ({_format_decimal(move_pips)} pips / "
                            f"{move_pct:.4f}% exceeds limit {place_drift['pct']}% = "
                            f"{_format_decimal(place_drift['pips'])} pips); "
                            "obtain a fresh prepare and confirmation"
                        )
                    raise SafetyError(
                        f"Price drift exceeds tolerance ({_format_decimal(move_pips)} pips "
                        f"exceeds limit {place_drift['pips']} pips); "
                        "obtain a fresh prepare and confirmation"
                    )
            entry = current if preview["order_type"] == "market" else preview["entry"]
            trailing_distance = preview.get("trailing_stop_distance")
            validate_entry(preview["order_type"], preview["direction"], entry, quote)
            validate_sides(
                preview["direction"],
                entry,
                preview["stop_loss"],
                preview["take_profit"],
                trailing_distance=trailing_distance,
            )
            if order["type"] == "MARKET" and preview["stop_loss"] is not None:
                validate_market_stop(preview["direction"], preview["stop_loss"], quote)
            require_valid_expiry(order, self.clock())
            account_snapshot = await self.client.get("/summary")
            account = account_snapshot["account"]
            if account["currency"] != preview["currency"]:
                raise SafetyError("Account currency changed; prepare again")
            risk_entry, notional_entry = model_prices(
                preview["direction"],
                entry,
                order.get("priceBound"),
                preview["stop_loss"],
                preview["take_profit"],
                spec.display_precision,
                trailing_distance=trailing_distance,
            )
            per_unit = nearest_stop_distance(
                risk_entry, preview["stop_loss"], trailing_distance
            ) * conversion(quote, spec, account, "accountLoss")
            budget = min(preview["risk_budget"], risk_budget(prepared.size, account, self.settings))
            validate_limits(
                preview["quantity"],
                max(notional_entry, preview["modeled_notional_entry"]),
                per_unit,
                spec,
                account,
                quote,
                self.settings,
                budget,
            )
            pending_orders = await self.duplicate(
                preview["instrument"], preview["direction"], preview["entry"]
            )
            effect, open_positions = await self._position_effect(order, account_snapshot)
            if effect != preview["position_effect"]:
                raise SafetyError("Position exposure or hedging mode changed; prepare again")
            await self._enforce_guardrails(
                spec=spec,
                order_type=preview["order_type"],
                effect=effect,
                open_positions=open_positions,
                pending_orders=pending_orders,
                account=account,
                modeled_stop_risk=preview["quantity"] * per_unit,
                exclude_order_id=None,
            )
            if prepared.expires_at <= self.clock():
                raise SafetyError("Expired confirmation token during revalidation; prepare again")
            require_fresh(quote, self.clock(), self.settings.stale_data_seconds)
            require_valid_expiry(order, self.clock())
            mutation_allowed(self.settings)
            scope = ("entry", spec.name)
            self.require_resolved(scope)
            # Reserve before POST: a timeout is ambiguous, not permission to resubmit.
            key = self.fingerprint(preview["instrument"], preview["direction"], preview["entry"])
            self.recent[key] = self.clock() + timedelta(
                seconds=self.settings.duplicate_window_seconds
            )
            if prepared.approval_item_id:
                self.placed_approval_ids.add(prepared.approval_item_id)
            try:
                async with self.write_guard(scope):
                    raw = await self.client.mutate("POST", "/orders", payload)
                    result = execution_result(raw, order)
                    self.record_outcome(scope, result)
            except UnknownMutation:
                raise
            except (SafetyError, BrokerError):
                self.recent.pop(key, None)
                if prepared.approval_item_id:
                    self.placed_approval_ids.discard(prepared.approval_item_id)
                raise
            return result


def preview_table(preview: dict):
    keys = [
        "instrument",
        "direction",
        "order_type",
        "entry",
    ]
    if preview.get("price_bound") is not None:
        keys.append("price_bound")
    if preview.get("market_price_bound_pct") is not None:
        keys.append("market_price_bound_pct")
    keys.extend(
        [
            "take_profit",
            "stop_loss",
        ]
    )
    if preview.get("trailing_stop_distance") is not None:
        keys.extend(["trailing_stop_pips", "trailing_stop_distance", "trailing_stop_trigger"])
    keys.extend(
        [
            "quantity",
            "risk_budget",
            "risk_amount",
            "modeled_adverse_entry",
            "modeled_stop_risk",
            "modeled_risk_pct_nav",
            "modeled_notional",
            "modeled_margin",
            "currency",
            "risk_reward",
            "bot",
            "strategy",
            "status",
        ]
    )
    rows = [(key, preview.get(key)) for key in keys]
    dp = preview.get("drift_protection")
    if dp is not None:
        if dp["spot_drift_enforced_on_place"]:
            if dp["place_drift_mode"] == "pct":
                place_cap = f"{dp['place_drift_limit_pct']}% ({dp['place_drift_limit_pips']} pips)"
            else:
                place_cap = f"{dp['place_drift_limit_pips']} pips (legacy)"
        else:
            place_cap = "skipped (pending order)"
        rows.append(("place_drift_cap", place_cap))
        if dp["approval_drift_mode"] == "pct":
            approval_cap = (
                f"{dp['approval_drift_limit_pct']}% ({dp['approval_drift_limit_pips']} pips)"
            )
        else:
            approval_cap = f"{dp['approval_drift_limit_pips']} pips (legacy)"
        rows.append(("approval_drift_cap", approval_cap))
    effect = preview["position_effect"]
    for key in (
        "hedging_enabled",
        "effective_position_fill",
        "estimated_units_reduced",
        "estimated_units_opened",
        "note",
    ):
        rows.append((key, effect[key]))
    rows.insert(3, ("reference_used", preview["reference_used"]["kind"]))
    return "| Field | Value |\n| --- | --- |\n" + "\n".join(
        f"| {key} | {value if value is not None else 'none'} |" for key, value in rows
    )
