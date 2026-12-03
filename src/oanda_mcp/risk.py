"""Total open-risk calculation across open trades and pending entry orders."""

from decimal import Decimal

from .autonomy import ENTRY_ORDER_TYPES, parse_client_extensions
from .client import OANDAClient
from .config import Settings
from .pricing import dec, round_price
from .safety import SafetyError


def _quote_currency(instrument: str) -> str:
    if "_" not in instrument:
        raise SafetyError(f"Invalid instrument name without quote currency: {instrument}")
    quote_ccy = instrument.rsplit("_", 1)[1].upper()
    if not quote_ccy:
        raise SafetyError(f"Invalid instrument name without quote currency: {instrument}")
    return quote_ccy


def _trade_has_stop(trade: dict) -> bool:
    return bool(
        trade.get("stopLossOrder")
        or trade.get("guaranteedStopLossOrder")
        or trade.get("trailingStopLossOrder")
    )


def _pending_has_stop(order: dict) -> bool:
    return bool(
        order.get("stopLossOnFill")
        or order.get("guaranteedStopLossOnFill")
        or order.get("trailingStopLossOnFill")
    )


def _trade_stop_candidates(
    trade: dict, entry: Decimal, sign: int, quote_row: dict | None
) -> list[tuple[str, Decimal, Decimal]]:
    """Return list of (source, stop_price, loss_per_unit_in_quote) for a trade's stops."""
    candidates: list[tuple[str, Decimal, Decimal]] = []
    for key, label in (("stopLossOrder", "fixed"), ("guaranteedStopLossOrder", "guaranteed")):
        order = trade.get(key)
        if isinstance(order, dict) and order.get("price") is not None:
            stop_price = dec(order["price"])
            loss_q = max((entry - stop_price) * sign, Decimal("0"))
            candidates.append((label, stop_price, loss_q))
    trailing = trade.get("trailingStopLossOrder")
    if isinstance(trailing, dict):
        trigger: Decimal | None = None
        if trailing.get("trailingStopValue") is not None:
            trigger = dec(trailing["trailingStopValue"])
        elif trailing.get("distance") is not None and quote_row is not None:
            bids = quote_row.get("bids") or []
            asks = quote_row.get("asks") or []
            if sign > 0 and bids:
                trigger = dec(bids[0]["price"]) - dec(trailing["distance"])
            elif sign < 0 and asks:
                trigger = dec(asks[0]["price"]) + dec(trailing["distance"])
        if trigger is not None:
            loss_q = max((entry - trigger) * sign, Decimal("0"))
            candidates.append(("trailing", trigger, loss_q))
    return candidates


def _pending_stop_candidates(
    order: dict, entry: Decimal, sign: int
) -> list[tuple[str, Decimal | None, Decimal]]:
    """Return list of (source, stop_price_or_None, loss_per_unit_in_quote) for a pending entry."""
    candidates: list[tuple[str, Decimal | None, Decimal]] = []
    for key, label in (("stopLossOnFill", "fixed"), ("guaranteedStopLossOnFill", "guaranteed")):
        exit_ = order.get(key)
        if isinstance(exit_, dict):
            if exit_.get("price") is not None:
                stop_price = dec(exit_["price"])
                loss_q = max((entry - stop_price) * sign, Decimal("0"))
                candidates.append((label, stop_price, loss_q))
            elif exit_.get("distance") is not None:
                dist = dec(exit_["distance"])
                if dist >= 0:
                    candidates.append((label, entry - sign * dist, dist))
    trailing = order.get("trailingStopLossOnFill")
    if isinstance(trailing, dict) and trailing.get("distance") is not None:
        dist = dec(trailing["distance"])
        if dist >= 0:
            candidates.append(("trailing", entry - sign * dist, dist))
    return candidates


async def compute_risk_snapshot(
    client: OANDAClient,
    *,
    account: dict,
    open_trades: list[dict],
    pending_orders: list[dict],
    settings: Settings,
    exclude_order_id: str | None = None,
) -> dict:
    """Compute exact Decimal open risk across all open trades and pending entries."""
    account_ccy = (account.get("currency") or "").upper()
    if not account_ccy:
        raise SafetyError("Account currency unavailable for open-risk calculation")
    raw_nav = account.get("NAV")
    nav = dec(raw_nav) if raw_nav is not None else Decimal("0")

    entry_orders = [
        order
        for order in pending_orders
        if isinstance(order, dict)
        and order.get("type") in ENTRY_ORDER_TYPES
        and (exclude_order_id is None or order.get("id") != exclude_order_id)
    ]

    # Determine which instruments need live pricing / homeConversions.
    needed_instruments: set[str] = set()
    for trade in open_trades:
        if not isinstance(trade, dict):
            continue
        instr = trade.get("instrument")
        if not instr:
            continue
        if _trade_has_stop(trade):
            trailing = trade.get("trailingStopLossOrder")
            needs_quote = isinstance(trailing, dict) and trailing.get("trailingStopValue") is None
            if _quote_currency(instr) != account_ccy or needs_quote:
                needed_instruments.add(instr)
    for order in entry_orders:
        instr = order.get("instrument")
        if instr and _pending_has_stop(order) and _quote_currency(instr) != account_ccy:
            needed_instruments.add(instr)

    quotes_by_instr: dict[str, dict] = {}
    loss_factors: dict[str, Decimal] = {account_ccy: Decimal("1")}
    if needed_instruments:
        raw_pricing = await client.get(
            "/pricing",
            instruments=",".join(sorted(needed_instruments)),
            includeHomeConversions="true",
        )
        for row in raw_pricing.get("prices") or []:
            if isinstance(row, dict) and row.get("instrument"):
                quotes_by_instr[row["instrument"]] = row
        for conv in raw_pricing.get("homeConversions") or []:
            if not isinstance(conv, dict):
                continue
            ccy = (conv.get("currency") or "").upper()
            if ccy and conv.get("accountLoss") is not None:
                factor = dec(conv["accountLoss"])
                if factor > 0:
                    loss_factors[ccy] = factor

    def factor_for(instrument: str) -> Decimal:
        ccy = _quote_currency(instrument)
        if ccy in loss_factors:
            return loss_factors[ccy]
        raise SafetyError(
            f"Missing {ccy} to {account_ccy} conversion for {instrument}; "
            "refusing unsafe open-risk calculation"
        )

    per_trade: list[dict] = []
    unprotected_trades: list[dict] = []
    per_instrument: dict[str, dict] = {}
    open_trades_risk = Decimal("0")

    def bucket(instrument: str) -> dict:
        if instrument not in per_instrument:
            per_instrument[instrument] = {
                "instrument": instrument,
                "open_trades_risk": Decimal("0"),
                "pending_entries_risk": Decimal("0"),
                "total_risk": Decimal("0"),
                "open_trade_count": 0,
                "pending_entry_count": 0,
                "unprotected_count": 0,
            }
        return per_instrument[instrument]

    for trade in open_trades:
        if not isinstance(trade, dict):
            raise SafetyError("Malformed /openTrades entry")
        instr = trade.get("instrument")
        if not instr:
            raise SafetyError("Malformed /openTrades entry missing instrument")
        units = dec(trade["currentUnits"])
        if units == 0:
            continue
        sign = 1 if units > 0 else -1
        entry_price = dec(trade["price"])
        bot, strategy = parse_client_extensions(trade.get("clientExtensions"))
        candidates = _trade_stop_candidates(trade, entry_price, sign, quotes_by_instr.get(instr))
        inst_bucket = bucket(instr)
        inst_bucket["open_trade_count"] += 1

        if not candidates:
            row = {
                "trade_id": str(trade.get("id", "")),
                "instrument": instr,
                "direction": "buy" if units > 0 else "sell",
                "units": str(abs(units)),
                "entry_price": str(entry_price),
                "effective_stop": None,
                "effective_stop_source": "none",
                "risk_amount": None,
                "risk_pct_nav": None,
                "unprotected": True,
                "bot": bot,
                "strategy": strategy,
            }
            per_trade.append(row)
            unprotected_trades.append(row)
            inst_bucket["unprotected_count"] += 1
        else:
            source, stop_price, loss_q = min(candidates, key=lambda c: c[2])
            risk_acct = abs(units) * loss_q * factor_for(instr)
            risk_pct = round_price(risk_acct / nav * 100, 2) if nav > 0 else None
            open_trades_risk += risk_acct
            inst_bucket["open_trades_risk"] += risk_acct
            inst_bucket["total_risk"] += risk_acct
            per_trade.append(
                {
                    "trade_id": str(trade.get("id", "")),
                    "instrument": instr,
                    "direction": "buy" if units > 0 else "sell",
                    "units": str(abs(units)),
                    "entry_price": str(entry_price),
                    "effective_stop": str(stop_price),
                    "effective_stop_source": source,
                    "risk_amount": risk_acct,
                    "risk_pct_nav": risk_pct,
                    "unprotected": False,
                    "bot": bot,
                    "strategy": strategy,
                }
            )

    per_pending: list[dict] = []
    unprotected_pending: list[dict] = []
    pending_entries_risk = Decimal("0")

    for order in entry_orders:
        instr = order.get("instrument")
        if not instr or not order.get("units") or not order.get("price"):
            raise SafetyError("Malformed pending entry order")
        units = dec(order["units"])
        if units == 0:
            continue
        sign = 1 if units > 0 else -1
        entry_price = dec(order["price"])
        if order.get("priceBound") is not None:
            bound = dec(order["priceBound"])
            if (sign > 0 and bound > entry_price) or (sign < 0 and bound < entry_price):
                entry_price = bound
        bot, strategy = parse_client_extensions(
            order.get("tradeClientExtensions") or order.get("clientExtensions")
        )
        candidates = _pending_stop_candidates(order, entry_price, sign)
        inst_bucket = bucket(instr)
        inst_bucket["pending_entry_count"] += 1

        if not candidates:
            row = {
                "order_id": str(order.get("id", "")),
                "instrument": instr,
                "type": order.get("type"),
                "direction": "buy" if units > 0 else "sell",
                "units": str(abs(units)),
                "entry_price": str(entry_price),
                "effective_stop": None,
                "effective_stop_source": "none",
                "risk_amount": None,
                "risk_pct_nav": None,
                "unprotected": True,
                "bot": bot,
                "strategy": strategy,
            }
            per_pending.append(row)
            unprotected_pending.append(row)
            inst_bucket["unprotected_count"] += 1
        else:
            source, stop_price, loss_q = min(candidates, key=lambda c: c[2])
            risk_acct = abs(units) * loss_q * factor_for(instr)
            risk_pct = round_price(risk_acct / nav * 100, 2) if nav > 0 else None
            pending_entries_risk += risk_acct
            inst_bucket["pending_entries_risk"] += risk_acct
            inst_bucket["total_risk"] += risk_acct
            per_pending.append(
                {
                    "order_id": str(order.get("id", "")),
                    "instrument": instr,
                    "type": order.get("type"),
                    "direction": "buy" if units > 0 else "sell",
                    "units": str(abs(units)),
                    "entry_price": str(entry_price),
                    "effective_stop": str(stop_price) if stop_price is not None else None,
                    "effective_stop_source": source,
                    "risk_amount": risk_acct,
                    "risk_pct_nav": risk_pct,
                    "unprotected": False,
                    "bot": bot,
                    "strategy": strategy,
                }
            )

    total_open_risk = open_trades_risk + pending_entries_risk
    total_open_risk_pct_nav = round_price(total_open_risk / nav * 100, 2) if nav > 0 else None
    has_unprotected = bool(unprotected_trades or unprotected_pending)

    pct_cap_amount = (
        nav * settings.max_total_open_risk_pct_nav / Decimal("100")
        if settings.max_total_open_risk_pct_nav is not None and nav > 0
        else None
    )
    cap_candidates = [c for c in (settings.max_total_open_risk, pct_cap_amount) if c is not None]
    effective_cap = min(cap_candidates) if cap_candidates else None
    if effective_cap is None:
        headroom = None
        headroom_pct_nav = None
    elif has_unprotected:
        headroom = Decimal("0")
        headroom_pct_nav = Decimal("0") if nav > 0 else None
    else:
        headroom = max(Decimal("0"), effective_cap - total_open_risk)
        headroom_pct_nav = round_price(headroom / nav * 100, 2) if nav > 0 else None

    return {
        "currency": account_ccy,
        "nav": nav,
        "open_trades": per_trade,
        "pending_entries": per_pending,
        "by_instrument": per_instrument,
        "open_trades_risk": open_trades_risk,
        "pending_entries_risk": pending_entries_risk,
        "total_open_risk": total_open_risk,
        "total_open_risk_pct_nav": total_open_risk_pct_nav,
        "unprotected_trades": unprotected_trades,
        "unprotected_pending_orders": unprotected_pending,
        "has_unprotected": has_unprotected,
        "unlimited_risk": has_unprotected,
        "caps": {
            "max_total_open_risk": settings.max_total_open_risk,
            "max_total_open_risk_pct_nav": settings.max_total_open_risk_pct_nav,
            "max_total_open_risk_from_pct_nav": pct_cap_amount,
            "effective_cap": effective_cap,
            "headroom": headroom,
            "headroom_pct_nav": headroom_pct_nav,
        },
    }
