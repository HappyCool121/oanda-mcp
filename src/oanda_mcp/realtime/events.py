"""Classify OANDA transactions, fold per-trade bursts, and render bot messages.

Only an allow-listed set of fields is ever copied into a message: never balances,
account or user identifiers, or credentials.
"""

import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation

from ..autonomy import extract_fill_tags, parse_client_extensions

MARGIN_CALL_TYPES = {
    "MARGIN_CALL_ENTER",
    "MARGIN_CALL_EXTEND",
    "MARGIN_CALL_EXIT",
}
EXIT_ORDER_TYPES = {
    "STOP_LOSS_ORDER",
    "GUARANTEED_STOP_LOSS_ORDER",
    "TAKE_PROFIT_ORDER",
    "TRAILING_STOP_LOSS_ORDER",
}
_REST_TO_TX_EXIT_TYPES = {
    "STOP_LOSS": "STOP_LOSS_ORDER",
    "GUARANTEED_STOP_LOSS": "GUARANTEED_STOP_LOSS_ORDER",
    "TAKE_PROFIT": "TAKE_PROFIT_ORDER",
    "TRAILING_STOP_LOSS": "TRAILING_STOP_LOSS_ORDER",
    "STOP_LOSS_ORDER": "STOP_LOSS_ORDER",
    "GUARANTEED_STOP_LOSS_ORDER": "GUARANTEED_STOP_LOSS_ORDER",
    "TAKE_PROFIT_ORDER": "TAKE_PROFIT_ORDER",
    "TRAILING_STOP_LOSS_ORDER": "TRAILING_STOP_LOSS_ORDER",
}
FORWARDED = {
    "ORDER_FILL",
    "ORDER_CANCEL",
    *EXIT_ORDER_TYPES,
    *MARGIN_CALL_TYPES,
}


def normalize_exit_type(order_type: str | None) -> str | None:
    if not order_type:
        return None
    return _REST_TO_TX_EXIT_TYPES.get(str(order_type).upper())


# Order-creating transactions are not forwarded, but they tell us which trade and
# instrument an order belongs to, so a later cancel can be described and grouped.
ORDER_CREATES = {
    "MARKET_ORDER",
    "FIXED_PRICE_ORDER",
    "LIMIT_ORDER",
    "STOP_ORDER",
    "MARKET_IF_TOUCHED_ORDER",
    "TAKE_PROFIT_ORDER",
    "STOP_LOSS_ORDER",
    "GUARANTEED_STOP_LOSS_ORDER",
    "TRAILING_STOP_LOSS_ORDER",
}
FILL_KINDS = {
    "TAKE_PROFIT_ORDER": ("take_profit", "take-profit"),
    "STOP_LOSS_ORDER": ("stop_loss", "stop-loss"),
    "GUARANTEED_STOP_LOSS_ORDER": ("stop_loss", "guaranteed stop-loss"),
    "TRAILING_STOP_LOSS_ORDER": ("trailing_stop", "trailing stop"),
    "MARKET_ORDER": ("market", "market order"),
    "MARKET_ORDER_TRADE_CLOSE": ("market", "market close"),
    "MARKET_ORDER_POSITION_CLOSEOUT": ("market", "position closeout"),
    "MARKET_ORDER_DELAYED_TRADE_CLOSE": ("market", "delayed trade close"),
    "MARKET_ORDER_MARGIN_CLOSEOUT": ("margin_closeout", "margin closeout"),
    "LIMIT_ORDER": ("limit", "limit order"),
    "STOP_ORDER": ("stop_entry", "stop order"),
    "MARKET_IF_TOUCHED_ORDER": ("market_if_touched", "market-if-touched order"),
}
ORDER_LABELS = {
    "TAKE_PROFIT_ORDER": "take-profit",
    "STOP_LOSS_ORDER": "stop-loss",
    "GUARANTEED_STOP_LOSS_ORDER": "guaranteed stop-loss",
    "TRAILING_STOP_LOSS_ORDER": "trailing stop",
    "LIMIT_ORDER": "limit",
    "STOP_ORDER": "stop",
    "MARKET_IF_TOUCHED_ORDER": "market-if-touched",
    "MARKET_ORDER": "market",
}


def display(instrument: str | None) -> str:
    return instrument.replace("_", "/") if instrument else "Account"


def signed(value) -> str | None:
    if value in (None, ""):
        return None
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        return None
    text = str(value)
    return text if number <= 0 else f"+{text}"


def absolute(value) -> Decimal:
    try:
        return abs(Decimal(str(value)))
    except (InvalidOperation, TypeError):
        return Decimal(0)


def plural(units: Decimal) -> str:
    return "unit" if units == 1 else "units"


def parse_time(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        # OANDA RFC3339 has nanoseconds; Python accepts at most microseconds.
        text = value.strip()
        if text.endswith(("Z", "z")):
            body, tz = text[:-1], "+00:00"
        else:
            body, tz = text, ""
            for sign in ("+", "-"):
                pos = text.rfind(sign)
                if pos > 10:
                    body, tz = text[:pos], text[pos:]
                    break
        head, dot, frac = body.partition(".")
        if dot:
            body = f"{head}.{frac[:6]}"
        parsed = datetime.fromisoformat(body + tz)
        return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)
    except ValueError:
        return None


@dataclass
class OrderInfo:
    type: str | None = None
    instrument: str | None = None
    trade_id: str | None = None
    bot: str | None = None
    strategy: str | None = None
    price: str | None = None
    distance: str | None = None


@dataclass
class Event:
    raw: dict
    id: int
    type: str
    kinds: set[str]
    instrument: str | None
    trade_ids: set[str]
    batch_id: str | None
    time: str | None
    delayed: bool = False
    order: OrderInfo | None = None
    bot: str | None = None
    strategy: str | None = None


class OrderBook:
    """Bounded memory of order id -> (type, instrument, trade, tags, price/distance)."""

    def __init__(self, limit=5000):
        self.limit = limit
        self.orders: dict[str, OrderInfo] = {}
        self.trade_tags: dict[str, tuple[str | None, str | None]] = {}
        self.trade_instruments: dict[str, str] = {}
        self.fill_batches: dict[str, None] = {}

    def learn(self, tx: dict):
        tx_type = tx.get("type")
        if tx_type in ORDER_CREATES and tx.get("id"):
            bot, strategy = parse_client_extensions(
                tx.get("tradeClientExtensions") or tx.get("clientExtensions")
            )
            if bot is None or strategy is None:
                b2, s2 = parse_client_extensions(tx.get("clientExtensions"))
                bot = bot or b2
                strategy = strategy or s2
            trade_id = str(tx["tradeID"]) if tx.get("tradeID") is not None else None
            instrument = tx.get("instrument")
            if instrument is None and trade_id is not None:
                instrument = self.trade_instruments.get(trade_id)
            elif instrument is not None and trade_id is not None:
                self.remember_trade_instrument(trade_id, instrument)
            self.remember(
                str(tx["id"]),
                OrderInfo(
                    tx_type,
                    instrument,
                    trade_id,
                    bot,
                    strategy,
                    price=str(tx["price"]) if tx.get("price") is not None else None,
                    distance=str(tx["distance"]) if tx.get("distance") is not None else None,
                ),
            )
        elif tx_type == "ORDER_FILL":
            if tx.get("batchID") is not None:
                self.remember_fill_batch(str(tx["batchID"]))
            instrument = tx.get("instrument")
            if instrument:
                for tid in fill_trade_ids(tx):
                    self.remember_trade_instrument(tid, instrument)
            bot, strategy = self.tags_for_fill(tx)
            opened = tx.get("tradeOpened")
            if isinstance(opened, dict) and opened.get("tradeID"):
                if bot is not None or strategy is not None:
                    self.remember_trade_tags(str(opened["tradeID"]), bot, strategy)

    def remember(self, order_id: str, info: OrderInfo):
        self.orders[order_id] = info
        while len(self.orders) > self.limit:
            self.orders.pop(next(iter(self.orders)))

    def remember_trade_tags(self, trade_id: str, bot: str | None, strategy: str | None):
        self.trade_tags[trade_id] = (bot, strategy)
        while len(self.trade_tags) > self.limit:
            self.trade_tags.pop(next(iter(self.trade_tags)))

    def remember_trade_instrument(self, trade_id: str, instrument: str):
        self.trade_instruments[str(trade_id)] = instrument
        while len(self.trade_instruments) > self.limit:
            self.trade_instruments.pop(next(iter(self.trade_instruments)))

    def remember_fill_batch(self, batch_id: str):
        self.fill_batches[str(batch_id)] = None
        while len(self.fill_batches) > self.limit:
            self.fill_batches.pop(next(iter(self.fill_batches)))

    def get(self, order_id) -> OrderInfo | None:
        return self.orders.get(str(order_id)) if order_id is not None else None

    def instrument_for_trade(self, trade_id) -> str | None:
        return self.trade_instruments.get(str(trade_id)) if trade_id is not None else None

    def tags_for_fill(self, tx: dict) -> tuple[str | None, str | None]:
        bot, strategy = extract_fill_tags(tx)
        if bot is None or strategy is None:
            info = self.get(tx.get("orderID"))
            if info is not None:
                bot = bot or info.bot
                strategy = strategy or info.strategy
        if bot is None or strategy is None:
            for tid in fill_trade_ids(tx):
                if tid in self.trade_tags:
                    tb, ts = self.trade_tags[tid]
                    bot = bot or tb
                    strategy = strategy or ts
                    if bot is not None and strategy is not None:
                        break
        return bot, strategy


def fill_trade_ids(tx: dict) -> set[str]:
    ids = {str(item["tradeID"]) for item in tx.get("tradesClosed") or [] if item.get("tradeID")}
    for key in ("tradeReduced", "tradeOpened"):
        if (tx.get(key) or {}).get("tradeID"):
            ids.add(str(tx[key]["tradeID"]))
    return ids


def classify(tx: dict, orders: OrderBook | None = None, delayed=False) -> Event | None:
    """Return an Event for forwarded transaction types; None for everything else."""
    type_ = tx.get("type")
    if type_ not in FORWARDED:
        return None
    try:
        tx_id = int(tx["id"])
    except (KeyError, TypeError, ValueError):
        return None
    order, trade_ids, instrument = None, set(), tx.get("instrument")
    bot, strategy = None, None
    batch_id = str(tx["batchID"]) if tx.get("batchID") is not None else None
    if type_ == "ORDER_FILL":
        kinds = {"fill", FILL_KINDS.get(tx.get("reason"), ("fill_other", ""))[0]}
        trade_ids = fill_trade_ids(tx)
        if orders is not None:
            bot, strategy = orders.tags_for_fill(tx)
        else:
            bot, strategy = extract_fill_tags(tx)
    elif type_ in EXIT_ORDER_TYPES:
        reason = tx.get("reason")
        if reason == "ON_FILL":
            return None
        if orders is not None and batch_id is not None and batch_id in orders.fill_batches:
            return None
        raw_tid = tx.get("tradeID")
        if not raw_tid:
            return None
        tid = str(raw_tid)
        trade_ids = {tid}
        if instrument is None and orders is not None:
            instrument = orders.instrument_for_trade(tid)
        replaces_id = tx.get("replacesOrderID")
        order = orders.get(replaces_id) if (orders is not None and replaces_id) else None
        if instrument is None and order is not None:
            instrument = order.instrument
        kinds = {"exit_changed"}
    elif type_ == "ORDER_CANCEL":
        order = (orders.get(tx.get("orderID")) if orders else None) or OrderInfo()
        instrument = instrument or order.instrument
        if order.trade_id:
            trade_ids = {str(order.trade_id)}
            if instrument is None and orders is not None:
                instrument = orders.instrument_for_trade(order.trade_id)
        cancel_reason = tx.get("reason")
        is_exit_order = normalize_exit_type(order.type) is not None
        if is_exit_order and cancel_reason != "LINKED_TRADE_CLOSED":
            kinds = {"exit_changed"}
        else:
            kinds = {"cancel"}
    else:
        kinds = {"margin_call"}
    return Event(
        raw=tx,
        id=tx_id,
        type=type_,
        kinds=kinds,
        instrument=instrument,
        trade_ids=trade_ids,
        batch_id=batch_id,
        time=tx.get("time"),
        delayed=delayed,
        order=order,
        bot=bot,
        strategy=strategy,
    )


def _is_exit_change_event(event: Event) -> bool:
    return "exit_changed" in event.kinds


def _is_cancel_replaced_pair(cancel_ev: Event, create_ev: Event) -> bool:
    if cancel_ev.type != "ORDER_CANCEL" or create_ev.type not in EXIT_ORDER_TYPES:
        return False
    if cancel_ev.raw.get("reason") != "CLIENT_REQUEST_REPLACED":
        return False
    if str(cancel_ev.raw.get("replacedByOrderID") or "") == str(create_ev.id):
        return True
    if str(create_ev.raw.get("replacesOrderID") or "") == str(cancel_ev.raw.get("orderID") or ""):
        return True
    if cancel_ev.batch_id and create_ev.batch_id and cancel_ev.batch_id == create_ev.batch_id:
        cancel_type = normalize_exit_type(cancel_ev.order.type if cancel_ev.order else None)
        if cancel_type is None or cancel_type == create_ev.type:
            if (
                not cancel_ev.trade_ids
                or not create_ev.trade_ids
                or (cancel_ev.trade_ids & create_ev.trade_ids)
            ):
                return True
    return False


@dataclass
class Group:
    opened_at: float
    events: list[Event] = field(default_factory=list)
    window: float = 2.0

    @property
    def is_exit_change(self) -> bool:
        return bool(self.events) and all(_is_exit_change_event(e) for e in self.events)

    @property
    def trade_ids(self) -> set[str]:
        return set().union(*(event.trade_ids for event in self.events))

    def matches(self, event: Event) -> bool:
        """Same OANDA batch (unless both sides name disjoint trades), or the same trade
        within `window` seconds of BROKER event time (not local processing time).
        Exit-change events coalesce across trades/instruments within their burst window.
        Margin-call events never fold with any other event (even with the same batchID)."""
        if event.type in MARGIN_CALL_TYPES or any(
            other.type in MARGIN_CALL_TYPES for other in self.events
        ):
            return False
        if _is_exit_change_event(event):
            if self.is_exit_change:
                return any(
                    (event.batch_id and other.batch_id == event.batch_id)
                    or self._close_in_time(event, other)
                    for other in self.events
                )
            # An unknown-type CLIENT_REQUEST_REPLACED cancel waiting in a group pairs with its
            # replacement exit order and promotes that group to exit_changed.
            return any(_is_cancel_replaced_pair(other, event) for other in self.events)
        if self.is_exit_change:
            return any(_is_cancel_replaced_pair(event, other) for other in self.events)
        known = self.trade_ids
        disjoint = bool(event.trade_ids) and bool(known) and not (event.trade_ids & known)
        for other in self.events:
            if event.batch_id and other.batch_id == event.batch_id and not disjoint:
                return True
            if event.trade_ids & other.trade_ids and self._close_in_time(event, other):
                return True
        return False

    def _close_in_time(self, event: Event, other: Event) -> bool:
        first, second = parse_time(event.time), parse_time(other.time)
        if first is None or second is None:
            return True
        return abs((first - second).total_seconds()) <= self.window

    @property
    def ids(self):
        return [event.id for event in self.events]

    @property
    def event_id(self) -> str:
        """Stable across restarts and resends: the group's first transaction ID."""
        return f"oanda-tx-{min(self.ids)}"

    @property
    def kinds(self):
        return set().union(*(event.kinds for event in self.events))

    @property
    def instruments(self):
        return {event.instrument for event in self.events if event.instrument}

    @property
    def delayed(self):
        return any(event.delayed for event in self.events)


class Grouper:
    """Fold events of one batch, one trade within `window` seconds, or exit changes
    within `exit_change_window` seconds of broker time.

    A group becomes ready `window` seconds of local time after it opened, also for
    replayed events, so a linked cancel read from the stream right after replay still
    joins its fill. Groups leave the grouper only via `remove`, after they are committed.
    """

    def __init__(self, window=2.0, clock=time.monotonic, exit_change_window=3.0):
        self.window = window
        self.exit_change_window = exit_change_window
        self.clock = clock
        self.groups: list[Group] = []

    def candidates(self, event: Event) -> list[Group]:
        return [group for group in self.groups if group.matches(event)]

    def add(self, event: Event, separate: bool = False):
        """Join the one matching group. With several candidates, prefer the one that
        shares a trade; if none does, the event stays separate rather than guessing.
        Margin-call events always stay separate and flush immediately (window=0.0)."""
        is_margin_call = event.type in MARGIN_CALL_TYPES
        matches = [] if (separate or is_margin_call) else self.candidates(event)
        if len(matches) > 1:
            sharing = [g for g in matches if event.trade_ids & g.trade_ids]
            matches = sharing if len(sharing) == 1 else []
        if matches:
            target = matches[0]
            target.events.append(event)
            if _is_exit_change_event(event) or target.is_exit_change:
                for member in target.events:
                    member.kinds = {"exit_changed"}
                target.window = max(target.window, self.exit_change_window)
            return target
        if is_margin_call:
            group_window = 0.0
        elif _is_exit_change_event(event):
            group_window = self.exit_change_window
        else:
            group_window = self.window
        group = Group(opened_at=self.clock(), events=[event], window=group_window)
        self.groups.append(group)
        return group

    def ready(self) -> list[Group]:
        now = self.clock()
        return [g for g in self.groups if now - g.opened_at >= g.window]

    def remove(self, group: Group):
        self.groups = [g for g in self.groups if g is not group]

    def due(self) -> list[Group]:
        ready = self.ready()
        for group in ready:
            self.remove(group)
        return ready

    def drain(self) -> list[Group]:
        ready, self.groups = self.groups, []
        return ready

    def pending_ids(self) -> set[int]:
        return {id_ for group in self.groups for id_ in group.ids}


# ---------------------------------------------------------------------------- rendering
def _closed_units(tx: dict) -> Decimal:
    total = sum((absolute(item.get("units")) for item in tx.get("tradesClosed") or []), Decimal())
    return total + absolute((tx.get("tradeReduced") or {}).get("units"))


def _price(tx: dict):
    return tx.get("price") or tx.get("fullVWAP")


def _tag_suffix(bot: str | None, strategy: str | None) -> str:
    parts = []
    if bot:
        parts.append(f"bot: {bot}")
    if strategy:
        parts.append(f"strategy: {strategy}")
    return f" [{', '.join(parts)}]" if parts else ""


def _fill_subject(
    tx: dict, currency: str | None, *, bot: str | None = None, strategy: str | None = None
) -> str:
    label = FILL_KINDS.get(tx.get("reason"), ("", "order"))[1] or "order"
    name = display(tx.get("instrument"))
    price = _price(tx)
    closed = _closed_units(tx)
    pl = signed(tx.get("pl"))
    money = f", {pl} {currency}" if pl and currency else (f", P&L {pl}" if pl else "")
    suffix = _tag_suffix(bot, strategy)
    if closed:
        size = f"{closed.normalize():f} {plural(closed)}"
        return f"{name} {label} filled: {size} closed at {price}{money}{suffix}"
    units = absolute(tx.get("units"))
    side = "buy" if not str(tx.get("units", "")).startswith("-") else "sell"
    return f"{name} {label} filled: {side} {units.normalize():f} {plural(units)} at {price}{suffix}"


def _cancel_line(event: Event) -> str:
    tx = event.raw
    info = event.order or OrderInfo()
    what = ORDER_LABELS.get(info.type or "", "")
    what = f"{what} order" if what else "order"
    trade = f" for trade {info.trade_id}" if info.trade_id else ""
    return f"{what} {tx.get('orderID')}{trade} cancelled ({tx.get('reason', 'no reason given')})"


def _margin_subject(tx: dict) -> str:
    return {
        "MARGIN_CALL_ENTER": "Margin call entered",
        "MARGIN_CALL_EXTEND": f"Margin call extended (#{tx.get('extensionNumber', '?')})",
        "MARGIN_CALL_EXIT": "Margin call exited",
    }[tx["type"]]


def _margin_status_lines(tx: dict) -> list[str]:
    type_ = tx.get("type")
    if type_ == "MARGIN_CALL_ENTER":
        return [
            "Status: Account has entered a margin call. Margin closeout risk is active.",
            "Action: Review open positions, unrealized P&L, and available margin immediately; "
            "reduce exposure or add margin.",
        ]
    if type_ == "MARGIN_CALL_EXTEND":
        ext = tx.get("extensionNumber")
        ext_label = f"#{ext}" if ext is not None else "(extension number unavailable)"
        return [
            f"Status: Margin call extended ({ext_label}). Account remains in margin call "
            "and at risk of margin closeout.",
            "Action: Review open positions and margin utilization immediately; "
            "reduce exposure or add margin.",
        ]
    return [
        "Status: Account has exited margin call.",
        "Action: Verify remaining open positions, protective stops, and whether any trades "
        "were closed during the margin event.",
    ]


def primary(group: Group) -> Event:
    for wanted in ("MARGIN_CALL_ENTER", "MARGIN_CALL_EXTEND", "MARGIN_CALL_EXIT", "ORDER_FILL"):
        for event in group.events:
            if event.type == wanted:
                return event
    return group.events[0]


@dataclass
class ExitChange:
    action: str  # "moved" | "added" | "removed"
    exit_type: str
    instrument: str | None
    trade_id: str | None
    old_value: str | None
    new_value: str | None
    tx_ids: list[int] = field(default_factory=list)


def _exit_value_from_create(tx: dict, exit_type: str) -> str | None:
    key = "distance" if exit_type == "TRAILING_STOP_LOSS_ORDER" else "price"
    val = tx.get(key)
    return str(val) if val is not None else None


def _exit_value_from_info(info: OrderInfo | None, exit_type: str) -> str | None:
    if info is None:
        return None
    return info.distance if exit_type == "TRAILING_STOP_LOSS_ORDER" else info.price


def fold_exit_changes(group: Group) -> list[ExitChange]:
    """Fold cancel+replace exit pairs and standalone add/remove events into clean ExitChanges."""
    ordered = sorted(group.events, key=lambda e: e.id)
    cancels = [e for e in ordered if e.type == "ORDER_CANCEL"]
    creates = [e for e in ordered if e.type in EXIT_ORDER_TYPES]
    matched_cancels: set[int] = set()
    matched_creates: set[int] = set()
    raw_changes: list[ExitChange] = []

    for c in cancels:
        for r in creates:
            if r.id in matched_creates:
                continue
            if _is_cancel_replaced_pair(c, r):
                matched_cancels.add(c.id)
                matched_creates.add(r.id)
                exit_type = r.type
                old_val = _exit_value_from_info(c.order, exit_type) or _exit_value_from_info(
                    r.order, exit_type
                )
                new_val = _exit_value_from_create(r.raw, exit_type)
                tid = (
                    str(r.raw["tradeID"])
                    if r.raw.get("tradeID") is not None
                    else (c.order.trade_id if c.order else None)
                )
                raw_changes.append(
                    ExitChange(
                        action="moved",
                        exit_type=exit_type,
                        instrument=r.instrument or c.instrument,
                        trade_id=tid,
                        old_value=old_val,
                        new_value=new_val,
                        tx_ids=[c.id, r.id],
                    )
                )
                break

    for r in creates:
        if r.id in matched_creates:
            continue
        exit_type = r.type
        new_val = _exit_value_from_create(r.raw, exit_type)
        tid = str(r.raw["tradeID"]) if r.raw.get("tradeID") is not None else None
        if r.raw.get("replacesOrderID") or r.raw.get("reason") == "REPLACEMENT":
            old_val = _exit_value_from_info(r.order, exit_type)
            raw_changes.append(
                ExitChange(
                    action="moved",
                    exit_type=exit_type,
                    instrument=r.instrument,
                    trade_id=tid,
                    old_value=old_val,
                    new_value=new_val,
                    tx_ids=[r.id],
                )
            )
        else:
            raw_changes.append(
                ExitChange(
                    action="added",
                    exit_type=exit_type,
                    instrument=r.instrument,
                    trade_id=tid,
                    old_value=None,
                    new_value=new_val,
                    tx_ids=[r.id],
                )
            )

    for c in cancels:
        if c.id in matched_cancels:
            continue
        exit_type = normalize_exit_type(c.order.type if c.order else None) or "STOP_LOSS_ORDER"
        old_val = _exit_value_from_info(c.order, exit_type)
        tid = c.order.trade_id if c.order else None
        raw_changes.append(
            ExitChange(
                action="removed",
                exit_type=exit_type,
                instrument=c.instrument,
                trade_id=tid,
                old_value=old_val,
                new_value=None,
                tx_ids=[c.id],
            )
        )

    # Coalesce consecutive moves for the same (trade_id, exit_type) within one burst.
    coalesced: list[ExitChange] = []
    by_key: dict[tuple[str, str], ExitChange] = {}
    for ch in sorted(raw_changes, key=lambda x: min(x.tx_ids)):
        key = (ch.trade_id, ch.exit_type) if ch.trade_id else None
        if key and ch.action == "moved" and key in by_key and by_key[key].action == "moved":
            prev = by_key[key]
            prev.new_value = ch.new_value
            prev.instrument = prev.instrument or ch.instrument
            prev.tx_ids.extend(ch.tx_ids)
        else:
            coalesced.append(ch)
            if key:
                by_key[key] = ch
    return coalesced


def format_exit_change_line(change: ExitChange) -> str:
    name = display(change.instrument)
    label = ORDER_LABELS.get(change.exit_type, "exit")
    trade_part = f" (trade {change.trade_id})" if change.trade_id else ""
    if change.exit_type == "TRAILING_STOP_LOSS_ORDER":
        if change.action == "moved":
            if change.old_value and change.new_value:
                return (
                    f"{name} trailing stop distance moved "
                    f"{change.old_value} → {change.new_value}{trade_part}"
                )
            return f"{name} trailing stop distance set to {change.new_value}{trade_part}"
        if change.action == "added":
            return f"{name} trailing stop added (distance {change.new_value}){trade_part}"
        if change.old_value:
            return f"{name} trailing stop removed (was distance {change.old_value}){trade_part}"
        return f"{name} trailing stop removed{trade_part}"
    if change.action == "moved":
        if change.old_value and change.new_value:
            return f"{name} {label} moved {change.old_value} → {change.new_value}{trade_part}"
        return f"{name} {label} moved to {change.new_value}{trade_part}"
    if change.action == "added":
        return f"{name} {label} added at {change.new_value}{trade_part}"
    if change.old_value:
        return f"{name} {label} removed (was {change.old_value}){trade_part}"
    return f"{name} {label} removed{trade_part}"


def _exit_changes_header(changes: list[ExitChange]) -> str:
    if len(changes) == 1:
        return format_exit_change_line(changes[0])
    n_trades = len({c.trade_id for c in changes if c.trade_id}) or len(changes)
    unit = "trade" if n_trades == 1 else "trades"
    if all(
        c.action == "moved" and c.exit_type in {"STOP_LOSS_ORDER", "GUARANTEED_STOP_LOSS_ORDER"}
        for c in changes
    ):
        return f"Stop-losses moved on {n_trades} {unit}"
    if all(c.action == "moved" and c.exit_type == "TAKE_PROFIT_ORDER" for c in changes):
        return f"Take-profits moved on {n_trades} {unit}"
    if all(c.exit_type == "TRAILING_STOP_LOSS_ORDER" for c in changes):
        return f"Trailing stops updated on {n_trades} {unit}"
    return f"Exit changes on {n_trades} {unit}"


def subject_for(group: Group, currency: str | None) -> str:
    if group.is_exit_change:
        changes = fold_exit_changes(group)
        text = _exit_changes_header(changes) if changes else "Exit updated"
        return ("[delayed] " if group.delayed else "") + text
    lead = primary(group)
    if lead.type == "ORDER_FILL":
        text = _fill_subject(lead.raw, currency, bot=lead.bot, strategy=lead.strategy)
    elif lead.type == "ORDER_CANCEL":
        line = _cancel_line(lead)
        text = (
            f"{display(lead.instrument)} {line}" if lead.instrument else line[0].upper() + line[1:]
        )
    else:
        text = _margin_subject(lead.raw)
    others = len(group.events) - 1
    if others:
        text += f" (+{others} related)"
    return ("[delayed] " if group.delayed else "") + text


def _event_lines(event: Event, currency: str | None) -> list[str]:
    tx = event.raw
    lines = [f"- Transaction {event.id}: {event.type}"]
    if event.type == "ORDER_FILL":
        reason = tx.get("reason")
        label = FILL_KINDS.get(reason, ("", "other"))[1]
        lines.append(f"  Reason: {label} ({reason})")
        lines.append(f"  Instrument: {tx.get('instrument')}")
        lines.append(f"  Units: {tx.get('units')}")
        closed = _closed_units(tx)
        if closed:
            lines.append(f"  Units closed: {closed.normalize():f}")
        lines.append(f"  Price: {_price(tx)}")
        pl = signed(tx.get("pl"))
        if pl is not None:
            lines.append(f"  Realized P&L: {pl}{' ' + currency if currency else ''}")
        for key, label in (("financing", "Financing"), ("commission", "Commission")):
            if tx.get(key) not in (None, "0", "0.0000"):
                lines.append(f"  {label}: {tx.get(key)}")
        lines.append(f"  Order ID: {tx.get('orderID')}")
        if event.bot:
            lines.append(f"  Bot: {event.bot}")
        if event.strategy:
            lines.append(f"  Strategy: {event.strategy}")
    elif event.type == "ORDER_CANCEL":
        lines.append(f"  Detail: {_cancel_line(event)}")
        lines.append(f"  Reason: {tx.get('reason')}")
        if event.instrument:
            lines.append(f"  Instrument: {event.instrument}")
    else:
        if tx.get("extensionNumber") is not None:
            lines.append(f"  Extension: {tx.get('extensionNumber')}")
    if event.trade_ids:
        lines.append(f"  Trade IDs: {', '.join(sorted(event.trade_ids, key=int))}")
    lines.append(f"  Event time: {event.time}")
    return lines


def body_for(group: Group, currency: str | None) -> str:
    if group.is_exit_change:
        changes = fold_exit_changes(group)
        header = _exit_changes_header(changes) if changes else "Exit updated"
        trades = sorted(set().union(*(e.trade_ids for e in group.events)), key=int)
        lead = sorted(group.events, key=lambda e: e.id)[0]
        lines = [
            "OANDA practice-account exit change (informational notification from oanda-listener).",
            "",
            header,
            "",
        ]
        for change in changes:
            lines.append(f"- {format_exit_change_line(change)}")
        lines += [
            "",
            f"Trade IDs: {', '.join(trades) or 'n/a'}",
            f"Transaction IDs: {', '.join(str(i) for i in sorted(group.ids))}",
            f"Event time: {lead.time}",
            "Delivery: "
            + ("DELAYED (caught up after a reconnect or downtime)" if group.delayed else "live"),
            "",
            "No reply is needed. The listener is read-only and never trades.",
        ]
        return "\n".join(lines)
    lead = primary(group)
    trades = sorted(set().union(*(e.trade_ids for e in group.events)), key=int)
    lines = [
        "OANDA practice-account event (informational notification from oanda-listener).",
        "",
        f"Instrument: {lead.instrument or 'n/a (account-wide)'}",
    ]
    if lead.type == "ORDER_FILL":
        tx = lead.raw
        lines += [
            f"Units: {tx.get('units')}",
            f"Price: {_price(tx)}",
            f"Reason: {tx.get('reason')}",
            f"Realized P&L: {signed(tx.get('pl')) or 'n/a'}"
            + (f" {currency}" if currency and tx.get("pl") else ""),
        ]
        if lead.bot:
            lines.append(f"Bot: {lead.bot}")
        if lead.strategy:
            lines.append(f"Strategy: {lead.strategy}")
    elif lead.type == "ORDER_CANCEL":
        lines.append(f"Reason: {lead.raw.get('reason')}")
    else:
        lines.append(f"Reason: {lead.type}")
        lines += _margin_status_lines(lead.raw)
    lines += [
        f"Trade IDs: {', '.join(trades) or 'n/a'}",
        f"Transaction IDs: {', '.join(str(i) for i in sorted(group.ids))}",
        f"Event time: {lead.time}",
        "Delivery: "
        + ("DELAYED (caught up after a reconnect or downtime)" if group.delayed else "live"),
        "",
        "Details:",
    ]
    for event in sorted(group.events, key=lambda e: e.id):
        lines += _event_lines(event, currency)
    lines += [
        "",
        "No reply is needed. The listener is read-only and never trades.",
    ]
    return "\n".join(lines)


def is_late(event_time: str | None, threshold: float, now: datetime | None = None) -> bool:
    when = parse_time(event_time)
    if when is None:
        return False
    now = now or datetime.now(UTC)
    return (now - when).total_seconds() > threshold
