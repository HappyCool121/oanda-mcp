"""Live-state protective classification, bot identity, mutation tokens, and local action journal."""

import fcntl
import json
import os
import re
import secrets
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Literal

from .config import DEFAULT_CONFIRMATION_TTL_SECONDS, Settings
from .pnl import format_rfc3339, parse_utc_timestamp
from .pricing import dec
from .safety import SafetyError

Classification = Literal["protective", "risk_increasing", "unknown"]

ENTRY_ORDER_TYPES = frozenset({"LIMIT", "STOP", "MARKET_IF_TOUCHED"})
PROTECTIVE_ORDER_TYPES = frozenset(
    {"STOP_LOSS", "TAKE_PROFIT", "TRAILING_STOP_LOSS", "GUARANTEED_STOP_LOSS"}
)
MAX_CLIENT_EXTENSION_LEN = 128
BOT_TAG_PREFIX = "bot:"
MAX_BOT_NAME_LEN = MAX_CLIENT_EXTENSION_LEN - len(BOT_TAG_PREFIX)
BOT_NAME_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,123}")
CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")
MAX_REASON_LEN = 500
MAX_JOURNAL_LIMIT = 500


def validate_bot_name(value: str | None) -> str | None:
    """Validate and normalize an explicit bot name (or return None if blank/unset)."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise SafetyError("bot name must be a string")
    cleaned = value.strip()
    if not cleaned:
        return None
    if CONTROL_CHARS.search(cleaned):
        raise SafetyError("bot name must not contain control characters")
    if cleaned.startswith(BOT_TAG_PREFIX):
        cleaned = cleaned[len(BOT_TAG_PREFIX) :].strip()
    if not cleaned:
        return None
    if len(cleaned) > MAX_BOT_NAME_LEN:
        raise SafetyError(
            f"bot name exceeds OANDA tag limit ({len(cleaned)} > {MAX_BOT_NAME_LEN} chars)"
        )
    if not BOT_NAME_PATTERN.fullmatch(cleaned):
        raise SafetyError("bot name may contain letters, digits, '.', '_' and '-' only")
    return cleaned


def resolve_bot_name(settings: Settings, explicit_bot: str | None = None) -> str:
    """Resolve bot identity: OANDA_BOT_NAME env var > explicit bot arg > 'unknown'."""
    env_bot = validate_bot_name(settings.bot_name)
    if env_bot is not None:
        return env_bot
    arg_bot = validate_bot_name(explicit_bot)
    if arg_bot is not None:
        return arg_bot
    return "unknown"


def validate_strategy(value: str | None) -> str | None:
    """Validate optional strategy tag against OANDA's 128-char clientExtensions.comment limit."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise SafetyError("strategy must be a string")
    if CONTROL_CHARS.search(value) or "\n" in value or "\r" in value:
        raise SafetyError("strategy must not contain control characters or newlines")
    cleaned = value.strip()
    if not cleaned:
        return None
    if len(cleaned) > MAX_CLIENT_EXTENSION_LEN:
        raise SafetyError(
            f"strategy exceeds OANDA clientExtensions.comment limit "
            f"({len(cleaned)} > {MAX_CLIENT_EXTENSION_LEN} chars)"
        )
    return cleaned


def build_client_extensions(
    bot: str, strategy: str | None = None, existing: dict | None = None
) -> dict:
    """Merge bot/strategy into OANDA clientExtensions while preserving existing metadata."""
    merged = dict(existing) if isinstance(existing, dict) else {}
    merged["tag"] = f"{BOT_TAG_PREFIX}{bot}"
    if strategy is not None:
        merged["comment"] = strategy
    return merged


def parse_client_extensions(ext: dict | None) -> tuple[str | None, str | None]:
    """Extract (bot, strategy) from an OANDA clientExtensions dict."""
    if not isinstance(ext, dict):
        return None, None
    bot = None
    raw_tag = ext.get("tag")
    if isinstance(raw_tag, str):
        stripped_tag = raw_tag.strip()
        if stripped_tag.startswith(BOT_TAG_PREFIX):
            candidate = stripped_tag[len(BOT_TAG_PREFIX) :].strip()
            if candidate:
                bot = candidate
    strategy = None
    raw_comment = ext.get("comment")
    if isinstance(raw_comment, str):
        stripped_comment = raw_comment.strip()
        if stripped_comment:
            strategy = stripped_comment
    return bot, strategy


def extract_fill_tags(tx: dict) -> tuple[str | None, str | None]:
    """Extract (bot, strategy) from an OANDA ORDER_FILL transaction."""
    bot: str | None = None
    strategy: str | None = None
    candidates: list[dict | None] = []
    opened = tx.get("tradeOpened")
    if isinstance(opened, dict):
        candidates.append(opened.get("clientExtensions"))
    candidates.append(tx.get("clientExtensions"))
    reduced = tx.get("tradeReduced")
    if isinstance(reduced, dict):
        candidates.append(reduced.get("clientExtensions"))
    closed = tx.get("tradesClosed")
    if isinstance(closed, list):
        for item in closed:
            if isinstance(item, dict):
                candidates.append(item.get("clientExtensions"))
    for ext in candidates:
        b, s = parse_client_extensions(ext)
        if bot is None and b is not None:
            bot = b
        if strategy is None and s is not None:
            strategy = s
        if bot is not None and strategy is not None:
            break
    return bot, strategy


def validate_reason(reason: str | None) -> str:
    """Autonomous mutations require a non-empty free-text reason."""
    if not isinstance(reason, str):
        raise SafetyError("Autonomous execution requires a non-empty reason")
    if CONTROL_CHARS.search(reason):
        raise SafetyError("reason must not contain control characters")
    cleaned = " ".join(reason.split())
    if not cleaned:
        raise SafetyError("Autonomous execution requires a non-empty reason")
    if len(cleaned) > MAX_REASON_LEN:
        raise SafetyError(f"reason must be at most {MAX_REASON_LEN} characters")
    return cleaned


@dataclass(frozen=True)
class ClassificationResult:
    classification: Classification
    reasons: tuple[str, ...]
    before: list[dict] = field(default_factory=list)
    after: list[dict] = field(default_factory=list)


def _combine_classifications(items: list[Classification]) -> Classification:
    if not items:
        return "unknown"
    if any(item == "unknown" for item in items):
        return "unknown"
    if any(item == "risk_increasing" for item in items):
        return "risk_increasing"
    return "protective"


def classify_modify_position(
    trades: list[dict],
    instrument: str,
    *,
    stop_loss: Decimal | None,
    take_profit: Decimal | None,
    trailing_distance: Decimal | None,
    remove_trailing_stop: bool,
    quote: dict | None = None,
) -> ClassificationResult:
    """Classify a modify_position request against LIVE trade state (fail closed on any doubt).

    Protective allowlist (owner's locked rules):
    - tightening a fixed stop (strictly toward market)
    - adding a missing fixed stop
    - adding a trailing stop, or tightening its distance (strictly smaller distance)

    Everything else — including any take_profit edit (TP-only or mixed SL+TP), widening or
    unchanged stops, loosening or removing a trailing stop, mixed effects across multiple
    trades, or ambiguous/missing live trade fields — classifies as non-protective and requires
    explicit owner approval.
    """
    if not trades:
        return ClassificationResult("unknown", ("no live open trades found",))

    reasons: list[str] = []
    verdicts: list[Classification] = []
    before_rows: list[dict] = []
    after_rows: list[dict] = []

    if take_profit is not None:
        verdicts.append("risk_increasing")
        reasons.append("take_profit changes are not in the protective allowlist")
    if remove_trailing_stop:
        verdicts.append("risk_increasing")
        reasons.append("removing a trailing stop is risk-increasing")

    for trade in trades:
        tid = str(trade.get("id") or "?")
        existing_stop = trade.get("stopLossOrder") or {}
        existing_take = trade.get("takeProfitOrder") or {}
        existing_trailing = trade.get("trailingStopLossOrder") or {}
        before_rows.append(
            {
                "trade_id": tid,
                "instrument": trade.get("instrument"),
                "units": trade.get("currentUnits"),
                "stop_loss": existing_stop.get("price"),
                "take_profit": existing_take.get("price"),
                "trailing_stop_distance": existing_trailing.get("distance"),
                "trailing_stop_value": existing_trailing.get("trailingStopValue"),
            }
        )
        after_rows.append(
            {
                "trade_id": tid,
                "stop_loss": (
                    str(stop_loss) if stop_loss is not None else existing_stop.get("price")
                ),
                "take_profit": (
                    str(take_profit) if take_profit is not None else existing_take.get("price")
                ),
                "trailing_stop_distance": (
                    None
                    if remove_trailing_stop
                    else (
                        str(trailing_distance)
                        if trailing_distance is not None
                        else existing_trailing.get("distance")
                    )
                ),
            }
        )

        if trade.get("state") != "OPEN" or trade.get("instrument") != instrument:
            verdicts.append("unknown")
            reasons.append(f"trade {tid}: live state/instrument mismatch")
            continue
        try:
            units = dec(trade["currentUnits"])
        except (KeyError, ArithmeticError, SafetyError):
            verdicts.append("unknown")
            reasons.append(f"trade {tid}: unreadable currentUnits")
            continue
        if units == 0:
            verdicts.append("unknown")
            reasons.append(f"trade {tid}: zero units")
            continue
        sign = 1 if units > 0 else -1

        if stop_loss is not None:
            if not existing_stop:
                verdicts.append("protective")
                reasons.append(f"trade {tid}: add missing fixed stop-loss at {stop_loss}")
            else:
                raw_old = existing_stop.get("price")
                if raw_old is None:
                    verdicts.append("unknown")
                    reasons.append(f"trade {tid}: existing stop-loss lacks price")
                else:
                    try:
                        old_stop = dec(raw_old)
                    except (ArithmeticError, SafetyError):
                        verdicts.append("unknown")
                        reasons.append(f"trade {tid}: unreadable existing stop-loss price")
                    else:
                        if (stop_loss - old_stop) * sign > 0:
                            verdicts.append("protective")
                            reasons.append(
                                f"trade {tid}: tighten stop-loss {old_stop} -> {stop_loss}"
                            )
                        elif stop_loss == old_stop:
                            verdicts.append("risk_increasing")
                            reasons.append(
                                f"trade {tid}: stop-loss unchanged at {stop_loss} "
                                "(not strictly tightening)"
                            )
                        else:
                            verdicts.append("risk_increasing")
                            reasons.append(
                                f"trade {tid}: widen stop-loss {old_stop} -> {stop_loss}"
                            )

        if trailing_distance is not None:
            if not existing_trailing:
                verdicts.append("protective")
                reasons.append(f"trade {tid}: add trailing stop (distance {trailing_distance})")
            else:
                raw_old_dist = existing_trailing.get("distance")
                raw_old_trigger = existing_trailing.get("trailingStopValue")
                if raw_old_dist is None:
                    verdicts.append("unknown")
                    reasons.append(f"trade {tid}: existing trailing stop lacks distance")
                elif raw_old_trigger is None:
                    verdicts.append("unknown")
                    reasons.append(f"trade {tid}: existing trailing stop lacks trailingStopValue")
                elif quote is None or quote.get("stale") or not quote.get("tradeable", True):
                    verdicts.append("unknown")
                    reasons.append(
                        f"trade {tid}: fresh tradeable live quote unavailable for trailing stop"
                    )
                else:
                    raw_exit = quote.get("bid") if sign > 0 else quote.get("ask")
                    if raw_exit is None:
                        verdicts.append("unknown")
                        reasons.append(f"trade {tid}: live exit quote missing for trailing stop")
                    else:
                        try:
                            old_dist = dec(raw_old_dist)
                            old_trigger = dec(raw_old_trigger)
                            current_exit = dec(raw_exit)
                        except (ArithmeticError, SafetyError):
                            verdicts.append("unknown")
                            reasons.append(
                                f"trade {tid}: unreadable trailing stop distance/trigger/quote"
                            )
                        else:
                            new_trigger = current_exit - sign * trailing_distance
                            if trailing_distance > old_dist:
                                verdicts.append("risk_increasing")
                                reasons.append(
                                    f"trade {tid}: loosen trailing distance "
                                    f"{old_dist} -> {trailing_distance}"
                                )
                            elif trailing_distance == old_dist:
                                verdicts.append("risk_increasing")
                                reasons.append(
                                    f"trade {tid}: trailing distance unchanged at "
                                    f"{trailing_distance} (not strictly tightening)"
                                )
                            elif (new_trigger - old_trigger) * sign < 0:
                                verdicts.append("risk_increasing")
                                reasons.append(
                                    f"trade {tid}: replacing trailing stop on pullback would "
                                    f"widen active trigger {old_trigger} -> {new_trigger}"
                                )
                            else:
                                verdicts.append("protective")
                                reasons.append(
                                    f"trade {tid}: tighten trailing distance "
                                    f"{old_dist} -> {trailing_distance} "
                                    f"(trigger {old_trigger} -> {new_trigger})"
                                )

    return ClassificationResult(
        classification=_combine_classifications(verdicts),
        reasons=tuple(reasons),
        before=before_rows,
        after=after_rows,
    )


def classify_close_position(
    instrument: str,
    expected_units: dict[str, Decimal],
    available_by_side: dict[str, Decimal],
) -> ClassificationResult:
    """Partial or full close of existing open units is protective."""
    if not expected_units:
        return ClassificationResult("unknown", ("no open units selected to close",))
    reasons, before_rows, after_rows = [], [], []
    for side, qty in expected_units.items():
        avail = available_by_side.get(side, Decimal(0))
        if qty <= 0 or avail <= 0 or qty > avail:
            return ClassificationResult(
                "unknown", (f"{instrument} {side}: invalid close quantity {qty} vs {avail}",)
            )
        kind = "full close" if qty == avail else "partial close"
        reasons.append(f"{instrument} {side}: {kind} ({qty} of {avail} units)")
        before_rows.append({"instrument": instrument, "side": side, "open_units": str(avail)})
        after_rows.append(
            {
                "instrument": instrument,
                "side": side,
                "closed_units": str(qty),
                "remaining_units": str(avail - qty),
            }
        )
    return ClassificationResult("protective", tuple(reasons), before=before_rows, after=after_rows)


def classify_cancel_orders(orders_raw: list[dict]) -> ClassificationResult:
    """Only pending entry order cancels are protective; protective/unknown orders fail closed."""
    if not orders_raw:
        return ClassificationResult("unknown", ("no pending orders matched",))
    verdicts: list[Classification] = []
    reasons: list[str] = []
    before_rows: list[dict] = []
    after_rows: list[dict] = []
    for order in orders_raw:
        oid = str(order.get("id") or "?")
        order_type = order.get("type")
        state = order.get("state")
        before_rows.append(
            {
                "order_id": oid,
                "type": order_type,
                "state": state,
                "instrument": order.get("instrument"),
                "units": order.get("units"),
                "price": order.get("price"),
                "trade_id": order.get("tradeID"),
            }
        )
        after_rows.append({"order_id": oid, "status": "cancelled"})
        if state != "PENDING":
            verdicts.append("unknown")
            reasons.append(f"order {oid}: state is {state!r}, not PENDING")
        elif order_type in ENTRY_ORDER_TYPES:
            verdicts.append("protective")
            reasons.append(f"order {oid}: cancel pending {order_type} entry order")
        elif order_type in PROTECTIVE_ORDER_TYPES:
            verdicts.append("risk_increasing")
            reasons.append(
                f"order {oid}: cancelling protective {order_type} order is risk-increasing"
            )
        else:
            verdicts.append("unknown")
            reasons.append(f"order {oid}: unknown order type {order_type!r}")
    return ClassificationResult(
        classification=_combine_classifications(verdicts),
        reasons=tuple(reasons),
        before=before_rows,
        after=after_rows,
    )


# ------------------------------------------------------------------ Single-use mutation tokens


@dataclass
class PreparedMutation:
    tool: str
    fingerprint: str
    expires_at: datetime
    used: bool = False


class MutationTokenStore:
    """Process-local single-use confirmation tokens for owner-approved non-protective mutations."""

    def __init__(self, ttl_seconds: int = DEFAULT_CONFIRMATION_TTL_SECONDS):
        self.ttl_seconds = ttl_seconds
        self.tokens: dict[str, PreparedMutation] = {}

    def prune(self, now: datetime):
        self.tokens = {
            tok: item
            for tok, item in self.tokens.items()
            if item.expires_at > now and not item.used
        }

    def issue(self, tool: str, fingerprint: str, now: datetime) -> tuple[str, datetime]:
        self.prune(now)
        token = secrets.token_urlsafe(32)
        expiry = now + timedelta(seconds=self.ttl_seconds)
        self.tokens[token] = PreparedMutation(tool=tool, fingerprint=fingerprint, expires_at=expiry)
        return token, expiry

    def consume(self, token: str, tool: str, fingerprint: str, now: datetime):
        self.prune(now)
        item = self.tokens.get(token)
        if not item:
            raise SafetyError("Invalid or expired confirmation_token; prepare again")
        if item.used:
            raise SafetyError("Confirmation token already used; never retry it")
        if item.expires_at <= now:
            raise SafetyError("Expired confirmation token; prepare again")
        item.used = True
        if item.tool != tool or item.fingerprint != fingerprint:
            raise SafetyError(
                "Confirmation token does not match requested mutation parameters; prepare again"
            )


# ------------------------------------------------------------------ Local action journal


def action_journal_path_from_env(settings: Settings | None = None) -> Path:
    if settings is not None and settings.action_journal_path:
        return Path(settings.action_journal_path).expanduser()
    env_path = os.environ.get("OANDA_ACTION_JOURNAL_PATH")
    if env_path and env_path.strip():
        return Path(env_path.strip()).expanduser()
    data_dir = os.environ.get("OANDA_DATA_DIR") or os.environ.get("OANDA_MCP_HOME")
    if data_dir and data_dir.strip():
        return Path(data_dir.strip()).expanduser() / "action-journal.jsonl"
    return Path.home() / ".local" / "share" / "oanda-mcp" / "action-journal.jsonl"


class ActionJournal:
    """Append-only local JSONL journal (0600) recording every autonomous protective action."""

    def __init__(self, path: Path | str):
        self.path = Path(path).expanduser()

    def append(
        self,
        *,
        timestamp: datetime,
        bot: str,
        tool: str,
        reason: str,
        instrument: str | None,
        target_ids: list[str],
        classification: ClassificationResult,
        transaction_ids: list[str],
        status: str,
        error: str | None = None,
    ) -> dict:
        entry: dict = {
            "id": secrets.token_hex(12),
            "timestamp": format_rfc3339(timestamp),
            "bot": bot,
            "tool": tool,
            "reason": reason,
            "instrument": instrument,
            "target_ids": [str(tid) for tid in target_ids],
            "classification": classification.classification,
            "classification_details": list(classification.reasons),
            "before": classification.before,
            "after": classification.after,
            "transaction_ids": [str(tx) for tx in transaction_ids if tx],
            "status": status,
        }
        if error is not None:
            clean_err = CONTROL_CHARS.sub(" ", str(error)).strip()[:300]
            if clean_err:
                entry["error"] = clean_err
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        payload = (json.dumps(entry, separators=(",", ":"), sort_keys=True) + "\n").encode("utf-8")
        fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            try:
                os.fchmod(fd, 0o600)
                view = memoryview(payload)
                while view:
                    written = os.write(fd, view)
                    if written <= 0:
                        raise OSError("short write to action journal")
                    view = view[written:]
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)
        return entry

    def read(
        self,
        *,
        limit: int = 50,
        bot: str | None = None,
        instrument: str | None = None,
        tool: str | None = None,
        start: str | datetime | None = None,
        end: str | datetime | None = None,
    ) -> dict:
        if not 1 <= int(limit) <= MAX_JOURNAL_LIMIT:
            raise SafetyError(f"limit must be between 1 and {MAX_JOURNAL_LIMIT}")
        target_limit = int(limit)
        bot_filter = validate_bot_name(bot) if bot is not None else None
        tool_filter = tool.strip() if isinstance(tool, str) and tool.strip() else None
        start_dt = parse_utc_timestamp(start, "start") if start is not None else None
        end_dt = parse_utc_timestamp(end, "end") if end is not None else None
        if start_dt is not None and end_dt is not None and start_dt > end_dt:
            raise SafetyError("start must not be after end")

        if not self.path.exists():
            return {"entries": [], "count": 0, "total_matched": 0, "truncated": False}

        matched: list[dict] = []
        with self.path.open("r", encoding="utf-8") as handle:
            for raw_line in handle:
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    item = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if not isinstance(item, dict):
                    continue
                if bot_filter is not None and item.get("bot") != bot_filter:
                    continue
                if instrument is not None and item.get("instrument") != instrument:
                    continue
                if tool_filter is not None and item.get("tool") != tool_filter:
                    continue
                if start_dt is not None or end_dt is not None:
                    ts = item.get("timestamp")
                    if not ts:
                        continue
                    try:
                        entry_dt = parse_utc_timestamp(ts, "timestamp")
                    except SafetyError:
                        continue
                    if start_dt is not None and entry_dt < start_dt:
                        continue
                    if end_dt is not None and entry_dt > end_dt:
                        continue
                matched.append(item)

        matched.reverse()  # newest first
        total = len(matched)
        sliced = matched[:target_limit]
        return {
            "entries": sliced,
            "count": len(sliced),
            "total_matched": total,
            "truncated": total > target_limit,
        }
