"""Listener status and the `check-stale` precheck for an Orca schedule."""

import os
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

from .events import parse_time
from .store import Store

NEW_YORK = ZoneInfo("America/New_York")
STALE_AFTER_SECONDS = 120


def fx_market_open(now: datetime) -> bool:
    """OANDA's standard FX session, New York time (DST via zoneinfo): opens Sunday 17:05,
    closes Friday 16:59, with a daily break from 16:59 to 17:05 on the days between."""
    local = now.astimezone(NEW_YORK)
    weekday = local.weekday()  # Monday=0 ... Sunday=6
    minute = local.hour * 60 + local.minute
    close, reopen = 16 * 60 + 59, 17 * 60 + 5
    if weekday == 5:
        return False
    if weekday == 6:
        return minute >= reopen
    if weekday == 4:
        return minute < close
    return not (close <= minute < reopen)


def _age(stamp: str | None, now: datetime) -> float | None:
    when = parse_time(stamp)
    return None if when is None else round((now - when).total_seconds(), 1)


def _process_alive(pid: str | None) -> bool | None:
    if not pid:
        return None
    try:
        os.kill(int(pid), 0)
    except ProcessLookupError:
        return False
    except (PermissionError, ValueError, OverflowError):
        return None
    return True


def listener_status(store: Store, now: datetime | None = None) -> dict:
    now = now or datetime.now(UTC)
    store.expire_alerts(now)
    meta = {key: store.get_meta(key) for key in STATUS_KEYS}
    heartbeat_age = _age(meta["last_heartbeat_at"], now)
    market_open = fx_market_open(now)
    stale = market_open and (heartbeat_age is None or heartbeat_age > STALE_AFTER_SECONDS)
    return {
        "connection_state": meta["connection_state"] or "never started",
        "connection_changed_at": meta["connection_changed_at"],
        "connection_error": meta["connection_error"],
        "last_heartbeat_at": meta["last_heartbeat_at"],
        "heartbeat_age_seconds": heartbeat_age,
        "last_transaction_id": meta["last_transaction_id"],
        "oanda_last_transaction_id": meta["oanda_last_transaction_id"],
        "queued_messages": store.queued_count(),
        "outbox_capacity": store.max_outbox,
        "backpressure_since": store.get_meta("backpressure_since"),
        "backlog_by_recipient": store.backlog(),
        "oldest_queued_message": store.oldest_queued(),
        "replay_gap": store.get_meta("replay_gap"),
        "last_skipped_range": store.get_meta("last_skipped_range"),
        "dedupe_rows": store.sent_count(),
        "binding": store.binding,
        "active_alerts": len(store.list_alerts("active")),
        "pricing_state": meta["pricing_state"],
        "pricing_instruments": meta["pricing_instruments"] or "",
        "last_pricing_heartbeat_at": meta["last_pricing_heartbeat_at"],
        "subscriptions": len(store.list_subscriptions()),
        "listener_started_at": meta["listener_started_at"],
        "listener_process_alive": _process_alive(meta["listener_pid"]),
        "fx_market_open": market_open,
        "needs_attention": stale,
        "stale_after_seconds": STALE_AFTER_SECONDS,
        "checked_at": now.isoformat().replace("+00:00", "Z"),
    }


STATUS_KEYS = (
    "connection_state",
    "connection_changed_at",
    "connection_error",
    "last_heartbeat_at",
    "last_transaction_id",
    "oanda_last_transaction_id",
    "pricing_state",
    "pricing_instruments",
    "last_pricing_heartbeat_at",
    "listener_started_at",
    "listener_pid",
)


def check_stale(store: Store, now: datetime | None = None) -> tuple[int, str]:
    """Exit 0 ONLY when the listener needs attention, and only once per outage.

    An outage is identified by the last heartbeat it stopped at ("never" if none was
    ever recorded). A fresh heartbeat ends the outage and re-arms the check.
    """
    now = now or datetime.now(UTC)
    status = listener_status(store, now)
    outage = status["last_heartbeat_at"] or "never"
    if not status["needs_attention"]:
        store.clear_outage_unless(outage)
        reason = "market closed" if not status["fx_market_open"] else "heartbeat fresh"
        return 1, f"ok ({reason}); last heartbeat {status['last_heartbeat_at'] or 'never'}"
    # Read-and-record in one SQLite transaction: two concurrent checks cannot both report.
    if not store.claim_outage(outage):
        return 1, f"still stale since {outage}; already reported for this outage"
    age = status["heartbeat_age_seconds"]
    silence = f"for {age:.0f}s" if age is not None else "recorded yet"
    lines = [
        f"oanda-listener needs attention: no OANDA heartbeat {silence} "
        "while the FX market is open.",
        f"Connection state: {status['connection_state']}"
        + (f" ({status['connection_error']})" if status["connection_error"] else ""),
        f"Last heartbeat: {status['last_heartbeat_at'] or 'never'}",
        f"Listener process alive: {status['listener_process_alive']}",
        f"Queued messages: {status['queued_messages']}",
        "Check: launchctl print gui/$(id -u)/com.orca.oanda-listener ; "
        "logs in ~/Library/Logs/oanda-listener/",
    ]
    return 0, "\n".join(lines)
