"""Listener status and the `check-stale` precheck for an Orca schedule."""

import os
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

from .events import parse_time
from .store import Store

NEW_YORK = ZoneInfo("America/New_York")
STALE_AFTER_SECONDS = 120
ALERT_DROP_ATTENTION_SECONDS = 24 * 3600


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


def attention_minutes() -> float:
    try:
        return max(1.0, float(os.environ.get("OANDA_LISTENER_ATTENTION_MINUTES") or 10))
    except ValueError:
        return 10.0


def _int(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def conditions(store: Store, now: datetime) -> list[tuple[str, str, str]]:
    """Active attention conditions as (condition, outage_key, description). Each has its
    own key, so each outage is reported once and a new outage is reported again."""
    found = []
    now_ms = int(now.timestamp() * 1000)
    limit_ms = attention_minutes() * 60_000
    minutes = f"{attention_minutes():g} min"

    heartbeat = store.get_meta("last_heartbeat_at")
    age = _age(heartbeat, now)
    if fx_market_open(now) and (age is None or age > STALE_AFTER_SECONDS):
        silence = f"for {age:.0f}s" if age is not None else "recorded yet"
        found.append(
            (
                "heartbeat",
                heartbeat or "never",
                f"no OANDA heartbeat {silence} while the FX market is open",
            )
        )

    gap = store.open_gap()
    if gap is not None:
        found.append(
            (
                "gap",
                str(gap["from_id"]),
                f"transaction gap {gap['from_id']}-{gap['to_id']} held open ({gap['reason']}); "
                f"resolve or run oanda-listener skip-gap --from {gap['from_id']} "
                f"--to {gap['to_id']}",
            )
        )

    checkpoint = store.checkpoint
    broker = _int(store.get_meta("oanda_last_transaction_id"))
    moved = _int(store.get_meta("checkpoint_ms"))
    if broker is not None and checkpoint is not None and broker > checkpoint:
        if moved is None or now_ms - moved > limit_ms:
            found.append(
                (
                    "lag",
                    str(checkpoint),
                    f"cursor stuck {broker - checkpoint} transactions behind OANDA "
                    f"(at {checkpoint}) for over {minutes}",
                )
            )

    oldest = store.oldest_queued()
    if oldest and now_ms - oldest["created_ms"] > limit_ms:
        found.append(
            (
                "backlog",
                str(oldest["id"]),
                f"outbox backlog: {store.queued_count()} message(s), oldest undelivered for "
                f"over {minutes} (last error: {oldest['last_error'] or 'none'})",
            )
        )

    active_alerts = store.list_alerts("active")
    if active_alerts and fx_market_open(now):
        pricing = store.get_meta("last_pricing_heartbeat_at")
        # Silent since the last pricing heartbeat, or since the oldest active alert was
        # set if the pricing stream never produced one.
        since = parse_time(pricing) or min(
            (when for a in active_alerts if (when := parse_time(a["created_at"]))),
            default=None,
        )
        if since is not None and (now - since).total_seconds() * 1000 > limit_ms:
            found.append(
                (
                    "pricing",
                    pricing or "never",
                    f"{len(active_alerts)} price alert(s) active but no pricing heartbeat for "
                    f"over {minutes} ({store.get_meta('pricing_state') or 'not started'}"
                    + (
                        f", {store.get_meta('pricing_error')}"
                        if store.get_meta("pricing_error")
                        else ""
                    )
                    + ")",
                )
            )

    since = _int(store.get_meta("replay_error_since_ms"))
    if since is not None and now_ms - since > limit_ms:
        found.append(
            (
                "replay",
                str(since),
                f"replay failing for over {minutes} ({store.get_meta('replay_error')})",
            )
        )

    backfill_error = store.get_meta("pricing_backfill_error")
    if backfill_error:
        found.append(
            (
                "pricing_backfill",
                backfill_error,
                f"price alert M1 candle backfill failing ({backfill_error})",
            )
        )

    dropped_alerts = _int(store.get_meta("dropped_alert_messages")) or 0
    if dropped_alerts > 0:
        last_drop = store.get_meta("last_alert_drop_at")
        drop_age = _age(last_drop, now)
        recent_drop = drop_age is None or drop_age <= ALERT_DROP_ATTENTION_SECONDS
        saturated = store.queued_alert_count() >= store.max_alert_outbox
        if recent_drop or saturated:
            # Scoped to a 24h recency window or active alert-outbox saturation so
            # historical drops do not pin needs_attention=True forever, while keying on
            # (count, last_drop) ensures check-stale alerts once per drop burst.
            found.append(
                (
                    "alert_drops",
                    f"{dropped_alerts}:{last_drop or ''}",
                    f"{dropped_alerts} queued price alert message(s) dropped "
                    f"(alert outbox cap {store.max_alert_outbox}; "
                    f"last drop {last_drop or 'unknown'})",
                )
            )
    return found


def listener_status(store: Store, now: datetime | None = None) -> dict:
    """Strictly read-only health snapshot; never mutates alerts or metadata so it cannot
    race with PriceAlertWatcher's M1 candle sleep backfill."""
    now = now or datetime.now(UTC)
    meta = {key: store.get_meta(key) for key in STATUS_KEYS}
    heartbeat_age = _age(meta["last_heartbeat_at"], now)
    active = conditions(store, now)
    return {
        "connection_state": meta["connection_state"] or "never started",
        "connection_changed_at": meta["connection_changed_at"],
        "connection_error": meta["connection_error"],
        "last_heartbeat_at": meta["last_heartbeat_at"],
        "heartbeat_age_seconds": heartbeat_age,
        "last_transaction_id": meta["last_transaction_id"],
        "oanda_last_transaction_id": meta["oanda_last_transaction_id"],
        "queued_messages": store.queued_count(),
        "queued_tx_messages": store.queued_tx_count(),
        "queued_alert_messages": store.queued_alert_count(),
        "outbox_capacity": store.max_outbox,
        "alert_outbox_capacity": store.max_alert_outbox,
        "dropped_alert_messages": _int(meta["dropped_alert_messages"]) or 0,
        "last_alert_drop_at": meta["last_alert_drop_at"],
        "backpressure_since": store.get_meta("backpressure_since"),
        "backlog_by_recipient": store.backlog(),
        "oldest_queued_message": store.oldest_queued(),
        "open_gap": store.open_gap(),
        "last_skipped_range": store.get_meta("last_skipped_range"),
        "replay_error": meta["replay_error"],
        "dedupe_rows": store.sent_count(),
        "binding": store.binding,
        "active_alerts": len(store.list_alerts("active")),
        "pricing_state": meta["pricing_state"],
        "pricing_instruments": meta["pricing_instruments"] or "",
        "last_pricing_heartbeat_at": meta["last_pricing_heartbeat_at"],
        "pricing_backfill_error": meta["pricing_backfill_error"],
        "subscriptions": len(store.list_subscriptions()),
        "listener_started_at": meta["listener_started_at"],
        "listener_process_alive": _process_alive(meta["listener_pid"]),
        "fx_market_open": fx_market_open(now),
        "needs_attention": bool(active),
        "attention": [{"condition": c, "detail": d} for c, _, d in active],
        "stale_after_seconds": STALE_AFTER_SECONDS,
        "attention_after_minutes": attention_minutes(),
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
    "pricing_backfill_error",
    "dropped_alert_messages",
    "last_alert_drop_at",
    "listener_started_at",
    "listener_pid",
    "replay_error",
)

CONDITIONS = (
    "heartbeat",
    "gap",
    "lag",
    "backlog",
    "pricing",
    "pricing_backfill",
    "replay",
    "alert_drops",
)


def check_stale(store: Store, now: datetime | None = None) -> tuple[int, str]:
    """Exit 0 ONLY when some condition needs attention for the first time in its outage.

    Conditions: heartbeat silence (market hours only), an open transaction gap, a cursor
    stuck behind OANDA, an undelivered outbox backlog, a silent pricing stream while
    alerts are active, failing M1 alert backfill (`pricing_backfill`), failing replay, and
    recent or saturated dropped price alerts (`alert_drops`, keyed on the drop count +
    timestamp so each drop burst alerts once without spamming and clears after 24h when
    the alert outbox is below cap). Each claims its own outage key atomically, so
    concurrent checks report it once; a condition that clears re-arms.
    """
    now = now or datetime.now(UTC)
    active = conditions(store, now)
    names = {name for name, _, _ in active}
    for name in CONDITIONS:
        if name not in names:
            store.clear_incident(name)
    new = [(name, detail) for name, key, detail in active if store.claim_incident(name, key)]
    if not new:
        if active:
            return 1, "still needs attention; already reported: " + ", ".join(sorted(names))
        reason = "market closed" if not fx_market_open(now) else "all checks pass"
        return 1, f"ok ({reason}); last heartbeat {store.get_meta('last_heartbeat_at') or 'never'}"
    lines = ["oanda-listener needs attention:"]
    lines += [f"- {name}: {detail}" for name, detail in new]
    lines += [
        f"Connection state: {store.get_meta('connection_state') or 'never started'}",
        f"Queued messages: {store.queued_count()}",
        "Check: oanda-listener status ; launchctl print gui/$(id -u)/com.orca.oanda-listener ;"
        " logs in ~/Library/Logs/oanda-listener/",
    ]
    return 0, "\n".join(lines)
