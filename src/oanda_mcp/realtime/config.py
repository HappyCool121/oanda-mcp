"""Listener settings from the environment. Loading performs no network or file activity."""

import math
import os
import re
from dataclasses import dataclass, field
from pathlib import Path

DEFAULT_BOT = "anda"
DEFAULT_CHAT = "01b34d60-1ebe-4729-ad44-daea7f136783"
DEFAULT_SENDER = "oanda-listener"
PRACTICE_STREAM = "https://stream-fxpractice.oanda.com"
# Bot names, bot ids and chat ids must look like identifiers, never like CLI flags.
NAME_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
CHAT_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9-]{0,63}")


def default_db_path() -> Path:
    return Path.home() / ".local" / "share" / "oanda-mcp" / "listener.sqlite3"


def db_path_from_env() -> Path:
    value = os.environ.get("OANDA_LISTENER_DB")
    return Path(value).expanduser() if value else default_db_path()


def valid_bot(name: str) -> str:
    name = name.removeprefix("bot:")
    if not NAME_PATTERN.fullmatch(name):
        raise ValueError("Bot names may contain letters, digits, '.', '_' and '-' only")
    return name


def valid_chat(chat_id: str | None) -> str | None:
    if chat_id in (None, ""):
        return None
    chat_id = chat_id.removeprefix("chat:")
    if chat_id == "new" or not CHAT_PATTERN.fullmatch(chat_id):
        raise ValueError("chat_id must be an existing chat id from `orca bot chats`")
    return chat_id


def _positive_float(name: str, default: float | None) -> float | None:
    raw = os.environ.get(name)
    if raw in (None, ""):
        return default
    value = float(raw)
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive finite number")
    return value


@dataclass(frozen=True)
class ListenerConfig:
    db_path: Path = field(default_factory=default_db_path)
    orca_cli: str = "orca"
    sender: str = DEFAULT_SENDER
    message_type: str = "handoff"
    default_bot: str = DEFAULT_BOT
    default_chat: str | None = DEFAULT_CHAT
    stream_base: str = PRACTICE_STREAM
    heartbeat_timeout: float = 15.0
    group_window: float = 2.0
    exit_change_window: float = 3.0
    delayed_after_seconds: float = 60.0
    delivery_timeout: float = 30.0
    max_outbox: int = 5000
    max_alert_outbox: int = 200
    alert_outbox_ttl_hours: float | None = None
    alert_backfill_max_hours: float = 168.0
    replay_page: int = 500  # transactions per idrange page
    staging_limit: int = 2000  # stream rows held in memory before reconnecting
    gap_retry_seconds: float = 60.0

    @classmethod
    def from_env(cls):
        message_type = os.environ.get("OANDA_LISTENER_MESSAGE_TYPE", "handoff")
        if message_type not in {"handoff", "question"}:
            # status never wakes a bot; other types are worker lifecycle signals.
            raise ValueError("OANDA_LISTENER_MESSAGE_TYPE must be handoff or question")
        return cls(
            db_path=db_path_from_env(),
            orca_cli=os.environ.get("ORCA_CLI_COMMAND") or "orca",
            sender=valid_bot(os.environ.get("OANDA_LISTENER_SENDER") or DEFAULT_SENDER),
            message_type=message_type,
            default_bot=valid_bot(os.environ.get("OANDA_EVENTS_DEFAULT_BOT") or DEFAULT_BOT),
            default_chat=valid_chat(os.environ.get("OANDA_EVENTS_DEFAULT_CHAT", DEFAULT_CHAT)),
            max_outbox=max(10, int(os.environ.get("OANDA_LISTENER_MAX_OUTBOX") or 5000)),
            max_alert_outbox=max(10, int(os.environ.get("OANDA_LISTENER_MAX_ALERT_OUTBOX") or 200)),
            alert_outbox_ttl_hours=_positive_float("OANDA_LISTENER_ALERT_OUTBOX_TTL_HOURS", None),
            alert_backfill_max_hours=_positive_float(
                "OANDA_LISTENER_ALERT_BACKFILL_MAX_HOURS", 168.0
            ),
        )
