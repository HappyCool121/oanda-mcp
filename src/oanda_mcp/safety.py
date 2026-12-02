"""Fail-closed mutation gates and input helpers."""

import os
import re

from .config import Settings


class SafetyError(ValueError):
    """Action requires corrected inputs or a fresh user-confirmed preview."""


def mutation_allowed(settings: Settings):
    # Recheck the environment at each mutation so an operator can engage the switch.
    if settings.trading_disabled or os.getenv("OANDA_TRADING_DISABLED") == "1":
        raise SafetyError("Trading disabled by OANDA_TRADING_DISABLED")
    if settings.environment == "live" and not settings.allow_live:
        raise SafetyError("Live mutations require explicit OANDA_ALLOW_LIVE=1; use practice")


def broker_id(value: str) -> str:
    if not re.fullmatch(r"[0-9]+", value):
        raise SafetyError("An account order/trade ID must contain only digits")
    return value
