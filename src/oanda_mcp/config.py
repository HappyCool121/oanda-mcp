"""Environment-only settings. Loading settings performs no network activity."""

import json
import os
import re
from decimal import Decimal
from typing import Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator, model_validator

from .models import Granularity

_INSTRUMENT_PATTERN = re.compile(r"[A-Z0-9]+_[A-Z0-9]+")
DEFAULT_PRICE_DRIFT_TOLERANCE_PCT = Decimal("0.25")
DEFAULT_APPROVAL_MAX_DRIFT_PCT = Decimal("0.30")
DEFAULT_MARKET_PRICE_BOUND_PCT = Decimal("0.10")
MAX_DRIFT_BOUND_PCT = Decimal("10")
DEFAULT_CONFIRMATION_TTL_SECONDS = 300
MAX_CONFIRMATION_TTL_SECONDS = 86400

_OPTIONAL_ENV_FIELDS = {
    "price_drift_tolerance",
    "approval_max_drift_pips",
    "allowed_instruments",
    "max_open_positions",
    "max_daily_loss",
    "max_total_open_risk",
    "max_total_open_risk_pct_nav",
    "bot_name",
    "action_journal_path",
}


def _parse_allowed_instruments(value) -> tuple[str, ...] | None:
    if value is None:
        return None
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            return None
        if stripped.startswith(("[", "{")):
            try:
                parsed = json.loads(stripped)
            except json.JSONDecodeError as error:
                raise ValueError(f"Invalid JSON in ALLOWED_INSTRUMENTS: {error.msg}") from None
            if not isinstance(parsed, list):
                raise ValueError("ALLOWED_INSTRUMENTS JSON value must be an array")
            items = parsed
        else:
            items = stripped.split(",")
    elif isinstance(value, (list, tuple)):
        items = list(value)
    else:
        raise ValueError(
            "ALLOWED_INSTRUMENTS must be a comma-separated string, JSON array, or sequence"
        )
    if not items:
        raise ValueError("ALLOWED_INSTRUMENTS cannot be empty; unset it for unrestricted")
    normalized: list[str] = []
    for item in items:
        if not isinstance(item, str):
            raise ValueError("ALLOWED_INSTRUMENTS entries must be strings")
        name = item.strip().upper()
        if not _INSTRUMENT_PATTERN.fullmatch(name):
            raise ValueError(f"Invalid canonical OANDA instrument in ALLOWED_INSTRUMENTS: {item!r}")
        normalized.append(name)
    return tuple(dict.fromkeys(normalized))


class Settings(BaseModel):
    model_config = ConfigDict(allow_inf_nan=False, frozen=True)

    api_token: SecretStr = SecretStr("")
    account_id: str = ""
    environment: Literal["practice", "live"] = "practice"
    allow_live: bool = False
    trading_disabled: bool = False
    default_instrument: str = "EUR_USD"
    default_granularity: Granularity = "M15"
    default_units: Decimal = Field(default=Decimal("1"), gt=0)
    default_risk_per_trade: Decimal = Field(default=Decimal("25"), gt=0)
    max_risk_per_trade: Decimal = Field(default=Decimal("100"), gt=0)
    max_units: Decimal = Field(default=Decimal("100000"), gt=0)
    max_exposure: Decimal = Field(default=Decimal("100000"), gt=0)
    default_order_expiry: int = Field(default=3600, gt=0)
    stale_data_seconds: int = Field(default=30, gt=0)
    # Percentage-based drift & market slippage protection (preferred; scale across FX & indices):
    # - MARKET_PRICE_BOUND_PCT (default 0.10%): OANDA market-order priceBound slippage cap,
    #   always decoupled from approval/round-trip drift settings.
    # - PRICE_DRIFT_TOLERANCE_PCT (default 0.25%): place_order spot-drift cap for MARKET orders
    #   only (skipped on pending LIMIT/STOP/MARKET_IF_TOUCHED entries).
    #   Precedence: explicit PRICE_DRIFT_TOLERANCE_PCT > legacy PRICE_DRIFT_TOLERANCE (pips)
    #   > default PRICE_DRIFT_TOLERANCE_PCT.
    # - APPROVAL_MAX_DRIFT_PCT (default 0.30%): default drift cap when prepare_order is called
    #   with reference_price.
    #   Precedence: tool arg (max_drift_pct / max_drift_pips) > explicit APPROVAL_MAX_DRIFT_PCT
    #   > legacy APPROVAL_MAX_DRIFT_PIPS (pips) > default APPROVAL_MAX_DRIFT_PCT.
    price_drift_tolerance_pct: Decimal = Field(
        default=DEFAULT_PRICE_DRIFT_TOLERANCE_PCT, ge=0, le=MAX_DRIFT_BOUND_PCT
    )
    market_price_bound_pct: Decimal = Field(
        default=DEFAULT_MARKET_PRICE_BOUND_PCT, ge=0, le=MAX_DRIFT_BOUND_PCT
    )
    price_drift_tolerance: Decimal | None = Field(default=None, ge=0)
    confirmation_ttl_seconds: int = Field(
        default=DEFAULT_CONFIRMATION_TTL_SECONDS, gt=0, le=MAX_CONFIRMATION_TTL_SECONDS
    )
    duplicate_window_seconds: int = Field(default=120, gt=0)
    instrument_aliases: dict[str, str] = Field(
        default_factory=lambda: {"SPX": "SPX500_USD", "EU": "EUR_USD", "GU": "GBP_USD"}
    )
    allowed_instruments: tuple[str, ...] | None = None
    max_open_positions: int | None = Field(default=None, ge=1)
    max_open_positions_include_pending: bool = True
    max_daily_loss: Decimal | None = Field(default=None, gt=0)
    daily_loss_reset_tz: str = "America/New_York"
    daily_loss_reset_hour: int = Field(default=17, ge=0, le=23)
    daily_loss_mode: Literal["realized", "realized_plus_unrealized_drawdown", "net_daily"] = (
        "realized_plus_unrealized_drawdown"
    )
    daily_loss_include_prospective: bool = False
    max_total_open_risk: Decimal | None = Field(default=None, gt=0)
    max_total_open_risk_pct_nav: Decimal | None = Field(default=None, gt=0, le=100)
    approval_max_drift_pct: Decimal = Field(
        default=DEFAULT_APPROVAL_MAX_DRIFT_PCT, ge=0, le=MAX_DRIFT_BOUND_PCT
    )
    approval_max_drift_pips: Decimal | None = Field(default=None, ge=0)
    autonomy: Literal["off", "protective"] = "off"
    bot_name: str | None = None
    action_journal_path: str | None = None

    @field_validator("allowed_instruments", mode="before")
    @classmethod
    def validate_allowed_instruments(cls, value):
        return _parse_allowed_instruments(value)

    @field_validator("daily_loss_reset_tz")
    @classmethod
    def validate_daily_loss_reset_tz(cls, value: str) -> str:
        if not value or not value.strip():
            raise ValueError("DAILY_LOSS_RESET_TZ must be a valid IANA timezone")
        try:
            ZoneInfo(value)
        except (ZoneInfoNotFoundError, KeyError, ValueError):
            raise ValueError(f"Invalid timezone for DAILY_LOSS_RESET_TZ: {value!r}") from None
        return value

    @model_validator(mode="after")
    def check_limits(self):
        if self.default_risk_per_trade > self.max_risk_per_trade:
            raise ValueError("DEFAULT_RISK_PER_TRADE exceeds MAX_RISK_PER_TRADE")
        return self

    @property
    def price_drift_mode(self) -> Literal["pct", "pips"]:
        """Active mode for MARKET place_order drift checks.

        Precedence: explicit PRICE_DRIFT_TOLERANCE_PCT > legacy PRICE_DRIFT_TOLERANCE (pips)
        > default PRICE_DRIFT_TOLERANCE_PCT (0.25%).
        """
        if (
            "price_drift_tolerance_pct" not in self.model_fields_set
            and self.price_drift_tolerance is not None
        ):
            return "pips"
        return "pct"

    @property
    def approval_drift_mode(self) -> Literal["pct", "pips"]:
        """Active default mode for prepare_order(reference_price=...) drift checks.

        Precedence: explicit APPROVAL_MAX_DRIFT_PCT > legacy APPROVAL_MAX_DRIFT_PIPS (pips)
        > default APPROVAL_MAX_DRIFT_PCT (0.30%).
        """
        if (
            "approval_max_drift_pct" not in self.model_fields_set
            and self.approval_max_drift_pips is not None
        ):
            return "pips"
        return "pct"

    @property
    def base_url(self) -> str:
        host = "fxpractice" if self.environment == "practice" else "fxtrade"
        return f"https://api-{host}.oanda.com"

    @classmethod
    def from_env(cls):
        names = {
            "api_token": "OANDA_API_TOKEN",
            "account_id": "OANDA_ACCOUNT_ID",
            "environment": "OANDA_ENV",
            "allow_live": "OANDA_ALLOW_LIVE",
            "trading_disabled": "OANDA_TRADING_DISABLED",
            "autonomy": "OANDA_AUTONOMY",
            "bot_name": "OANDA_BOT_NAME",
            "action_journal_path": "OANDA_ACTION_JOURNAL_PATH",
        }
        data = {}
        for field in cls.model_fields:
            key = names.get(field, field.upper())
            if key in os.environ:
                raw = os.environ[key]
                if field in _OPTIONAL_ENV_FIELDS and raw.strip() == "":
                    data[field] = None
                else:
                    data[field] = raw
        if "instrument_aliases" in data:
            data["instrument_aliases"] = json.loads(data["instrument_aliases"])
        return cls.model_validate(data)
