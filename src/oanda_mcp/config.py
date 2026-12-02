"""Environment-only settings. Loading settings performs no network activity."""

import json
import os
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, SecretStr, model_validator

from .models import Granularity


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
    price_drift_tolerance: Decimal = Field(default=Decimal("3"), ge=0)
    confirmation_ttl_seconds: int = Field(default=120, gt=0)
    duplicate_window_seconds: int = Field(default=120, gt=0)
    instrument_aliases: dict[str, str] = Field(
        default_factory=lambda: {"SPX": "SPX500_USD", "EU": "EUR_USD", "GU": "GBP_USD"}
    )

    @model_validator(mode="after")
    def check_limits(self):
        if self.default_risk_per_trade > self.max_risk_per_trade:
            raise ValueError("DEFAULT_RISK_PER_TRADE exceeds MAX_RISK_PER_TRADE")
        return self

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
        }
        data = {}
        for field in cls.model_fields:
            key = names.get(field, field.upper())
            if key in os.environ:
                data[field] = os.environ[key]
        if "instrument_aliases" in data:
            data["instrument_aliases"] = json.loads(data["instrument_aliases"])
        return cls.model_validate(data)
