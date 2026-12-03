"""Typed intent language; all prices, quantities and budgets use Decimal."""

from datetime import datetime
from decimal import Decimal
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

Granularity = Literal[
    "M1",
    "M2",
    "M4",
    "M5",
    "M10",
    "M15",
    "M30",
    "H1",
    "H2",
    "H3",
    "H4",
    "H6",
    "H8",
    "H12",
    "D",
    "W",
    "M",
]
Positive = Annotated[Decimal, Field(gt=0)]


class Model(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, populate_by_name=True)


class Absolute(Model):
    kind: Literal["absolute"] = "absolute"
    price: Positive


class RelativeEntry(Model):
    kind: Literal[
        "previous_candle_low",
        "previous_candle_high",
        "yesterday_high",
        "yesterday_low",
        "last_completed_close",
    ]
    granularity: Granularity | None = None
    offset_pct: Decimal = Decimal("0")


class Distance(Model):
    kind: Literal["distance"]
    value: Positive


class RiskReward(Model):
    kind: Literal["risk_reward"]
    ratio: Positive


class TrailingStop(Model):
    distance_pips: Positive


Entry = Annotated[Absolute | RelativeEntry, Field(discriminator="kind")]
Exit = Annotated[Absolute | Distance | RiskReward, Field(discriminator="kind")]


class UnitsSize(Model):
    kind: Literal["units"]
    units: Positive


class RiskSize(Model):
    kind: Literal["risk"]
    risk_amount: Positive | None = None
    currency: str | None = None


class PercentNAVSize(Model):
    kind: Literal["percent_nav"]
    percent: Annotated[Decimal, Field(gt=0, le=100)]


Size = Annotated[UnitsSize | RiskSize | PercentNAVSize, Field(discriminator="kind")]


class OrderIntent(Model):
    instrument: str | None = None
    direction: Literal["buy", "sell"]
    order_type: Literal["market", "limit", "stop"] = "market"
    entry: Entry | None = None
    take_profit: Exit | None = None
    stop_loss: Exit | None = None
    trailing_stop: TrailingStop | None = None
    size: Size | None = None
    expires_at: datetime | None = None
    expires_in_seconds: int | None = Field(default=None, gt=0)
    strategy: str | None = None
    bot: str | None = None

    @model_validator(mode="after")
    def coherent(self):
        if self.stop_loss is None and self.trailing_stop is None:
            raise ValueError("Order requires stop_loss and/or trailing_stop")
        if self.order_type != "market" and self.entry is None:
            raise ValueError("Pending orders require entry")
        if self.order_type == "market" and self.entry is not None:
            raise ValueError("Market entry is the executable quote; omit entry")
        if isinstance(self.stop_loss, RiskReward) and (
            self.take_profit is None or isinstance(self.take_profit, RiskReward)
        ):
            raise ValueError("Risk-reward stop requires a non-risk-reward take profit")
        if self.expires_at is not None and self.expires_in_seconds is not None:
            raise ValueError("Specify either expires_at or expires_in_seconds, not both")
        if self.expires_at and (self.expires_at.tzinfo is None or self.order_type == "market"):
            raise ValueError("Expiry must be timezone-aware and only applies to pending orders")
        if self.expires_in_seconds is not None and self.order_type == "market":
            raise ValueError("expires_in_seconds only applies to pending orders")
        return self


class CandleQuery(Model):
    instrument: str | None = None
    granularity: Granularity | None = None
    count: int | None = Field(default=None, ge=1, le=5000)
    from_time: datetime | None = Field(default=None, alias="from")
    to: datetime | None = None
    price: Literal["M", "B", "A"] = "M"
    include_incomplete: bool = False
    previous_n: int = Field(default=5, ge=1, le=5000)

    @model_validator(mode="after")
    def valid_range(self):
        if self.count is not None and (self.from_time or self.to):
            raise ValueError("Use count OR from/to, not both")
        if bool(self.from_time) != bool(self.to):
            raise ValueError("Provide both from and to")
        if self.from_time:
            if self.from_time.tzinfo is None or self.to.tzinfo is None:
                raise ValueError("from/to require timezones")
            if self.from_time >= self.to:
                raise ValueError("from must be before to")
        return self


def _optional_positive_decimal(value) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, str):
        value = value.strip()
        if not value:
            return None
    try:
        parsed = Decimal(str(value))
    except (ArithmeticError, ValueError):
        return None
    if not parsed.is_finite() or parsed <= 0:
        return None
    return parsed


class InstrumentSpec(Model):
    name: str
    display_name: str
    pip_location: int
    display_precision: int
    margin_rate: Positive
    trade_units_precision: int
    minimum_trade_size: Positive
    maximum_order_units: Positive
    minimum_trailing_stop_distance: Positive | None = None
    maximum_trailing_stop_distance: Positive | None = None

    @classmethod
    def from_broker(cls, raw: dict):
        return cls(
            name=raw["name"],
            display_name=raw["displayName"],
            pip_location=raw["pipLocation"],
            display_precision=raw["displayPrecision"],
            margin_rate=raw["marginRate"],
            trade_units_precision=raw["tradeUnitsPrecision"],
            minimum_trade_size=raw["minimumTradeSize"],
            maximum_order_units=raw["maximumOrderUnits"],
            minimum_trailing_stop_distance=_optional_positive_decimal(
                raw.get("minimumTrailingStopDistance")
            ),
            maximum_trailing_stop_distance=_optional_positive_decimal(
                raw.get("maximumTrailingStopDistance")
            ),
        )
