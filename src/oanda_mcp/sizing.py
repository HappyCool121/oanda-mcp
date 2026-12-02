"""Sizing in account currency, conservative rounding, limits and margin."""

from decimal import ROUND_DOWN, Decimal

from .config import Settings
from .models import InstrumentSpec, PercentNAVSize, RiskSize, UnitsSize
from .pricing import dec
from .safety import SafetyError


def floor_units(value: Decimal, precision: int):
    return value.quantize(Decimal(1).scaleb(-precision), rounding=ROUND_DOWN)


def conversion(quote: dict, spec: InstrumentSpec, account: dict, field: str):
    currency = spec.name.rsplit("_", 1)[1]
    if currency == account["currency"]:
        return Decimal(1)
    for item in quote["home_conversions"]:
        if item["currency"] == currency:
            factor = dec(item[field])
            if factor > 0:
                return factor
    raise SafetyError(
        f"Missing {currency} to account-currency conversion; refusing unsafe estimate"
    )


def calculate_size(size, entry, stop, spec, account, quote, settings: Settings):
    loss_factor = conversion(quote, spec, account, "accountLoss")
    per_unit = abs(entry - stop) * loss_factor
    if per_unit <= 0:
        raise SafetyError("Stop must differ from entry")
    if isinstance(size, RiskSize):
        if size.currency and size.currency != account["currency"]:
            raise SafetyError("Risk budget currency must equal account currency")
        budget = size.risk_amount or settings.default_risk_per_trade
        units = budget / per_unit
    elif isinstance(size, PercentNAVSize):
        budget = dec(account["NAV"]) * size.percent / 100
        units = budget / per_unit
    else:
        units = size.units if isinstance(size, UnitsSize) else settings.default_units
    units = floor_units(units, spec.trade_units_precision)
    validate_limits(units, entry, per_unit, spec, account, quote, settings)
    return units, units * per_unit


def validate_limits(units, entry, per_unit, spec, account, quote, settings):
    if units <= 0 or units < spec.minimum_trade_size:
        raise SafetyError("Size is below instrument minimum or rounds to zero")
    if units > min(spec.maximum_order_units, settings.max_units):
        raise SafetyError("Size exceeds instrument maximum or MAX_UNITS")
    if units * per_unit > settings.max_risk_per_trade:
        raise SafetyError("Risk exceeds MAX_RISK_PER_TRADE")
    exposure = units * entry * conversion(quote, spec, account, "positionValue")
    existing = abs(dec(account.get("positionValue", "0")))
    if exposure + existing > settings.max_exposure:
        raise SafetyError("Notional plus existing position exposure exceeds MAX_EXPOSURE")
    margin_rate = max(spec.margin_rate, dec(account["marginRate"]))
    if exposure * margin_rate > dec(account["marginAvailable"]):
        raise SafetyError("Insufficient available margin")
