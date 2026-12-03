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


def risk_budget(size, account, settings: Settings):
    if isinstance(size, RiskSize):
        if size.currency and size.currency != account["currency"]:
            raise SafetyError("Risk budget currency must equal account currency")
        return size.risk_amount or settings.default_risk_per_trade
    if isinstance(size, PercentNAVSize):
        return dec(account["NAV"]) * size.percent / 100
    return settings.max_risk_per_trade


def calculate_size(size, worst_loss, budget, spec, settings: Settings):
    if isinstance(size, UnitsSize):
        units = size.units
    elif isinstance(size, (RiskSize, PercentNAVSize)):
        units = budget / worst_loss
    else:
        units = settings.default_units
    return floor_units(units, spec.trade_units_precision)


def margin_rate(value):
    try:
        rate = dec(value)
    except (ArithmeticError, SafetyError):
        raise SafetyError("Invalid broker margin rate") from None
    if not 0 < rate <= 1:
        raise SafetyError("Invalid broker margin rate")
    return rate


def validate_limits(units, entry, per_unit, spec, account, quote, settings, budget):
    if units <= 0 or units < spec.minimum_trade_size:
        raise SafetyError("Size is below instrument minimum or rounds to zero")
    if units > min(spec.maximum_order_units, settings.max_units):
        raise SafetyError("Size exceeds instrument maximum or MAX_UNITS")
    risk = units * per_unit
    if risk > settings.max_risk_per_trade:
        raise SafetyError("Risk exceeds MAX_RISK_PER_TRADE")
    if risk > budget:
        raise SafetyError("Modeled risk exceeds the confirmed risk budget")
    exposure = units * entry * conversion(quote, spec, account, "positionValue")
    existing = abs(dec(account.get("positionValue", "0")))
    if exposure + existing > settings.max_exposure:
        raise SafetyError("Notional plus existing position exposure exceeds MAX_EXPOSURE")
    rate = margin_rate(spec.margin_rate)
    if "marginRate" in account:
        rate = max(rate, margin_rate(account["marginRate"]))
    margin = exposure * rate
    if margin > dec(account["marginAvailable"]):
        raise SafetyError("Insufficient available margin")
    return exposure, margin
