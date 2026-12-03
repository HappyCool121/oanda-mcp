"""Sizing in account currency, conservative rounding, limits and margin."""

from decimal import ROUND_DOWN, Decimal

from .config import Settings
from .models import InstrumentSpec, PercentNAVSize, RiskSize, UnitsSize
from .pricing import dec
from .safety import SafetyError


def floor_units(value: Decimal, precision: int):
    return value.quantize(Decimal(1).scaleb(-precision), rounding=ROUND_DOWN)


def conversion(quote: dict, spec: InstrumentSpec, account: dict, field: str):
    if "_" not in spec.name:
        raise SafetyError(f"Invalid instrument name without quote currency: {spec.name}")
    currency = spec.name.rsplit("_", 1)[1].upper()
    if not currency:
        raise SafetyError(f"Invalid instrument name without quote currency: {spec.name}")
    if currency == account["currency"].upper():
        return Decimal(1)
    for item in quote["home_conversions"]:
        if (item.get("currency") or "").upper() == currency:
            factor = dec(item[field])
            if factor > 0:
                return factor
    raise SafetyError(
        f"Missing {currency} to account-currency conversion; refusing unsafe estimate"
    )


def risk_budget(size, account, settings: Settings):
    if isinstance(size, RiskSize):
        if size.currency and size.currency.strip().upper() != account["currency"].upper():
            raise SafetyError("Risk budget currency must equal account currency")
        return size.risk_amount or settings.default_risk_per_trade
    if isinstance(size, PercentNAVSize):
        if account.get("NAV") is None:
            raise SafetyError("Account NAV must be positive for percent_nav sizing")
        nav = dec(account["NAV"])
        if nav <= 0:
            raise SafetyError("Account NAV must be positive for percent_nav sizing")
        return nav * size.percent / 100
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
        raise SafetyError(
            f"Size ({units}) is below instrument minimum ({spec.minimum_trade_size}) "
            "or rounds to zero"
        )
    max_allowed_units = min(spec.maximum_order_units, settings.max_units)
    if units > max_allowed_units:
        raise SafetyError(
            f"Size ({units}) exceeds limit ({max_allowed_units}; "
            f"instrument maximum {spec.maximum_order_units}, MAX_UNITS {settings.max_units})"
        )
    risk = units * per_unit
    if risk > settings.max_risk_per_trade:
        raise SafetyError(
            f"Modeled risk ({risk}) exceeds MAX_RISK_PER_TRADE ({settings.max_risk_per_trade})"
        )
    if risk > budget:
        raise SafetyError(
            f"Modeled risk ({risk}) exceeds the confirmed risk budget ({budget})"
        )
    exposure = units * entry * conversion(quote, spec, account, "positionValue")
    existing = abs(dec(account.get("positionValue", "0")))
    total_exposure = exposure + existing
    if total_exposure > settings.max_exposure:
        raise SafetyError(
            f"Notional plus existing position exposure ({total_exposure}) "
            f"exceeds MAX_EXPOSURE ({settings.max_exposure})"
        )
    rate = margin_rate(spec.margin_rate)
    if "marginRate" in account:
        rate = max(rate, margin_rate(account["marginRate"]))
    margin = exposure * rate
    if margin > dec(account["marginAvailable"]):
        raise SafetyError("Insufficient available margin")
    return exposure, margin
