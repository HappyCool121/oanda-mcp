"""Interpret OANDA's operation-specific mutation transactions."""

from .client import RECONCILE, mutation_ids, transaction_id
from .pricing import dec
from .safety import SafetyError


def transaction(raw, key):
    value = raw.get(key)
    if isinstance(value, dict) and transaction_id(value.get("id")):
        return value
    return {}


def quantity(value):
    try:
        return dec(value).copy_abs()
    except (ArithmeticError, SafetyError):
        return None


def fill_amount(fill, expected, order_id=None):
    filled_order = transaction_id(fill.get("orderID"))
    if (
        not filled_order
        or (order_id is not None and filled_order != order_id)
        or fill.get("type", "ORDER_FILL") != "ORDER_FILL"
    ):
        return None
    try:
        units = dec(fill["units"])
    except (KeyError, ArithmeticError, SafetyError):
        return None
    if units == 0 or (units < 0) != (expected < 0):
        return None
    return units.copy_abs()


def result_details(raw, *, reconcile=False):
    return {
        **mutation_ids(raw),
        "reconciliation_required": reconcile,
        "reconciliation": RECONCILE if reconcile else None,
        "broker_response": raw,
    }


def execution_result(raw, order, replaced_id=None):
    created = transaction(raw, "orderCreateTransaction")
    fill = transaction(raw, "orderFillTransaction")
    cancelled = transaction(
        raw, "replacingOrderCancelTransaction" if replaced_id else "orderCancelTransaction"
    )
    rejected = transaction(raw, "orderRejectTransaction")
    cancel_rejected = transaction(raw, "orderCancelRejectTransaction") if replaced_id else {}
    old_cancel = transaction(raw, "orderCancelTransaction") if replaced_id else {}
    reissued = transaction(raw, "orderReissueTransaction")
    reissue_rejected = transaction(raw, "orderReissueRejectTransaction")
    signed_units = dec(order["units"])
    requested_units = signed_units.copy_abs()
    filled_units = fill_amount(fill, signed_units, created.get("id"))
    partial = filled_units is not None and filled_units < requested_units
    invalid_fill = raw.get("orderFillTransaction") is not None and (
        filled_units is None or filled_units > requested_units
    )
    if invalid_fill or (
        (rejected or cancel_rejected) and (fill or created or cancelled or old_cancel)
    ):
        status = "unknown"
    elif partial:
        status = "partially_filled"
    elif fill and not (cancelled or reissued or reissue_rejected):
        status = "filled"
    elif fill:
        status = "unknown"
    elif cancelled:
        status = "cancelled"
    elif rejected or cancel_rejected:
        status = "rejected"
    elif created and order["type"] != "MARKET" and not reissued and not reissue_rejected:
        status = "pending"
    else:
        status = "unknown"
    if replaced_id and status in {"filled", "pending", "partially_filled", "cancelled"}:
        if not old_cancel or old_cancel.get("orderID", replaced_id) != replaced_id:
            status = "unknown"
    closed = fill.get("tradesClosed")
    trades = [
        fill.get("tradeOpened"),
        *(closed if isinstance(closed, list) else []),
        fill.get("tradeReduced"),
    ]
    remainder = None
    if partial:
        remainder_status = "unknown"
        if reissued:
            remainder_status = "pending"
        elif reissue_rejected:
            remainder_status = "rejected"
        elif cancelled or order["timeInForce"] == "IOC":
            remainder_status = "cancelled"
        units = quantity(reissued.get("units"))
        if units is None:
            units = requested_units - filled_units
        remainder = {
            "status": remainder_status,
            "order_id": transaction_id(reissued.get("id")),
            "units": units,
        }
    return {
        "status": status,
        "order_id": transaction_id(created.get("id"))
        or transaction_id(fill.get("orderID"))
        or transaction_id(cancelled.get("orderID")),
        "transaction_id": transaction_id(
            (fill or cancelled or cancel_rejected or rejected or created).get("id")
        ),
        "trade_ids": [
            id_
            for item in trades
            if isinstance(item, dict) and (id_ := transaction_id(item.get("tradeID")))
        ],
        "fill_price": fill.get("price"),
        "filled_units": filled_units,
        "remainder": remainder,
        "guidance": (
            "The broker rejected cancellation of the original order. Inspect its current "
            "state before requesting a new amendment."
            if status == "rejected" and cancel_rejected
            else None
        ),
        **result_details(raw, reconcile=status in {"unknown", "partially_filled"}),
    }


def protective_result(raw, trade_id, requested):
    statuses, ids = {}, {}
    for key, value in requested.items():
        statuses[key] = "unknown"
        if value is None:
            checks = (
                ("CancelRejectTransaction", "rejected"),
                ("CancelTransaction", "cancelled"),
            )
        else:
            checks = (
                ("FillTransaction", "filled"),
                ("CreatedCancelTransaction", "cancelled"),
                ("RejectTransaction", "rejected"),
                ("CancelRejectTransaction", "rejected"),
                ("Transaction", "updated"),
            )
        for suffix, status in checks:
            outcome = transaction(raw, f"{key}Order{suffix}")
            if outcome:
                statuses[key] = status
                ids[key] = transaction_id(outcome.get("id"))
                break
    reconcile = any(
        (requested[key] is None and status != "cancelled")
        or (requested[key] is not None and status != "updated")
        for key, status in statuses.items()
    )
    return {
        "trade_id": trade_id,
        "exits": statuses,
        "exit_transaction_ids": ids,
        **result_details(raw, reconcile=reconcile),
    }


def close_result(raw, body, expected_units):
    sides = {}
    for side, expected in expected_units.items():
        fill_key = f"{side}OrderFillTransaction"
        fill = transaction(raw, fill_key)
        created = transaction(raw, f"{side}OrderCreateTransaction")
        cancelled = transaction(raw, f"{side}OrderCancelTransaction")
        rejected = transaction(raw, f"{side}OrderRejectTransaction")
        signed_expected = -expected if side == "long" else expected
        filled_units = fill_amount(fill, signed_expected, created.get("id"))
        if raw.get(fill_key) is not None and (
            filled_units is None or filled_units > expected or rejected
        ):
            status = "unknown"
        elif fill:
            if filled_units < expected:
                status = "partially_filled"
            else:
                status = "unknown" if cancelled else "filled"
        elif cancelled:
            status = "cancelled"
        elif rejected:
            status = "rejected"
        else:
            status = "unknown"
        sides[side] = {
            "status": status,
            "filled_units": filled_units,
            "transaction_id": transaction_id((fill or cancelled or rejected).get("id")),
        }
    statuses = {result["status"] for result in sides.values()}
    status = statuses.pop() if len(statuses) == 1 else "mixed"
    return {
        "status": status,
        "sides": sides,
        "resolved_close": body,
        **result_details(raw, reconcile=status in {"unknown", "mixed", "partially_filled"}),
    }
