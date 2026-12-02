"""Interpret OANDA's operation-specific mutation transactions."""

from .client import RECONCILE, mutation_ids, transaction_id
from .pricing import dec
from .safety import SafetyError


def transaction(raw, key):
    value = raw.get(key)
    if isinstance(value, dict) and transaction_id(value.get("id")):
        return value
    # Older fill responses/fixtures can identify the filled order without a transaction ID.
    if (
        isinstance(value, dict)
        and key.endswith("FillTransaction")
        and transaction_id(value.get("orderID"))
    ):
        return value
    return {}


def quantity(value):
    try:
        return abs(dec(value))
    except (ArithmeticError, SafetyError):
        return None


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
    reissued = transaction(raw, "orderReissueTransaction")
    reissue_rejected = transaction(raw, "orderReissueRejectTransaction")
    requested_units, filled_units = quantity(order["units"]), quantity(fill.get("units"))
    partial = bool(reissued or reissue_rejected or (fill and cancelled)) or (
        filled_units is not None and filled_units < requested_units
    )
    if rejected and (fill or created or cancelled):
        status = "unknown"
    elif fill and partial:
        status = "partially_filled"
    elif fill:
        status = "filled"
    elif cancelled:
        status = "cancelled"
    elif rejected:
        status = "rejected"
    elif created and order["type"] != "MARKET" and not reissued and not reissue_rejected:
        status = "pending"
    else:
        status = "unknown"
    if replaced_id and status in {"filled", "pending", "partially_filled", "cancelled"}:
        old_cancel = transaction(raw, "orderCancelTransaction")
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
        if units is None and filled_units is not None and filled_units < requested_units:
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
        "transaction_id": transaction_id((fill or cancelled or rejected or created).get("id")),
        "trade_ids": [
            id_
            for item in trades
            if isinstance(item, dict) and (id_ := transaction_id(item.get("tradeID")))
        ],
        "fill_price": fill.get("price"),
        "filled_units": filled_units,
        "remainder": remainder,
        **result_details(raw, reconcile=status in {"unknown", "partially_filled"}),
    }


def protective_result(raw, trade_id, requested):
    statuses, ids = {}, {}
    for key in requested:
        statuses[key] = "unknown"
        for suffix, status in (
            ("FillTransaction", "filled"),
            ("CreatedCancelTransaction", "cancelled"),
            ("RejectTransaction", "rejected"),
            ("CancelRejectTransaction", "rejected"),
            ("Transaction", "updated"),
        ):
            outcome = transaction(raw, f"{key}Order{suffix}")
            if outcome:
                statuses[key] = status
                ids[key] = transaction_id(outcome.get("id"))
                break
    return {
        "trade_id": trade_id,
        "exits": statuses,
        "exit_transaction_ids": ids,
        **result_details(raw, reconcile=any(status != "updated" for status in statuses.values())),
    }


def close_result(raw, body, expected_units):
    sides = {}
    for side in expected_units:
        fill = transaction(raw, f"{side}OrderFillTransaction")
        cancelled = transaction(raw, f"{side}OrderCancelTransaction")
        rejected = transaction(raw, f"{side}OrderRejectTransaction")
        filled_units = quantity(fill.get("units"))
        if fill and rejected:
            status = "unknown"
        elif fill:
            status = (
                "partially_filled"
                if cancelled or (filled_units is not None and filled_units < expected_units[side])
                else "filled"
            )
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
