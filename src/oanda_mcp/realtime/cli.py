"""`oanda-listener` console script."""

import argparse
import asyncio
import logging
import os
import signal
import sqlite3
import sys
from pathlib import Path

import httpx

from ..client import BrokerError
from ..config import Settings
from ..logging_utils import configure_logging
from .config import ListenerConfig

SKIP_GAP_DEFAULT_MAX_RANGE = 100
SKIP_GAP_HARD_MAX_RANGE = 1000
SKIP_GAP_IDRANGE_CHUNK = 500
SKIP_GAP_VERIFY_CONCURRENCY = 5


class SkipGapVerificationError(RuntimeError):
    """Read-only OANDA verification refused or could not confirm a gap range."""


def require_practice():
    if os.environ.get("OANDA_ENV") != "practice":
        print("oanda-listener refuses to start: set OANDA_ENV=practice", file=sys.stderr)
        raise SystemExit(2)
    settings = Settings.from_env()
    if settings.environment != "practice" or "fxpractice" not in settings.base_url:
        raise SystemExit(2)
    if not settings.api_token.get_secret_value() or not settings.account_id:
        print("oanda-listener: set OANDA_API_TOKEN and OANDA_ACCOUNT_ID", file=sys.stderr)
        raise SystemExit(2)
    return settings


def command_run(args):
    settings = require_practice()
    config = ListenerConfig.from_env()
    configure_logging()
    logging.getLogger("oanda_mcp.realtime").setLevel(logging.INFO)
    from .listener import ListenerLocked, run_listener
    from .store import CapacityError, StoreError

    async def main():
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)
        logging.getLogger(__name__).info("listener_starting db=%s", config.db_path)
        await run_listener(settings, config, stop)

    try:
        asyncio.run(main())
    except (ListenerLocked, StoreError, CapacityError, sqlite3.Error) as exc:
        print(f"oanda-listener refuses to start: {exc}", file=sys.stderr)
        return 2
    return 0


def open_store():
    """Open an EXISTING database; readers never create one (or seed/migrate anything)."""
    from .config import db_path_from_env
    from .store import Store

    return Store(db_path_from_env())


def command_migrate(args):
    """Atomically migrate a schema v1 listener database to schema v2 (idempotent)."""
    from .config import db_path_from_env
    from .store import StoreError, migrate_database

    env = os.environ.get("OANDA_ENV")
    if env not in (None, "", "practice"):
        print("migrate refused: OANDA_ENV must be practice (or unset)", file=sys.stderr)
        return 2
    account_id = os.environ.get("OANDA_ACCOUNT_ID")
    binding = ("practice", account_id) if env == "practice" and account_id else None
    try:
        result = migrate_database(db_path_from_env(), binding=binding)
    except (StoreError, sqlite3.Error) as exc:
        print(f"migrate refused: {describe(exc)}", file=sys.stderr)
        return 2
    if result["migrated"]:
        print(
            f"Migrated {result['path']} from schema {result['from_version']} "
            f"to schema {result['to_version']}."
        )
    else:
        print(f"Database {result['path']} is already at schema {result['to_version']}.")
    return 0


def command_status(args):
    import json

    from .health import listener_status

    try:
        store = open_store()
        try:
            print(json.dumps(listener_status(store), indent=2))
        finally:
            store.close()
    except Exception as exc:  # noqa: BLE001 - any unreadable state is reported, not raised
        print(json.dumps({"needs_attention": True, "error": describe(exc)}, indent=2))
        return 1
    return 0


def describe(exc: BaseException) -> str:
    return f"{type(exc).__name__}: {exc}"[:300]


def command_check_stale(args):
    """For `orca automation ... --precheck`: exit 0 only when attention is needed.

    It fails CLOSED: if the database is missing, unreadable, corrupt or locked, that is
    reported (exit 0) once per distinct error, recorded in a marker file beside the
    database, because a precheck that crashes with exit 1 would mean "all fine"."""
    from .config import db_path_from_env
    from .health import check_stale

    marker = Path(str(db_path_from_env()) + ".precheck-error")
    try:
        store = open_store()
        try:
            code, message = check_stale(store)
        finally:
            store.close()
    except Exception as exc:  # noqa: BLE001 - see docstring
        error = describe(exc)
        try:
            if marker.exists() and marker.read_text() == error:
                print(f"still needs attention; already reported: {error}")
                return 1
            marker.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            marker.write_text(error)
        except OSError:
            pass  # cannot record it: report every time rather than never
        print(f"oanda-listener needs attention: cannot read its database ({error})")
        return 0
    marker.unlink(missing_ok=True)
    print(message)
    return code


async def verify_absent_range(
    rest,
    from_id: int,
    to_id: int,
    *,
    concurrency: int = SKIP_GAP_VERIFY_CONCURRENCY,
) -> dict:
    """Two-stage read-only verification that every transaction ID in [from_id, to_id]
    is genuinely absent on OANDA. Fails closed on any error or existing transaction."""
    try:
        summary = await rest.get("/summary")
        last_tx_id = int(summary["account"]["lastTransactionID"])
    except (BrokerError, httpx.HTTPError, OSError, KeyError, TypeError, ValueError) as exc:
        raise SkipGapVerificationError(f"failed to read OANDA /summary: {describe(exc)}") from None
    if to_id > last_tx_id:
        raise SkipGapVerificationError(
            f"cannot skip through {to_id}: OANDA lastTransactionID is {last_tx_id}"
        )

    # Stage 1: /transactions/idrange in chunks of <= 500 (HTTP 416 falls through to Stage 2).
    existing_stage1: list[tuple[int, str]] = []
    stage1_416_chunks = 0
    for lo in range(from_id, to_id + 1, SKIP_GAP_IDRANGE_CHUNK):
        hi = min(to_id, lo + SKIP_GAP_IDRANGE_CHUNK - 1)
        try:
            page = await rest.get("/transactions/idrange", **{"from": str(lo), "to": str(hi)})
        except BrokerError as exc:
            if exc.status == 416:
                stage1_416_chunks += 1
                continue
            raise SkipGapVerificationError(
                f"Stage 1 idrange {lo}-{hi} failed: {describe(exc)}"
            ) from None
        except (httpx.HTTPError, OSError, KeyError, TypeError, ValueError) as exc:
            raise SkipGapVerificationError(
                f"Stage 1 idrange {lo}-{hi} failed: {describe(exc)}"
            ) from None
        for tx in page.get("transactions") or []:
            try:
                tx_id = int(tx["id"])
            except (KeyError, TypeError, ValueError):
                raise SkipGapVerificationError(
                    "Stage 1 idrange returned a malformed transaction entry"
                ) from None
            if from_id <= tx_id <= to_id:
                existing_stage1.append((tx_id, str(tx.get("type") or "UNKNOWN")))
    if existing_stage1:
        existing_stage1.sort(key=lambda item: item[0])
        listing = ", ".join(f"{tx_id} ({tx_type})" for tx_id, tx_type in existing_stage1)
        raise SkipGapVerificationError(
            f"existing transaction(s) found in {from_id}-{to_id}: {listing}"
        )

    # Stage 2: verify EVERY ID individually via GET /transactions/{id}.
    sem = asyncio.Semaphore(max(1, concurrency))
    existing_stage2: list[tuple[int, str]] = []
    errors: list[tuple[int, str]] = []

    async def check_one(tx_id: int):
        async with sem:
            try:
                payload = await rest.get(f"/transactions/{tx_id}")
            except BrokerError as exc:
                if exc.status in (404, 416):
                    return  # confirmed absent
                detail = f"HTTP {exc.status}" if exc.status is not None else str(exc)
                errors.append((tx_id, detail))
                return
            except (httpx.HTTPError, OSError, KeyError, TypeError, ValueError) as exc:
                errors.append((tx_id, type(exc).__name__))
                return
            tx = payload.get("transaction") if isinstance(payload, dict) else None
            if isinstance(tx, dict):
                existing_stage2.append((tx_id, str(tx.get("type") or "UNKNOWN")))
            else:
                errors.append((tx_id, "unexpected HTTP 200 without transaction"))

    await asyncio.gather(*(check_one(tx_id) for tx_id in range(from_id, to_id + 1)))
    if existing_stage2:
        existing_stage2.sort(key=lambda item: item[0])
        listing = ", ".join(f"{tx_id} ({tx_type})" for tx_id, tx_type in existing_stage2)
        raise SkipGapVerificationError(
            f"existing transaction(s) found in {from_id}-{to_id}: {listing}"
        )
    if errors:
        errors.sort(key=lambda item: item[0])
        sample = ", ".join(f"{tx_id}: {err}" for tx_id, err in errors[:5])
        extra = f" (+{len(errors) - 5} more)" if len(errors) > 5 else ""
        raise SkipGapVerificationError(
            f"verification failed closed for {from_id}-{to_id}: {sample}{extra}"
        )
    return {
        "from_id": from_id,
        "to_id": to_id,
        "count": to_id - from_id + 1,
        "last_transaction_id": last_tx_id,
        "stage1_416_chunks": stage1_416_chunks,
    }


def command_skip_gap(args):
    """Operator decision: record that an open gap may be skipped. Single-ID skips
    matching an already-open single-ID gap work offline without --verify; multi-ID
    ranges or --verify require practice credentials and two-stage read-only verification."""
    from_id, to_id = args.from_id, args.to_id
    max_range = getattr(args, "max_range", SKIP_GAP_DEFAULT_MAX_RANGE)
    dry_run = bool(getattr(args, "dry_run", False))
    verify = bool(getattr(args, "verify", False))

    if from_id < 1 or to_id < from_id:
        print("skip-gap refused: --from must be >= 1 and --to must be >= --from", file=sys.stderr)
        return 2
    if max_range < 1 or max_range > SKIP_GAP_HARD_MAX_RANGE:
        print(
            f"skip-gap refused: --max-range must be between 1 and {SKIP_GAP_HARD_MAX_RANGE}",
            file=sys.stderr,
        )
        return 2
    span = to_id - from_id + 1
    if span > max_range:
        print(
            f"skip-gap refused: range {from_id}-{to_id} ({span} IDs) exceeds "
            f"--max-range={max_range}",
            file=sys.stderr,
        )
        return 2

    # Offline fast-path: single-ID skip matching an already-open single-ID gap without --verify.
    if from_id == to_id and not verify:
        try:
            store = open_store()
        except Exception as exc:  # noqa: BLE001
            print(f"skip-gap: {describe(exc)}", file=sys.stderr)
            return 2
        try:
            gap = store.open_gap()
            if gap is None:
                raise ValueError("there is no open gap to skip")
            if from_id != gap["from_id"] or to_id != gap["to_id"]:
                raise ValueError(
                    f"the open gap is {gap['from_id']}-{gap['to_id']}; offline single-ID skip "
                    f"requires matching {gap['from_id']}-{gap['to_id']} (or pass --verify)"
                )
            if dry_run:
                print(
                    f"Dry run: open gap {from_id}-{to_id} would be authorized for skip; "
                    "database not modified."
                )
                return 0
            store.authorize_skip(from_id, to_id)
        except Exception as exc:  # noqa: BLE001
            print(f"skip-gap refused: {describe(exc)}", file=sys.stderr)
            return 2
        finally:
            store.close()
        print(
            f"Recorded: transactions {from_id}-{to_id} will be skipped by the listener "
            "on its next replay pass. Events in that range will never be forwarded."
        )
        return 0

    # Verified range skip (to_id > from_id or --verify): requires practice credentials + binding.
    settings = require_practice()
    from .config import db_path_from_env
    from .store import Store
    from .streaming import ReadOnlyClient

    try:
        store = Store(db_path_from_env(), binding=(settings.environment, settings.account_id))
    except Exception as exc:  # noqa: BLE001
        print(f"skip-gap: {describe(exc)}", file=sys.stderr)
        return 2
    try:
        gap = store.open_gap()
        if gap is None:
            print("skip-gap refused: there is no open gap to skip", file=sys.stderr)
            return 2
        if from_id != gap["from_id"]:
            print(
                f"skip-gap refused: the open gap starts at {gap['from_id']}; "
                f"skip must start at {gap['from_id']}",
                file=sys.stderr,
            )
            return 2

        async def _verify():
            rest = ReadOnlyClient(settings)
            try:
                return await verify_absent_range(rest, from_id, to_id)
            finally:
                await rest.close()

        result = asyncio.run(_verify())
        if dry_run:
            print(
                f"Dry run: verified {result['count']} transaction ID(s) ({from_id}-{to_id}) "
                f"are absent on OANDA (lastTransactionID={result['last_transaction_id']}); "
                "database not modified."
            )
            return 0
        store.authorize_skip_range(from_id, to_id)
    except SkipGapVerificationError as exc:
        print(f"skip-gap refused: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:  # noqa: BLE001
        print(f"skip-gap refused: {describe(exc)}", file=sys.stderr)
        return 2
    finally:
        store.close()
    print(
        f"Verified and recorded: transactions {from_id}-{to_id} ({result['count']} IDs) will be "
        "skipped by the listener on its next replay pass. Events in that range will never be "
        "forwarded."
    )
    return 0


def build_parser():
    parser = argparse.ArgumentParser(
        prog="oanda-listener",
        description="Stream OANDA practice-account events to Orca bots (read-only).",
    )
    commands = parser.add_subparsers(dest="command")
    commands.add_parser("run", help="run the listener (default)").set_defaults(func=command_run)
    commands.add_parser(
        "migrate", help="atomically migrate listener database schema v1 -> v2 (idempotent)"
    ).set_defaults(func=command_migrate)
    commands.add_parser("status", help="print listener status as JSON").set_defaults(
        func=command_status
    )
    commands.add_parser(
        "check-stale",
        help="exit 0 only when the listener needs attention (once per outage)",
    ).set_defaults(func=command_check_stale)
    skip = commands.add_parser(
        "skip-gap", help="authorize skipping an open transaction gap (irreversible)"
    )
    skip.add_argument("--from", dest="from_id", type=int, required=True)
    skip.add_argument("--to", dest="to_id", type=int, required=True)
    skip.add_argument(
        "--dry-run",
        action="store_true",
        help="verify absence on OANDA without modifying the listener database",
    )
    skip.add_argument(
        "--max-range",
        type=int,
        default=SKIP_GAP_DEFAULT_MAX_RANGE,
        help=(
            f"maximum number of IDs to skip (default {SKIP_GAP_DEFAULT_MAX_RANGE}, "
            f"hard ceiling {SKIP_GAP_HARD_MAX_RANGE})"
        ),
    )
    skip.add_argument(
        "--verify",
        action="store_true",
        help="run two-stage OANDA read-only verification even for a single-ID skip",
    )
    skip.set_defaults(func=command_skip_gap)
    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    func = getattr(args, "func", command_run)
    raise SystemExit(func(args))


if __name__ == "__main__":
    main()
