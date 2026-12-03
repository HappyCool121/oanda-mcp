"""`oanda-listener` console script."""

import argparse
import asyncio
import logging
import os
import signal
import sqlite3
import sys
from pathlib import Path

from ..config import Settings
from ..logging_utils import configure_logging
from .config import ListenerConfig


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
    """Open an EXISTING database; readers never create one (or seed anything)."""
    from .config import db_path_from_env
    from .store import Store

    return Store(db_path_from_env())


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


def command_skip_gap(args):
    """Operator decision: record that an open gap may be skipped. The listener applies it
    on its next replay pass; nothing else ever skips a transaction."""
    try:
        store = open_store()
    except Exception as exc:  # noqa: BLE001
        print(f"skip-gap: {describe(exc)}", file=sys.stderr)
        return 2
    try:
        store.authorize_skip(args.from_id, args.to_id)
    except Exception as exc:  # noqa: BLE001
        print(f"skip-gap refused: {describe(exc)}", file=sys.stderr)
        return 2
    finally:
        store.close()
    print(
        f"Recorded: transactions {args.from_id}-{args.to_id} will be skipped by the listener "
        "on its next replay pass. Events in that range will never be forwarded."
    )
    return 0


def build_parser():
    parser = argparse.ArgumentParser(
        prog="oanda-listener",
        description="Stream OANDA practice-account events to Orca bots (read-only).",
    )
    commands = parser.add_subparsers(dest="command")
    commands.add_parser("run", help="run the listener (default)").set_defaults(func=command_run)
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
    skip.set_defaults(func=command_skip_gap)
    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    func = getattr(args, "func", command_run)
    raise SystemExit(func(args))


if __name__ == "__main__":
    main()
