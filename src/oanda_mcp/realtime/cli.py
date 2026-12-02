"""`oanda-listener` console script."""

import argparse
import asyncio
import logging
import os
import signal
import sys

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
    from .store import BindingMismatch

    async def main():
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)
        logging.getLogger(__name__).info("listener_starting db=%s", config.db_path)
        await run_listener(settings, config, stop)

    try:
        asyncio.run(main())
    except (ListenerLocked, BindingMismatch) as exc:
        print(f"oanda-listener refuses to start: {exc}", file=sys.stderr)
        return 2
    return 0


def open_store():
    from .config import db_path_from_env
    from .store import Store

    return Store(db_path_from_env())


def command_status(args):
    import json

    from .health import listener_status

    store = open_store()
    try:
        print(json.dumps(listener_status(store), indent=2))
    finally:
        store.close()
    return 0


def command_check_stale(args):
    """For `orca automation ... --precheck`: exit 0 only when attention is needed."""
    from .health import check_stale

    try:
        store = open_store()
    except Exception as exc:  # noqa: BLE001 - an unreadable database needs attention
        print(f"oanda-listener needs attention: cannot open its database ({type(exc).__name__})")
        return 0
    try:
        code, message = check_stale(store)
    finally:
        store.close()
    print(message)
    return code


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
    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    func = getattr(args, "func", command_run)
    raise SystemExit(func(args))


if __name__ == "__main__":
    main()
