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
    from .listener import run_listener

    async def main():
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)
        logging.getLogger(__name__).info("listener_starting db=%s", config.db_path)
        await run_listener(settings, config, stop)

    asyncio.run(main())
    return 0


def build_parser():
    parser = argparse.ArgumentParser(
        prog="oanda-listener",
        description="Stream OANDA practice-account events to Orca bots (read-only).",
    )
    commands = parser.add_subparsers(dest="command")
    commands.add_parser("run", help="run the listener (default)").set_defaults(func=command_run)
    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    func = getattr(args, "func", command_run)
    raise SystemExit(func(args))


if __name__ == "__main__":
    main()
