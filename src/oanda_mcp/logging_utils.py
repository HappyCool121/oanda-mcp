"""Stderr-only logging; never log request headers, bodies, tokens, or broker error text."""

import logging
import sys


def configure_logging():
    logging.basicConfig(
        stream=sys.stderr,
        level=logging.WARNING,
        format="%(asctime)s level=%(levelname)s logger=%(name)s message=%(message)s",
        force=True,
    )
    # HTTP loggers can include URLs/account IDs; do not enable wire logging.
    logging.getLogger("httpx").setLevel(logging.CRITICAL)
    logging.getLogger("httpcore").setLevel(logging.CRITICAL)
