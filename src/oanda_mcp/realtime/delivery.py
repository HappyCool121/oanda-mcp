"""Deliver queued messages to Orca bots through the local Orca CLI, retrying forever.

Delivery is AT-LEAST-ONCE. Orca's `--retry-request` is documented only for re-issuing a
request Orca already reported an ID for, so a send that timed out or crashed is resent as
a new request; receivers can spot a repeat by the stable "Event ID" in every body.

Proven from outside any Orca terminal (launchd-like `env -i`):
    orca orchestration send --from oanda-listener --to bot:<name> [--chat <id>]
        --type handoff --subject <s> --body-file <file> --json
`--from` is required outside an Orca terminal; `status` never wakes a bot.
"""

import asyncio
import json
import logging
import os
import re
import tempfile
import time
from dataclasses import dataclass

from .config import ListenerConfig
from .store import Store

log = logging.getLogger(__name__)

MIN_BACKOFF = 5.0
MAX_BACKOFF = 300.0
TIMEOUT_EXIT = 124
CONTROL = re.compile(r"[\x00-\x1f\x7f]")


def retry_delay(attempts: int) -> float:
    """attempts is the number of failures so far (1 after the first failure). The exponent
    is capped first, so a very long outage can never overflow."""
    exponent = min(max(0, attempts - 1), 16)
    return min(MAX_BACKOFF, MIN_BACKOFF * 2**exponent)


def cli_environment() -> dict:
    """A launchd-like environment. Orca session variables are never inherited, so the
    CLI cannot act as (or consume the mailbox of) whichever terminal started us."""
    env = {"HOME": os.environ.get("HOME", os.path.expanduser("~")), "PATH": "/usr/bin:/bin"}
    for key in ("LANG", "LC_ALL", "TMPDIR", "USER"):
        if os.environ.get(key):
            env[key] = os.environ[key]
    return env


def build_command(config: ListenerConfig, bot: str, chat_id: str | None, subject: str, path):
    command = [
        config.orca_cli,
        "orchestration",
        "send",
        "--from",
        config.sender,
        "--to",
        f"bot:{bot}",
    ]
    if chat_id:
        command += ["--chat", chat_id]
    command += [
        "--type",
        config.message_type,
        "--subject",
        # argv cannot carry NUL; keep the subject one clean line whatever the source.
        CONTROL.sub(" ", subject)[:300],
        "--body-file",
        str(path),
        "--json",
    ]
    return command


@dataclass(frozen=True)
class DeliveryResult:
    ok: bool
    error: str | None = None
    # True when Orca may have accepted the message even though we saw no valid receipt
    # (timeout, crash, unreadable output). Retrying then can repeat the message:
    # delivery is at-least-once, and each body carries a stable "Event ID".
    ambiguous: bool = False
    message_id: str | None = None


def parse_receipt(out: str) -> str | None:
    """The Orca message id from a valid `--json` success receipt, else None."""
    try:
        parsed = json.loads(out)
    except (ValueError, TypeError):
        return None
    if not isinstance(parsed, dict) or parsed.get("ok") is not True:
        return None
    message_id = (parsed.get("result") or {}).get("messageId")
    if isinstance(message_id, str) and message_id.strip():
        return message_id
    return None


def refusal_code(out: str) -> str | None:
    try:
        parsed = json.loads(out)
    except (ValueError, TypeError):
        return None
    if isinstance(parsed, dict) and parsed.get("ok") is False:
        error = parsed.get("error") or {}
        return str(error.get("code") or "orca refused")[:100]
    return None


class OrcaDelivery:
    def __init__(self, config: ListenerConfig, runner=None):
        self.config = config
        self.runner = runner or self._run

    async def _run(self, command: list[str]) -> tuple[int, str, str]:
        process = await asyncio.create_subprocess_exec(
            *command,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=cli_environment(),
        )
        try:
            out, err = await asyncio.wait_for(
                process.communicate(), timeout=self.config.delivery_timeout
            )
        except TimeoutError:
            process.kill()
            await process.wait()
            return TIMEOUT_EXIT, "", "orca CLI timed out"
        return process.returncode, out.decode(errors="replace"), err.decode(errors="replace")

    async def send(self, bot: str, chat_id: str | None, subject: str, body: str):
        """Send one message. The body goes through a private temp file, never argv.
        Success requires exit 0 AND a valid JSON receipt with a message id."""
        with tempfile.NamedTemporaryFile(
            "w", prefix="oanda-listener-", suffix=".txt", delete=False
        ) as handle:
            handle.write(body)
            path = handle.name
        try:
            os.chmod(path, 0o600)
            command = build_command(self.config, bot, chat_id, subject, path)
            try:
                code, out, err = await self.runner(command)
            except (FileNotFoundError, PermissionError) as exc:
                return DeliveryResult(False, f"cannot run orca CLI: {type(exc).__name__}")
        finally:
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass
        message_id = parse_receipt(out)
        if code == 0 and message_id:
            return DeliveryResult(True, message_id=message_id)
        refused = refusal_code(out)
        if refused:
            return DeliveryResult(False, f"exit {code}: {refused}")
        detail = (err or out).strip().splitlines()
        last = detail[-1][:200] if detail else "no output"
        if code == 0:
            return DeliveryResult(False, f"exit 0 without a valid receipt: {last}", True)
        return DeliveryResult(False, f"exit {code}: {last}", True)


async def deliver_due(store: Store, delivery, now=None, clock=time.time, per_recipient=20) -> dict:
    """One pass: each recipient's oldest due message, then its next, up to per_recipient.
    A failure stops only that recipient (order kept); nothing is ever dropped."""
    sent = failed = ambiguous = 0
    done: set = set()
    counts: dict = {}
    while True:
        heads = [
            row
            for row in store.due_heads(clock() if now is None else now)
            if (row["bot"], row["chat_id"]) not in done
        ]
        if not heads:
            break
        for message in heads:
            key = (message["bot"], message["chat_id"])
            try:
                result = await delivery.send(
                    message["bot"], message["chat_id"], message["subject"], message["body"]
                )
            except Exception as exc:  # noqa: BLE001 - a bad row must not stop other recipients
                result = DeliveryResult(False, f"send failed: {type(exc).__name__}")
            if result.ok:
                store.delivered(message["id"])
                sent += 1
                counts[key] = counts.get(key, 0) + 1
                if counts[key] >= per_recipient:
                    done.add(key)
                continue
            done.add(key)
            failed += 1
            ambiguous += int(result.ambiguous)
            attempts = message["attempts"] + 1
            failed_at = clock() if now is None else now  # after the send, not before it
            store.delivery_failed(
                message["id"],
                result.error or "unknown",
                failed_at + retry_delay(attempts),
                result.ambiguous,
            )
            log.warning(
                "delivery_failed bot=%s attempts=%s ambiguous=%s error=%s",
                key[0],
                attempts,
                result.ambiguous,
                result.error,
            )
    return {"sent": sent, "failed": failed, "ambiguous": ambiguous}
