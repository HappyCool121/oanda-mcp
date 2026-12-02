"""Deliver queued messages to Orca bots through the local Orca CLI, retrying forever.

Proven from outside any Orca terminal (launchd-like `env -i`):
    orca orchestration send --from oanda-listener --to bot:<name> [--chat <id>]
        --type handoff --subject <s> --body-file <file> --json
`--from` is required outside an Orca terminal; `status` never wakes a bot.
"""

import asyncio
import json
import logging
import os
import tempfile
import time

from .config import ListenerConfig
from .store import Store

log = logging.getLogger(__name__)

MIN_BACKOFF = 5.0
MAX_BACKOFF = 300.0


def retry_delay(attempts: int) -> float:
    """attempts is the number of failures so far (1 after the first failure)."""
    return min(MAX_BACKOFF, MIN_BACKOFF * 2 ** max(0, attempts - 1))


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
        subject,
        "--body-file",
        str(path),
        "--json",
    ]
    return command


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
            return 124, "", "orca CLI timed out"
        return process.returncode, out.decode(errors="replace"), err.decode(errors="replace")

    async def send(self, bot: str, chat_id: str | None, subject: str, body: str):
        """Returns (ok, error). The body goes through a private temp file, never argv."""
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
                return False, f"cannot run orca CLI: {type(exc).__name__}"
        finally:
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass
        if code == 0:
            try:
                parsed = json.loads(out) if out.strip() else {"ok": True}
            except ValueError:
                parsed = {"ok": True}
            if parsed.get("ok", True):
                return True, None
            return False, str(parsed.get("error", {}).get("code", "orca refused"))
        detail = (err or out).strip().splitlines()
        return False, f"exit {code}: {detail[-1][:200] if detail else 'no output'}"


async def deliver_due(store: Store, delivery: OrcaDelivery, now=None) -> dict:
    """One pass over the queue. A failure for a recipient holds its later messages back
    so each bot still sees events in order. Nothing is ever dropped."""
    now = time.time() if now is None else now
    blocked, sent, failed = set(), 0, 0
    for message in store.queued_messages():
        key = (message["bot"], message["chat_id"])
        if key in blocked:
            continue
        if message["next_attempt_at"] > now:
            blocked.add(key)
            continue
        ok, error = await delivery.send(
            message["bot"], message["chat_id"], message["subject"], message["body"]
        )
        if ok:
            store.delivered(message["id"])
            sent += 1
        else:
            blocked.add(key)
            failed += 1
            attempts = message["attempts"] + 1
            store.delivery_failed(message["id"], error or "unknown", now + retry_delay(attempts))
            log.warning("delivery_failed bot=%s attempts=%s error=%s", key[0], attempts, error)
    return {"sent": sent, "failed": failed}
