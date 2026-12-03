import json
import os
import stat

import pytest

from oanda_mcp.realtime.config import DEFAULT_CHAT, ListenerConfig
from oanda_mcp.realtime.delivery import (
    DeliveryResult,
    OrcaDelivery,
    build_command,
    cli_environment,
    deliver_due,
    retry_delay,
)

from .realtime_helpers import store_at


@pytest.fixture
def store(tmp_path):
    store = store_at(tmp_path / "db" / "listener.sqlite3")
    store.seed_default_subscription("anda", DEFAULT_CHAT)
    yield store
    store.close()


def test_default_anda_subscription_seeded_once(tmp_path):
    path = tmp_path / "listener.sqlite3"
    store = store_at(path)
    assert store.list_subscriptions() == []  # opening alone never seeds
    assert store.seed_default_subscription("anda", DEFAULT_CHAT) is True
    (sub,) = store.list_subscriptions()
    assert sub["bot"] == "anda" and sub["chat_id"] == DEFAULT_CHAT
    assert sub["event_kinds"] is None and sub["instruments"] is None
    store.remove_subscription(sub["id"])
    store.close()
    store = store_at(path)
    assert store.seed_default_subscription("anda", DEFAULT_CHAT) is False
    assert store.list_subscriptions() == []  # an unsubscribed default stays removed
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o600
    store.close()


def test_subscription_routing_filters(store):
    store.add_subscription("narwy", event_kinds=["take_profit", "stop_loss"])
    store.add_subscription("onda", "chat-123", instruments=["GBP_USD"])
    store.add_subscription("bot:anda", DEFAULT_CHAT)  # duplicate recipient collapses
    tp = store.recipients({"fill", "take_profit"}, {"EUR_USD"})
    assert tp == [("anda", DEFAULT_CHAT), ("narwy", None)]
    gbp_market = store.recipients({"fill", "market"}, {"GBP_USD"})
    assert gbp_market == [("anda", DEFAULT_CHAT), ("onda", "chat-123")]
    margin = store.recipients({"margin_call"}, set())
    assert ("onda", "chat-123") in margin and ("narwy", None) not in margin


@pytest.mark.parametrize(
    "kwargs",
    [
        {"bot": "--to"},
        {"bot": "a b"},
        {"bot": "ok", "chat_id": "new"},
        {"bot": "ok", "chat_id": "-x"},
        {"bot": "ok", "event_kinds": ["everything"]},
    ],
)
def test_subscription_validation(store, kwargs):
    with pytest.raises(ValueError):
        store.add_subscription(**kwargs)


def test_commit_group_is_atomic_and_marks_sent(store):
    store.commit_group([5, 6], [("anda", "c1"), ("narwy", None)], "s", "b", 4, "evt")
    assert store.already_sent([5, 6, 7]) == {5, 6}
    assert store.checkpoint == 4
    assert store.queued_count() == 2
    store.advance_checkpoint(6)
    assert store.sent_count() == 0  # IDs at or below the checkpoint are pruned
    store.advance_checkpoint(3)
    assert store.checkpoint == 6  # never moves backwards


def test_command_shape_and_minimal_environment(monkeypatch, tmp_path):
    monkeypatch.setenv("ORCA_TERMINAL_HANDLE", "term_abc")
    monkeypatch.setenv("ORCA_AGENT_SESSION_ID", "x")
    monkeypatch.setenv("OANDA_API_TOKEN", "never-pass-me")
    config = ListenerConfig(orca_cli="/Applications/Orca.app/Contents/Resources/bin/orca")
    command = build_command(config, "anda", "chat-1", "Subject", tmp_path / "b.txt")
    assert command == [
        "/Applications/Orca.app/Contents/Resources/bin/orca",
        "orchestration",
        "send",
        "--from",
        "oanda-listener",
        "--to",
        "bot:anda",
        "--chat",
        "chat-1",
        "--type",
        "handoff",
        "--subject",
        "Subject",
        "--body-file",
        str(tmp_path / "b.txt"),
        "--json",
    ]
    env = cli_environment()
    assert env["PATH"] == "/usr/bin:/bin"
    assert not any(key.startswith(("ORCA_", "OANDA_")) for key in env)


async def test_send_writes_private_body_file_and_parses_json():
    seen = {}

    async def runner(command):
        path = command[command.index("--body-file") + 1]
        seen["body"] = open(path).read()
        seen["mode"] = stat.S_IMODE(os.stat(path).st_mode)
        seen["path"] = path
        return 0, json.dumps({"ok": True, "result": {"messageId": "m1"}}), ""

    result = await OrcaDelivery(ListenerConfig(), runner).send("anda", None, "s", "hello")
    assert result.ok and result.error is None and result.message_id == "m1"
    assert seen["body"] == "hello" and seen["mode"] == 0o600
    assert not os.path.exists(seen["path"])


async def test_send_failure_modes():
    async def refused(command):
        return 1, json.dumps({"ok": False, "error": {"code": "runtime_unavailable"}}), "boom\n"

    result = await OrcaDelivery(ListenerConfig(), refused).send("anda", None, "s", "b")
    assert not result.ok and "runtime_unavailable" in result.error and not result.ambiguous

    async def missing(command):
        raise FileNotFoundError(command[0])

    result = await OrcaDelivery(ListenerConfig(), missing).send("anda", None, "s", "b")
    assert not result.ok and "cannot run orca CLI" in result.error


async def test_real_subprocess_missing_cli_is_a_failure_not_a_crash():
    config = ListenerConfig(orca_cli="/nonexistent/orca-for-tests")
    result = await OrcaDelivery(config).send("anda", None, "s", "b")
    assert not result.ok


def test_retry_delay_backoff():
    assert [retry_delay(n) for n in (1, 2, 3, 4)] == [5, 10, 20, 40]
    assert retry_delay(50) == 300


async def test_queue_retries_with_backoff_and_never_drops(store):
    store.commit_group([1], [("anda", "c1")], "first", "b1", 1, "evt")
    store.commit_group([2], [("anda", "c1")], "second", "b2", 2, "evt")
    store.commit_group([3], [("narwy", None)], "other", "b3", 3, "evt")
    calls = []
    up = {"anda": False, "narwy": True}

    class Fake:
        async def send(self, bot, chat, subject, body):
            calls.append(subject)
            if up[bot]:
                return DeliveryResult(True, message_id="m")
            return DeliveryResult(False, "orca not running")

    result = await deliver_due(store, Fake(), now=1000)
    # anda's first failure holds back its second message to keep order; narwy proceeds.
    assert calls == ["first", "other"] and result == {"sent": 1, "failed": 1, "ambiguous": 0}
    assert store.queued_count() == 2
    (first, _second) = store.queued_messages()
    assert first["attempts"] == 1 and first["next_attempt_at"] == 1005
    assert first["last_error"] == "orca not running"

    calls.clear()
    await deliver_due(store, Fake(), now=1001)  # not due yet: nothing, not even "second"
    assert calls == []

    await deliver_due(store, Fake(), now=1006)
    assert store.queued_messages()[0]["attempts"] == 2
    assert store.queued_messages()[0]["next_attempt_at"] == 1016

    up["anda"] = True
    calls.clear()
    await deliver_due(store, Fake(), now=1016)
    assert calls == ["first", "second"] and store.queued_count() == 0


async def test_queue_survives_restart(tmp_path):
    path = tmp_path / "q.sqlite3"
    store = store_at(path)
    store.commit_group([1], [("anda", "c1")], "s", "b", 1, "evt")
    store.close()
    store = store_at(path)
    assert store.queued_count() == 1
    store.close()
