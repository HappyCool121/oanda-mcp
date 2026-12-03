# Deploying oanda-listener

How to install the MCP server and the real-time listener from a pinned commit, run the listener under launchd, and monitor it.

## Go-live steps

```sh
# 0. Pick the commit to pin (full sha), from this worktree.
cd /path/to/oanda-mcp
SHA=$(git rev-parse HEAD)

# 1. Install that commit into ~/.local/share/oanda-mcp (release venv + launchers).
sh deploy/install.sh "$SHA"

# 2. Optional dry check in a terminal: Ctrl-C after a few heartbeats. Then check status.
#    (Stop it before step 3: only one listener may hold the database lock.)
~/.local/share/oanda-mcp/bin/launch-listener      # logs go to stderr
~/.local/share/oanda-mcp/current/venv/bin/oanda-listener status

# 3. LaunchAgent: create the directories, render the template, lint, load.
mkdir -p ~/Library/LaunchAgents ~/Library/Logs/oanda-listener
sed "s#__HOME__#$HOME#g" deploy/launchd/com.orca.oanda-listener.plist.template \
  > ~/Library/LaunchAgents/com.orca.oanda-listener.plist
plutil -lint ~/Library/LaunchAgents/com.orca.oanda-listener.plist
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.orca.oanda-listener.plist
launchctl print gui/$(id -u)/com.orca.oanda-listener | grep -E 'state|pid'
tail -f ~/Library/Logs/oanda-listener/listener.err.log

# 4. Point the MCP config at the same database so subscribe/alert/status tools see the
#    listener. Either use ~/.local/share/oanda-mcp/bin/launch-mcp (trading DISABLED by
#    default; export OANDA_TRADING_DISABLED=0 there only if you want writes), or add
#    this line to your existing ~/.config/oanda-mcp/launch-* scripts and point their
#    exec at ~/.local/share/oanda-mcp/current/venv/bin/oanda-mcp:
#      export OANDA_LISTENER_DB="$HOME/.local/share/oanda-mcp/listener.sqlite3"
#    (The default path is the same, so this is belt-and-braces.)

# 5. Staleness schedule (you create it). Precheck exits 0 only when attention is needed:
#    --precheck "$HOME/.local/share/oanda-mcp/bin/check-stale"   every 15 minutes.

# Upgrade: install a new sha, then restart the agent:
launchctl kickstart -k gui/$(id -u)/com.orca.oanda-listener
# Rollback: sh deploy/install.sh <previous sha>, then the same kickstart.
# Stop:
launchctl bootout gui/$(id -u)/com.orca.oanda-listener
```

The first start binds the database to the practice account, records the current OANDA transaction ID and replays no history. It seeds the default subscription from `OANDA_EVENTS_DEFAULT_BOT` / `OANDA_EVENTS_DEFAULT_CHAT` (only the listener's startup seeds; status checks never do). The live MCP keeps running from `oanda-v1-review-fixes` until step 4 switches it. The new tools exist only in the stable install.

## Design notes

- **No legacy state.** A database is created once, with schema version 1 and the environment plus hashed account binding, in one write transaction. Other versions are refused. Readers (`status`, `check-stale`) never create one. The MCP tools are practice-only and open it with their own binding.
- **One owner.** A processor task alone touches the grouper and the checkpoint, and processes transaction IDs strictly in order. A reader task reads the stream, runs the heartbeat watchdog, records OANDA's heartbeat time and stages rows in a bounded queue. Staging overflow reconnects and resumes from the durable checkpoint.
- **Checkpoint.** `last_transaction_id` moves only in the SQLite transaction that records everything at or below it. A group stays in the grouper, holding the checkpoint below it, until its commit succeeds.
- **Replay.** Bounded `idrange` pages run up to a watermark fixed for the pass, and ready groups are flushed between pages. Any ID that neither `idrange` nor `GET /transactions/{id}` returns opens a gap. The listener holds it, reports it to every subscriber, and retries every 60s. Only `oanda-listener skip-gap` moves past it. A failing page leaves only its subrange pending.
- **Admission and backpressure.** Subscriptions can't outnumber the persisted capacity, and at most 50 price alerts can be active, so one event always fits. With the outbox full, processing pauses and the checkpoint stops. Alerts are stored over the limit, bounded by the alert cap.
- **Read-only.** The listener's REST client refuses every non-GET request. A lone cancelled order is described with read-only `GET /orders/{id}` and `GET /trades/{id}` calls.
- **Crashes.** If a long-running task crashes, `run_listener` exits non-zero so launchd restarts it.

## Open risks and uncertainties

1. **Handoff semantics.** `--type handoff` means "the bot takes over". Each event starts a bot turn (and costs tokens), and Orca may record the event as a handed-off task or item. The body says no reply is needed, but how anda behaves on these turns is its own concern. If a lighter type that still wakes the bot appears later, `OANDA_LISTENER_MESSAGE_TYPE` switches it, but today only `handoff` and `question` are accepted.
2. **`--from oanda-listener` is a free label** that Orca accepts today. A future Orca release could require a registered sender. If it does, deliveries queue up (nothing is lost) and `listener_status` shows them, but no event arrives until this is fixed.
3. **Delivery is at-least-once, so the same event may start more than one bot turn.** If the CLI delivers but times out (30s), crashes, or prints an unreadable receipt, the message is retried. These outcomes are counted as `ambiguous` in `listener_status`. Every body starts with `event-id: <id>`, so a bot can recognise a repeat. That is acceptable here because receiving bots only inform and never trade on an event. Anything that acts on events needs its own deduplication first. The Orca CLI code suggests `--retry-request <uuid>` with a client-chosen UUID would make resends replay instead of repeat, but its documented contract is "the UUID Orca reported for the original request", so I did not rely on it, and I sent no test message this round.
4. **Price alerts don't backfill.** A price that crossed and came back while the Mac slept or the listener was down won't fire. The pricing snapshot on reconnect only catches a level that is still crossed.
5. **Sleep timing.** macOS's monotonic clock pauses during sleep. After wake, the dead socket is noticed within about 15s of awake time, then backfill marks the missed events delayed. That behavior is designed in but untested on real hardware.
6. **Fill subject units.** The subject shows the absolute number of units closed. The signed units are in the body. OANDA's sign conventions in `tradesClosed` vs `units` weren't checked against a real take-profit close; there was no fill during the 30-second practice window.
7. **sinceid page size.** Paging stops once a page reaches the reported `lastTransactionID` or comes back empty. I didn't confirm OANDA's per-call cap for `sinceid` in the docs. The loop works with either a capped or uncapped endpoint.
8. **The 2-second fold.** Events fold when they share an OANDA `batchID` (unless both name disjoint trades) or a trade ID within 2s of broker time. A cancel whose order wasn't seen being created in this process groups by `batchID` only. That covers the take-profit + `LINKED_TRADE_CLOSED` case, because OANDA puts both in one batch.
9. **The MCP subscribe, alert and status tools need `OANDA_LISTENER_DB`** to match the listener's. The default paths already match. A custom path must be set in both places.
10. **Expired alerts are closed silently.** No message is sent.
11. **A truly missing transaction ID needs an operator.** If OANDA never serves an ID, the gap stays open, and every event after it waits until someone checks and runs `oanda-listener skip-gap`. `check-stale` raises it at once. This is deliberate: unattended skipping was judged unsafe. Gaps are single IDs, so several consecutive missing IDs need one skip each.
12. **Backpressure needs the queue to drain.** While the outbox is full, no transaction events are processed (alerts still are). If Orca stays down for days, replay must reach back that far. A range OANDA refuses (416) opens a held gap, never a silent skip.
13. **Reconnect keeps in-memory state.** Ordinary reconnects keep pending groups and buffered rows, and replay re-runs from the in-memory position. Only a staging overflow resets to the durable checkpoint. Resetting on every reconnect dropped groups still inside their 2-second window whenever a stream closed quickly.
14. **Installer test exports.** The installer tests call `git rev-parse HEAD`, so they fail when the suite runs from a non-git export of a commit. In the repository they pass.

