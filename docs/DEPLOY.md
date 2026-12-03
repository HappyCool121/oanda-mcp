# Deploying OANDA MCP & `oanda-listener` (v3)

How to install the MCP server and the real-time listener from a pinned commit, upgrade safely from v1/v2 to v3 (with SQLite backup, schema migration, and rollback), configure shared guardrails and per-bot autonomy across Orca bots, and operate `skip-gap` and monitoring.

## Fresh go-live steps

```sh
# 0. Pick the commit to pin (full 40-char sha), from a clean checkout/worktree.
cd /path/to/oanda-mcp
SHA=$(git rev-parse origin/main)

# 1. Dry-run, then install that commit into ~/.local/share/oanda-mcp (release venv + launchers).
OANDA_MCP_INSTALL_DRY_RUN=1 sh deploy/install.sh "$SHA"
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
launchctl bootstrap "gui/$(id -u)" ~/Library/LaunchAgents/com.orca.oanda-listener.plist
launchctl print "gui/$(id -u)/com.orca.oanda-listener" | grep -E 'state|pid'
tail -f ~/Library/Logs/oanda-listener/listener.err.log

# 4. Point MCP clients / Orca bot launchers at ~/.local/share/oanda-mcp/bin/launch-mcp
#    (trading DISABLED by default; callers that intentionally allow practice writes export
#    OANDA_TRADING_DISABLED=0 before exec'ing launch-mcp). It automatically sets
#    OANDA_LISTENER_DB="$HOME/.local/share/oanda-mcp/listener.sqlite3", pins
#    OANDA_ENV=practice, unsets OANDA_ALLOW_LIVE, and sources optional
#    ~/.config/oanda-mcp/guardrails.env.

# 5. Staleness schedule (Orca automation). Precheck exits 0 only when attention is needed
#    (exits 1 when ok or already reported):
#    --precheck "$HOME/.local/share/oanda-mcp/bin/check-stale"   every 15 minutes.
```

The first start creates the SQLite database at schema version 3, binds it to the practice account, records the current OANDA transaction ID, reconciles any unprotected open trades once per trade, and replays no history. It seeds the default subscription from `OANDA_EVENTS_DEFAULT_BOT` / `OANDA_EVENTS_DEFAULT_CHAT` (only the listener's startup seeds; status checks and MCP tools never do).

## Upgrading v1/v2 → v3 (backup, migration & rollback runbook)

Schema v3 adds the `unprotected_alerts` table (for once-per-trade deduplication of `unprotected_trade` alerts across restarts) on top of schema v2 (`outbox.priority`, `outbox.kind`, `outbox_recipient_priority`, `alerts.delayed`). Because `unprotected_alerts` is listener-only, non-migrating tools (`status`, `check-stale`, and MCP listener tools) remain compatible with schema v2 databases before listener restart (without mutating them), while still refusing schema v1 until migration runs. Listener startup (`oanda-listener run`) and `oanda-listener migrate` both migrate schema v1/v2 → v3 atomically in a single `BEGIN IMMEDIATE` transaction (idempotent).

### Upgrade steps

```sh
# 1. Record the currently installed commit for rollback.
OLD_SHA=$(cat ~/.local/share/oanda-mcp/INSTALLED_COMMIT)
NEW_SHA=$(git rev-parse origin/main)

# 2. Take an online-safe SQLite backup BEFORE installing or restarting.
#    (Safe even while the current listener is running in WAL mode.)
STAMP=$(date +%Y%m%d%H%M%S)
sqlite3 ~/.local/share/oanda-mcp/listener.sqlite3 \
  ".backup $HOME/.local/share/oanda-mcp/listener.sqlite3.pre-v3.$STAMP.bak"
chmod 600 "$HOME/.local/share/oanda-mcp/listener.sqlite3.pre-v3.$STAMP.bak"

# 3. Validate and atomically install the new pinned commit.
OANDA_MCP_INSTALL_DRY_RUN=1 sh deploy/install.sh "$NEW_SHA"
sh deploy/install.sh "$NEW_SHA"

# 4. Restart the LaunchAgent (migrates schema v1/v2 -> v3 atomically on startup).
#    Alternatively run `oanda-listener migrate` explicitly while stopped.
launchctl kickstart -k "gui/$(id -u)/com.orca.oanda-listener"
sleep 4

# 5. Verify release SHA, service state, schema v3, health, and launchers.
cat ~/.local/share/oanda-mcp/INSTALLED_COMMIT
launchctl print "gui/$(id -u)/com.orca.oanda-listener" | grep -E 'state|pid|last exit'
sqlite3 ~/.local/share/oanda-mcp/listener.sqlite3 \
  "SELECT value FROM meta WHERE key='schema_version'"    # expect: 3
~/.local/share/oanda-mcp/current/venv/bin/oanda-listener status
~/.local/share/oanda-mcp/bin/check-stale || true         # expect: "ok (...)" with exit 1
~/.local/share/oanda-mcp/bin/skip-gap --help
```

> **Note on running Orca bot sessions:** already-open MCP stdio processes keep running the release venv they were spawned with until their session reloads or restarts. Check `ps -ef | grep '[o]anda-mcp'` to see if any open bot sessions are still on an older release path under `~/.local/share/oanda-mcp/releases/<old-sha>`.

### Rollback steps

- **Between two v3 releases (both use schema 3):**
  ```sh
  sh deploy/install.sh "$PREV_V3_SHA"
  launchctl kickstart -k "gui/$(id -u)/com.orca.oanda-listener"
  ```
- **From v3 back to a v2 or v1 release (v2 requires schema 2; v1 requires schema 1):**
  ```sh
  # Stop the listener first so no writer holds the DB or WAL files.
  launchctl bootout "gui/$(id -u)/com.orca.oanda-listener"

  # Restore the pre-upgrade backup and clear any v3 WAL/SHM sidecars.
  rm -f ~/.local/share/oanda-mcp/listener.sqlite3-wal \
        ~/.local/share/oanda-mcp/listener.sqlite3-shm
  cp -p "$HOME/.local/share/oanda-mcp/listener.sqlite3.pre-v3.$STAMP.bak" \
        ~/.local/share/oanda-mcp/listener.sqlite3
  chmod 600 ~/.local/share/oanda-mcp/listener.sqlite3

  # Re-pin the previous commit and start the LaunchAgent again.
  sh deploy/install.sh "$OLD_SHA"
  launchctl bootstrap "gui/$(id -u)" ~/Library/LaunchAgents/com.orca.oanda-listener.plist
  ```

## Shared guardrails (`~/.config/oanda-mcp/guardrails.env`)

`~/.local/share/oanda-mcp/bin/launch-mcp` automatically sources `~/.config/oanda-mcp/guardrails.env` if it exists (or `OANDA_CONFIG_FILE` if set, failing closed if that path is missing or unreadable). Because all Orca bot launchers delegate to `launch-mcp`, one `guardrails.env` enforces consistent caps across every bot without editing individual bot configs.

Leave `guardrails.env` absent to keep optional guardrails unrestricted, or create it with `chmod 600`:

```sh
umask 077
cat > ~/.config/oanda-mcp/guardrails.env <<'EOF'
# Optional shared guardrails for all Orca bots (practice-only).
# Unset or empty values remain unrestricted.

# Canonical OANDA instruments allowlist (comma-separated or JSON array)
ALLOWED_INSTRUMENTS=EUR_USD,GBP_USD,USD_JPY,XAU_USD

# Cap distinct open instruments (and pending entry orders when INCLUDE_PENDING=1)
MAX_OPEN_POSITIONS=3
MAX_OPEN_POSITIONS_INCLUDE_PENDING=1

# Daily loss limit in account currency (from OANDA session transactions, never lifetime pl)
MAX_DAILY_LOSS=200
DAILY_LOSS_RESET_TZ=America/New_York
DAILY_LOSS_RESET_HOUR=17
DAILY_LOSS_MODE=realized_plus_unrealized_drawdown
DAILY_LOSS_INCLUDE_PROSPECTIVE=0

# Total open-risk cap across open trades + pending entries + new order (unset = disabled)
MAX_TOTAL_OPEN_RISK=
MAX_TOTAL_OPEN_RISK_PCT_NAV=

# Per-trade, entry drift, market slippage bound, and preview confirmation TTL
MAX_RISK_PER_TRADE=100
PRICE_DRIFT_TOLERANCE_PCT=0.25
APPROVAL_MAX_DRIFT_PCT=0.30
MARKET_PRICE_BOUND_PCT=0.10
CONFIRMATION_TTL_SECONDS=300
EOF
chmod 600 ~/.config/oanda-mcp/guardrails.env
```

See `deploy/guardrails.env.example` for a complete commented template.

### Universal multi-bot identity & autonomy

Every Orca bot (per-bot launcher or shared launcher) shares `launch-mcp` with zero hardcoded bot names in runtime code:

- **Per-bot launcher:** export `OANDA_BOT_NAME=<bot>` (wins over any tool `bot` argument) and optionally `OANDA_AUTONOMY=protective` (only for bots explicitly approved by the owner to run protective actions autonomously).
- **Shared launcher (`launch-shared`):** leave `OANDA_BOT_NAME` unset and `OANDA_AUTONOMY=off`; each bot passes its name via the `bot` argument on orders and actions.
- **Action journal:** `launch-mcp` exports `OANDA_ACTION_JOURNAL_PATH="$home_dir/action-journal.jsonl"` (`0600`), recording every autonomous action across all opted-in bots and queryable read-only via `get_action_journal`.

Security invariants enforced by `launch-mcp`:

- `practice.env` is sourced first, then `guardrails.env`.
- `OANDA_ENV=practice` and `unset OANDA_ALLOW_LIVE` are always applied **after** sourcing `guardrails.env`.
- **Monotonic kill switches:** setting `OANDA_TRADING_DISABLED=1` or `OANDA_AUTONOMY=off` inside `guardrails.env` immediately restricts all bots (on their next restart), whereas `guardrails.env` can **never** enable writes (`1` → `0`) or escalate autonomy (`off` → `protective`) for a launcher that did not opt in.
- Restart open MCP / bot sessions after modifying `guardrails.env` (settings are loaded at process startup).

## Operating `skip-gap` (`~/.local/share/oanda-mcp/bin/skip-gap`)

If OANDA stops serving a transaction ID (neither `/transactions/idrange` nor `GET /transactions/{id}` returns it), `oanda-listener` opens a gap, alerts every subscriber once, holds the checkpoint, and keeps retrying. It **never** skips a gap automatically.

After confirming the missing IDs, use the installed wrapper `~/.local/share/oanda-mcp/bin/skip-gap` (which loads practice credentials from `~/.config/oanda-mcp/practice.env`, enforces read-only `OANDA_TRADING_DISABLED=1` + `OANDA_ENV=practice`, and targets the shared `listener.sqlite3`):

```sh
# 1. Inspect the open gap first.
~/.local/share/oanda-mcp/current/venv/bin/oanda-listener status

# 2. Dry-run verification against OANDA (modifies nothing).
~/.local/share/oanda-mcp/bin/skip-gap --from 1050 --to 1055 --dry-run

# 3. Authorize the verified skip (irreversible; those IDs will never be forwarded).
~/.local/share/oanda-mcp/bin/skip-gap --from 1050 --to 1055
```

Behavior and safety rails:

- **Single-ID offline fast path:** `oanda-listener skip-gap --from N --to N` matches an already-open single-ID gap without hitting OANDA (pass `--verify` to force two-stage OANDA verification on a single ID as well).
- **Verified multi-ID ranges (`--to > --from`) or `--verify`:** checks `to <= OANDA lastTransactionID`, scans `/transactions/idrange` in chunks of 500, and then verifies **every single ID** with `GET /transactions/{id}` expecting HTTP 404/416. Fails closed if any transaction exists or any lookup errors.
- **`--max-range <N>`:** defaults to `100` IDs per command (hard ceiling `1000`).
- The listener applies the authorized skip on its next replay pass (re-verifying before advancing and closing the gap).

## Design notes

- **Schema v3 & atomic migration.** New databases are created at schema version 3 with their environment and hashed account binding in one write transaction. Existing schema 1 and 2 databases migrate atomically to v3 via `oanda-listener migrate` or on listener startup. Because v3 only adds the listener-only `unprotected_alerts` table, non-migrating tools (`status`, `check-stale`, and MCP listener tools) remain compatible with schema 2 databases without mutating them, while schema 1, unknown schema versions, and mismatched account bindings are refused. Readers (`status`, `check-stale`) never create or migrate a database.
- **One owner.** A processor task alone touches the grouper and checkpoint, processing transaction IDs strictly in order. A reader task reads the stream, runs the 15s heartbeat watchdog, records OANDA's heartbeat time, and stages rows in a bounded queue (2,000 rows). Staging overflow reconnects and resumes from the durable checkpoint.
- **Checkpoint.** `last_transaction_id` moves only in the SQLite transaction that records everything at or below it. A group stays in the grouper, holding the checkpoint below it, until its commit succeeds.
- **Replay & gaps.** Bounded `idrange` pages (500 IDs) run up to a watermark fixed for the pass, flushing ready groups between pages. HTTP 416 halves the page down to a single ID before per-ID lookup. Any confirmed missing ID opens a held gap, alerts every subscriber at Priority 0, and retries every 60s until recovered or explicitly skipped via `skip-gap`.
- **Priority outbox, critical reserve & bounded alert queue.** Outbox rows carry Priority 0 (`margin_call`, `margin_closeout`, gap incidents), Priority 1 (normal fills/cancels), or Priority 2 (`price_alert`). Higher priorities preempt lower tiers per recipient. Priority 0 events reserve extra headroom above `OANDA_LISTENER_MAX_OUTBOX` so normal backpressure never blocks margin emergencies. Price alerts have their own independent cap (`OANDA_LISTENER_MAX_ALERT_OUTBOX`, default `200`, oldest evicted on overflow) and optional TTL (`OANDA_LISTENER_ALERT_OUTBOX_TTL_HOURS`), so alerts never starve transactions.
- **Margin-call isolation.** `MARGIN_CALL_ENTER`/`EXTEND`/`EXIT` never fold with fills/cancels (even sharing a `batchID`), flush immediately (`0s` window), pass instrument filters as account-wide events, and never include balances, account IDs, or credentials.
- **M1 price-alert sleep backfill.** Before expiring alerts or opening `/pricing/stream` (and on in-stream time jumps > 60s), `PriceAlertWatcher` backfills M1 `price=BA` candles in 4,000-minute chunks (`count=5000`, no `to` on the live-edge tail) up to `OANDA_LISTENER_ALERT_BACKFILL_MAX_HOURS` (default `168`h). `list_price_alerts` and `listener_status` are strictly read-only so they never race with backfill.
- **Read-only.** The listener's REST client refuses every non-GET request.
- **Crashes.** If a long-running task crashes, `run_listener` exits non-zero so launchd's `KeepAlive` restarts a clean process.

## Operational notes and limitations

1. **Handoff semantics.** `--type handoff` starts a bot turn per delivered event (and costs tokens). The message body tells the bot no reply is needed. `OANDA_LISTENER_MESSAGE_TYPE` accepts `handoff` or `question`.
2. **`--from oanda-listener` sender label.** Orca accepts this free label today. If a future Orca release requires a registered sender, messages stay durably queued and `check-stale` raises `backlog`.
3. **At-least-once delivery.** Timeouts (30s), crashes, or unreadable receipts are retried and counted as `ambiguous`. Every body starts with `event-id: <id>` so bots can deduplicate repeats. Receiving bots should only inform on listener events and never auto-trade from them.
4. **M1 backfill lookback cap.** Price alerts backfill up to `OANDA_LISTENER_ALERT_BACKFILL_MAX_HOURS` (default 7 days) using M1 `bid.h`/`ask.l` candles. Extremely brief intraminute spikes are captured by M1 high/low, while downtime longer than the cap is clamped to the cap window.
5. **Backpressure.** When the transaction outbox hits `OANDA_LISTENER_MAX_OUTBOX`, normal Priority 1 transactions pause (checkpoint holds for later OANDA replay) while Priority 0 margin emergencies continue using the critical reserve and Priority 2 price alerts use their independent cap.
6. **Shared DB path.** MCP subscribe/alert/status tools and `oanda-listener` must share `OANDA_LISTENER_DB` (default `~/.local/share/oanda-mcp/listener.sqlite3` matches automatically).
7. **Expired alerts close silently.** No notification is sent when an alert expires without crossing.
8. **Installer tests require Git.** `tests/test_deploy.py` calls `git rev-parse HEAD`, so run the test suite from a Git checkout/worktree rather than an exported archive.
