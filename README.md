# OANDA execution MCP (v3)

**PRACTICE ACCOUNTS ONLY. Not production-audited. Trading can lose more than a planned stop risk; gaps, slippage, financing and conversion changes are not guaranteed away. No live account was used to build or test this server.**

A lightweight local Python 3.11+ [MCP](https://modelcontextprotocol.io) stdio server using the official SDK's FastMCP, httpx and Pydantic v2. An AI client translates natural language into typed intents; this server deterministically resolves references, sizes, validates, previews, and executes only a confirmed payload. It is an **execution interface, not a strategy engine**. It does not parse prose or decide whether a trade is wise.

`SPX500_USD` is an OANDA index CFD, subject to region/account availability, **not CME ES futures**: different contract units, prices, hours, margin and market structure. Never substitute one for the other. Instrument aliases are exact and account-specific, never fuzzy. An actual OANDA instrument name wins over an alias collision, with an explanatory note.

## Install / run

```bash
cd /absolute/path/to/oanda-mcp
uv venv --python 3.11
uv pip install -e '.[dev]'
umask 077
cp -n .env.example .env
chmod 600 .env
# Edit .env locally with PRACTICE credentials. Keep the kill switch at 1 initially.
set -a; source .env; set +a   # source only a trusted file; the server does not load .env itself
.venv/bin/python -m oanda_mcp.server
```

Or `python3 -m venv .venv && .venv/bin/python -m pip install -e '.[dev]'`.
The executable `.venv/bin/oanda-mcp` is equivalent. Stdout is reserved for MCP JSON-RPC; logs go to stderr. Start without credentials to list tools; actual broker queries need environment credentials. Stop with Ctrl-C. Set `OANDA_TRADING_DISABLED=0` **only after you are ready for practice-account writes**.

## Connect a client

Use an absolute path to this checkout's virtualenv (or the stable launcher `~/.local/share/oanda-mcp/bin/launch-mcp`; see `docs/DEPLOY.md`). Export credentials to the process launching the client or configure them in the client's private environment. GUI apps may omit shell exports. Keep the local `.env` private and ignored by Git. Keep credential values out of tracked config, tool arguments and chat.

### Shared guardrails config (`~/.config/oanda-mcp/guardrails.env`)

When using the stable launcher `~/.local/share/oanda-mcp/bin/launch-mcp` (which Orca bot launchers delegate to), an optional `~/.config/oanda-mcp/guardrails.env` file (`chmod 600`) is sourced automatically after `~/.config/oanda-mcp/practice.env` so one guardrail policy applies across all Orca bots:

- Override the file path with `OANDA_CONFIG_FILE` (fails closed if set to a missing or unreadable path).
- **Practice-only pinning always wins:** `launch-mcp` enforces `unset OANDA_ALLOW_LIVE` and `export OANDA_ENV=practice` after sourcing `guardrails.env`.
- **Monotonic kill switches:** `guardrails.env` may tighten `OANDA_TRADING_DISABLED` (`0` → `1`) or downgrade `OANDA_AUTONOMY` (`protective` → `off`), but can never enable writes or autonomy for a caller that did not opt in.
- **Universal multi-bot identity:** per-bot launchers export `OANDA_BOT_NAME=<bot>` (which takes precedence over tool arguments), while shared launchers (`launch-shared`) leave `OANDA_BOT_NAME` unset so each bot passes its name explicitly via the `bot` argument.
- Restart running MCP / bot sessions after editing `guardrails.env`. See `deploy/guardrails.env.example` and `docs/DEPLOY.md` for a full example.

### Claude Desktop (`claude_desktop_config.json`)

```json
{
  "mcpServers": {
    "oanda": {
      "command": "/absolute/path/to/oanda-mcp/.venv/bin/python",
      "args": ["-m", "oanda_mcp.server"],
      "env": {
        "OANDA_ENV": "practice",
        "OANDA_TRADING_DISABLED": "1"
      }
    }
  }
}
```

This inherits `OANDA_API_TOKEN` and `OANDA_ACCOUNT_ID` from the launching environment. If your GUI client cannot inherit them, add their actual values **only to its local private env configuration**, never to repository files.

### Pi (`~/.pi/agent/mcp.json` or trusted-project `.pi/mcp.json`)

```json
{
  "mcpServers": {
    "oanda": {
      "command": "/absolute/path/to/oanda-mcp/.venv/bin/python",
      "args": ["-m", "oanda_mcp.server"],
      "env": {
        "OANDA_API_TOKEN": "${OANDA_API_TOKEN}",
        "OANDA_ACCOUNT_ID": "${OANDA_ACCOUNT_ID}",
        "OANDA_ENV": "practice",
        "OANDA_TRADING_DISABLED": "1"
      },
      "description": "Practice-first confirmed OANDA trade execution",
      "exposure": "direct"
    }
  }
}
```

Or after exporting your environment:

```bash
pi mcp add oanda -- /absolute/path/to/oanda-mcp/.venv/bin/python -m oanda_mcp.server
pi mcp list
```

Use `/reload` and `/mcp` to reconnect/inspect. The client must **show the preview, ask the human, and only then invoke `place_order`**. Require client-level approval for *all* destructive tools, including amend/cancel/close. A token binds a payload; it cannot prove a human approved it. Do not give an autonomous strategy blanket tool approval.

## MCP tools (24 total)

### Trading and account tools (14)

| Tool | Arguments / behavior |
| --- | --- |
| `get_price` | Optional `instrument`; bid, ask, mid, spread, time, age, `stale`, tradeable. |
| `get_candles` | `query`: instrument, granularity, `count` **or** timezone-aware `from` + `to`, `price` M/B/A. Completed only by default. `include_incomplete=true` explicitly returns flagged forming bars; helpers still use completed bars only. |
| `get_instruments` | Optional instrument; display name, pip location/precision, margin, units precision/min/max, and `minimum_trailing_stop_distance` / `maximum_trailing_stop_distance`. Catalog cached for 5 minutes. |
| `get_account` | Balance, NAV, realized/unrealized P&L, margin, trade/position/order counts, currency. |
| `get_orders` | Pending orders, optional instrument, normalized side/prices/bounds/exits (including `trailing_stop`, `distance`, `trailing_stop_value`)/IDs. |
| `get_positions` | Open positions, optional instrument, long/short units, average prices, P&L, trade IDs. |
| `get_risk_snapshot` | Read-only live open-risk breakdown across all open trades and pending entry orders: risk per trade (to nearest stop, using current `trailingStopValue` for trailing stops), per pending entry, per instrument, and in total (in account currency + `% NAV`), plus unprotected trades and open-risk cap headroom. |
| `get_daily_summary` | Optional ISO `start` and `end`, plus optional `bot` and `strategy` filters. Session P&L breakdown (trading P&L, financing, commission, guaranteed execution fees, dividend adjustments, net realized P&L), normalized fills (with `bot` and `strategy` tags), sanitized account snapshot (no account ID), open positions, pending orders, guardrail & open-risk headroom, and `truncated` flag. Defaults to the current FX session, or the just-completed 24h FX session when called within 3 hours of rollover (stepping back over weekend rollovers to Friday). Read-only. |
| `prepare_order` | Required `intent` (fixed `stop_loss` and/or `trailing_stop: {distance_pips}`), optional `strategy` and `bot` tags (`OANDA_BOT_NAME` > `bot` arg > `unknown`), plus optional one-tap approval arguments `reference_price`, `max_drift_pct`, `max_drift_pips`, `approval_item_id`. Returns read-only `preview` (including `price_bound`, `market_price_bound_pct`, `drift_protection`, trailing distance in pips/price + starting trigger, `modeled_risk_pct_nav`, `bot`, `strategy`, and `guardrails`), `preview_table`, exact `order_request` (with `clientExtensions` + `tradeClientExtensions`), `canonical_intent`, `approval_context`, single-use `confirmation_token`, `expires_at`, and `confirmation_required`. **Never POSTs.** |
| `place_order` | Required `confirmation_token`; revalidates fresh quote, market spot drift (skipped on pending `LIMIT`/`STOP`/`MARKET_IF_TOUCHED` entries, which still revalidate entry side, exits, expiry, and all risk/margin/guardrail caps), account, exposure, duplicates, approval dedup, and all guardrails (including `MAX_TOTAL_OPEN_RISK` / `MAX_TOTAL_OPEN_RISK_PCT_NAV` when set), then submits the unchanged prepared payload once. Returns broker status and real IDs. |
| `modify_order` | `order_id`, optional `entry_price`, `take_profit`, `stop_loss`, timezone-aware `expires_at`; optional `prepare_only` / `confirmation_token`. Pending entry LIMIT/STOP with full safety and guardrail revalidation. Always requires owner approval (never autonomous). |
| `cancel_order` | Exactly one `order_id` **or** `all_orders=true` (optional `instrument` filter), plus optional `reason`, `bot`, `prepare_only`, `confirmation_token`. Under `OANDA_AUTONOMY=protective`, cancelling pending **entry** orders only (`LIMIT`/`STOP`/`MARKET_IF_TOUCHED`) runs autonomously with a non-empty `reason`; cancelling protective orders or mixed `all_orders` fails closed and requires owner approval. |
| `modify_position` | Instrument, optional `stop_loss`, `take_profit`, `side`, `trailing_stop_pips`, `remove_trailing_stop`, plus optional `reason`, `bot`, `prepare_only`, `confirmation_token`. Preserves existing trailing stops unless explicitly modified/removed; refuses removing a trailing stop unless a fixed stop-loss remains; keeps guaranteed-stop refusal intact. Under `OANDA_AUTONOMY=protective`, strictly tightening/adding stops or adding/tightening trailing stops runs autonomously with a non-empty `reason`; widening, removing stops, `take_profit` edits, or mixed multi-trade effects require owner approval. |
| `close_position` | Instrument, `side` long/short/both, string `units` ALL, explicit number, or `50%`, plus optional `reason`, `bot`, `prepare_only`, `confirmation_token`. Both sides requires ALL. Under `OANDA_AUTONOMY=protective`, partial or full closes run autonomously with a non-empty `reason`. |

Numbers are returned as decimal strings to avoid binary floating-point surprises. Errors are MCP tool errors; never interpret an error or an unknown transport outcome as a fill.

### History, journal, events and alerts tools (10)

| Tool | Arguments / behavior |
| --- | --- |
| `get_transactions` | Exactly one of `since_id` **or** `start` (+ optional `end`); optional `types` (OANDA transaction types, e.g. `ORDER_FILL`); `limit` 1-1000 (default 100). Pages `sinceid` / `idrange`. Returns `next_since_id` (the last returned row: pass it as the next `since_id` to continue without skipping) and `broker_last_transaction_id` (OANDA's high-water mark, **not** a cursor). Balance, account and user ID fields are removed. Read-only. |
| `get_trade_history` | Closed trades, newest first: units, open/close price, realized P&L, financing, times, closing transaction IDs, `bot`, and `strategy`. Optional `instrument`, `bot`, `strategy`, `count` 1-500, and ISO `start`/`end` filtering by `closeTime` (scans up to 10 pages of 500 closed trades and sets `truncated=true` if older pages remain). Read-only. |
| `get_action_journal` | Read-only local journal of autonomous protective actions executed under `OANDA_AUTONOMY=protective`, newest first (stored with `0600` permissions under `~/.local/share/oanda-mcp/action-journal.jsonl`, overridable via `OANDA_ACTION_JOURNAL_PATH` / `OANDA_DATA_DIR`). Optional filters: `limit` (1-500), `bot`, `instrument`, `tool`, `start`, `end`. |
| `subscribe_events` | `bot`, optional `chat_id` (from `orca bot chats`), optional `event_kinds`, optional `instruments`. Adds a routing rule for the listener. Subscriptions with no `event_kinds` filter receive all kinds including `exit_changed` and `unprotected_trade`. Note: `margin_call` covers `MARGIN_CALL_ENTER`/`EXTEND`/`EXIT`; `margin_closeout` covers forced liquidation fills (`MARKET_ORDER_MARGIN_CLOSEOUT`). |
| `list_event_subscriptions` | All subscriptions, optionally for one `bot`. |
| `unsubscribe_events` | `subscription_id`. |
| `set_price_alert` | `instrument`, `direction` above/below, `price`, optional `note`, `expires_at`, `bot` (+ `chat_id`). Returns the current bid/ask and whether the condition is already met. |
| `list_price_alerts` | `status` active (default), triggered, cancelled, expired or all. Strictly read-only (alert expiry is owned by `oanda-listener` after M1 sleep backfill). |
| `cancel_price_alert` | `alert_id`; only active alerts can be cancelled. |
| `listener_status` | Strictly read-only listener health: connection state, last OANDA heartbeat and transaction ID, queued tx/alert message counts, alert outbox capacity and drop counts, pricing backfill error, last skipped range, active alerts, and `needs_attention`. |

The subscription, alert and status tools only touch the local listener database (`OANDA_LISTENER_DB`, default `~/.local/share/oanda-mcp/listener.sqlite3`). They never call an OANDA write endpoint.

## One-tap approvals (Orca bots)

`prepare_order` supports one-tap human approvals via Orca Items without blindly re-using stale quotes or letting a delayed tap place a trade after a large market move:

- **`expires_in_seconds`** on pending `OrderIntent`s (mutually exclusive with `expires_at`): stored in `canonical_intent` so re-preparing on a delayed Approve tap computes a fresh GTD expiry instead of failing with an expired timestamp.
- **`canonical_intent` & `approval_context`**: `prepare_order` returns a JSON-serializable `canonical_intent` (with aliases resolved to canonical OANDA names and relative exits preserved) and `approval_context` (`prepared_at`, `reference_price`, `default_max_drift_mode`, `default_max_drift_pct`, `default_max_drift_pips`, `default_max_drift_price`, `spot_drift_enforced_on_place`, `confirmation_ttl_seconds`, `repricing_mode`: `relative_exits`, `fixed_exits`, or `mixed`).
- **`reference_price`, `max_drift_pct` & `max_drift_pips`**: when re-preparing on Approve, pass the original `reference_price` and optional `max_drift_pct` (defaults to `APPROVAL_MAX_DRIFT_PCT`, default `0.30%`, scaling proportionally across FX and indices) or legacy `max_drift_pips` (mutually exclusive). If the current executable quote moved further than the drift limit, `prepare_order` fails closed and issues no token. For fixed-price pending `LIMIT`/`STOP` orders, `reference_price` is optional on re-prepare (omitting it skips spot-drift rejection while still validating live entry-side crossing, expiry, margin, and guardrails).
- **`approval_item_id`**: pass `"orca-item-<id>"` when re-preparing for execution. Once a submission attempt is sent (including ambiguous timeouts or cancelled POSTs), the same `approval_item_id` is blocked from duplicate submission within the server process; pre-POST safety failures and definite 4xx rejections do not burn the ID.

See `docs/BOT_WORKFLOW.md` for the complete universal Orca bot workflow and Tue–Sat 06:30 SGT daily summary automation recipe.

## Real-time events: `oanda-listener` (v3)

`oanda-listener run` is a long-running, **read-only**, **practice-only** process. It refuses to start unless `OANDA_ENV=practice` and both credentials are set. Its REST client refuses any non-GET request.

- **Stream:** holds `https://stream-fxpractice.oanda.com/v3/accounts/{id}/transactions/stream` open. A reader task enforces the watchdog independently of replay: with no `HEARTBEAT` for 15 seconds it reconnects, with exponential backoff (1s, 2s, 4s … 60s), reset by the next heartbeat. Heartbeat freshness uses OANDA's heartbeat `time`, not the local clock.
- **No gaps or repeats:** one processor task owns ordering and processes transaction IDs strictly in sequence. Replay reads bounded `/transactions/idrange` pages (500 IDs) below a watermark fixed at the start of each pass, and commits as it goes. Stream rows wait in bounded staging (2,000 rows). If staging overflows, the listener reconnects and resumes from the durable checkpoint. An ID that neither `idrange` nor a per-ID lookup (`GET /transactions/{id}`) returns opens a **gap**. The checkpoint holds before it, every subscriber gets one Priority 0 incident message whatever its filters, `listener_status` and `check-stale` raise it, and the listener keeps retrying. **It never skips a gap on its own.**
- **Verified range `skip-gap`:** only an operator can skip an open gap:
  - A single-ID skip matching an already-open single-ID gap (`oanda-listener skip-gap --from N --to N`) works offline unless `--verify` is passed.
  - Multi-ID ranges (`--to > --from`) or `--verify` require practice credentials and run **two-stage read-only verification** against OANDA (`/summary`, `/transactions/idrange` in 500-ID chunks, and per-ID `GET /transactions/{id}`), failing closed if any transaction exists or any lookup errors.
  - Supports `--dry-run` (verify without writing) and `--max-range` (default `100`, hard ceiling `1000`). Use the stable wrapper `~/.local/share/oanda-mcp/bin/skip-gap`.
- **Forwarded events, exit folding & unprotected-trade alerts:**
  - Forwards `ORDER_FILL` (including parsed `bot` and `strategy` tags from client extensions), `ORDER_CANCEL` (entry orders), `MARGIN_CALL_ENTER` / `MARGIN_CALL_EXTEND` / `MARGIN_CALL_EXIT`, folded `exit_changed` notifications, and `unprotected_trade` warnings.
  - **One message per exit change (`exit_changed`):** folds OANDA cancel-and-replace pairs (`ORDER_CANCEL` with `CLIENT_REQUEST_REPLACED` + replacement `STOP_LOSS_ORDER` / `TAKE_PROFIT_ORDER` / `TRAILING_STOP_LOSS_ORDER`) into a single human-readable line (e.g. `XAG/USD stop-loss moved 44.218 → 44.944 (trade 27)`), reports exits added or removed later, keeps fill-time (`ON_FILL`) exit creations quiet, and coalesces bursts arriving within ~3 seconds into one message with one line per trade (e.g. `Stop-losses moved on 5 trades`) and zero raw "order cancelled" noise.
  - **Unprotected-trade alert (`unprotected_trade`):** detects open trades with neither a fixed stop-loss nor a trailing stop on startup (`/openTrades` reconciliation) and from live transactions (trade opened without stop, or stop removed), deduplicated **once per trade** in SQLite (`unprotected_alerts`).
  - **Margin-call hardening:** `MARGIN_CALL_*` events never fold with any other event (even in the same `batchID`), flush immediately (`0s` window instead of `2s`), carry Priority 0 with critical outbox reserve headroom, pass instrument filters as account-wide events, and render enriched status/action text (including `#extensionNumber` on `MARGIN_CALL_EXTEND`). `margin_closeout` fills (`MARKET_ORDER_MARGIN_CLOSEOUT`) also receive Priority 0 and critical outbox reserve.
- **Grouping:** non-margin-call events in the same OANDA batch (unless naming disjoint trades), or for the same trade within 2 seconds of broker time, fold into one message (e.g., take-profit fill + stop-loss `LINKED_TRADE_CLOSED`). Exit changes coalesce across trades/instruments over a 3-second burst window.
- **Delivery (at-least-once, priority-ordered):** each message is written to an on-disk SQLite outbox with a priority tier, then sent via the local Orca CLI (`ORCA_CLI_COMMAND`, falling back to `orca`). Every body begins with `event-id: <id>` (`oanda-tx-<first tx id>`, `oanda-alert-<id>`, `oanda-gap-<id>`). Only exit 0 **with** a type-checked JSON receipt (`ok: true`, non-empty `result.messageId`) counts as delivered. Retries back off from 5s doubling to 5 min per recipient.
  - **Three priority tiers:** `Priority 0` (critical: `margin_call`, `margin_closeout`, `listener` gap incidents) → `Priority 1` (high: normal fills and cancels) → `Priority 2` (normal: `price_alert`). Delivery preserves chronological order within each tier per recipient while letting higher-priority emergencies preempt backlogged lower tiers even if a lower tier is in retry backoff.
- **Routing:** subscriptions specify `(bot, optional chat_id, optional event_kinds, optional instruments)`. Only the listener's own startup seeds the default subscription (`OANDA_EVENTS_DEFAULT_BOT` / `OANDA_EVENTS_DEFAULT_CHAT`, default `anda` in `01b34d60-1ebe-4729-ad44-daea7f136783`), once per database; `status`, `check-stale`, and MCP tools never seed.
- **Capacity, backpressure, and bounded alert outbox:**
  - Transaction outbox cap: `OANDA_LISTENER_MAX_OUTBOX` (default `5000`, minimum `10`), persisted on startup. Subscriptions cannot outnumber this cap. When full, normal transaction processing pauses and the checkpoint holds so OANDA replays them later. Priority 0 emergencies reserve extra critical headroom above `max_outbox` so fills or alerts never block margin calls or closeouts.
  - Independent price-alert outbox cap: `OANDA_LISTENER_MAX_ALERT_OUTBOX` (default `200`, minimum `10`, with at most 50 active price alerts). Queued price alerts never starve transaction processing. On overflow, the oldest queued `price_alert` rows are evicted and counted in `dropped_alert_messages` / `last_alert_drop_at`. Optional `OANDA_LISTENER_ALERT_OUTBOX_TTL_HOURS` prunes aged queued alerts and records the same drop metrics.
- **Schema v3 & atomic migration:** new databases initialize at schema version `3` with environment + hashed account binding in one write transaction. Existing schema `1` or `2` databases migrate atomically in a single `BEGIN IMMEDIATE` transaction via `oanda-listener migrate` (idempotent) or automatically on listener startup (`oanda-listener run`). Non-migrating tools (`status`, `check-stale`, and MCP listener tools) remain compatible with schema `2` databases without mutating them (since v3 only adds the listener-only `unprotected_alerts` table), while still refusing schema `1` and unknown versions. A lock file beside the canonicalized database path allows one listener per database.

Event kinds for filters: `fill`, `take_profit`, `stop_loss`, `trailing_stop`, `market`, `limit`, `stop_entry`, `market_if_touched`, `margin_closeout`, `fill_other`, `cancel`, `exit_changed`, `margin_call`, `price_alert`, `unprotected_trade`, `listener`.

### Price alerts and M1 sleep backfill

The listener streams `/v3/accounts/{id}/pricing/stream` only for instruments with an active alert, reconciling within about 2 seconds when alerts change. **Trigger rule:** `above` fires when **bid** ≥ price; `below` fires when **ask** ≤ price. Each alert fires once (`active → triggered`) and never after its `expires_at`.

- **M1 sleep / disconnect backfill:** on startup, reconnect, or an in-stream OANDA timestamp jump > 60s (such as macOS sleep/wake), `PriceAlertWatcher` fetches M1 bid/ask (`price=BA`) candles in 4,000-minute slices (using `count=5000` without `to` on the live-edge tail) capped by `OANDA_LISTENER_ALERT_BACKFILL_MAX_HOURS` (default `168` hours / 7 days). Backfill runs **before** `expire_alerts()` and **before** opening `/pricing/stream`, evaluates `bid.h` (`above`) and `ask.l` (`below`) chronologically (including forming M1 candles), respects `created_at` and `expires_at`, and marks caught-up alerts `[delayed]` with `delayed=1` and the M1 trigger candle timestamp. If backfill fails for an instrument, its `pricing_last_seen` watermark is not advanced, its alerts are protected from expiry, and `pricing_backfill_error` is raised until retry succeeds.
- Alerts are practice-only and match the listener's account binding. An alert with a `bot` routes only to that bot (and optional `chat_id`); otherwise it routes to subscriptions accepting `price_alert`. Expired alerts transition silently to `expired`.

### Health

`oanda-listener status` prints the same JSON as `listener_status`. `oanda-listener check-stale` is an Orca schedule `--precheck`: it **exits 0 only when a condition needs attention for the first time in its outage** (and exits 1 when `ok` or already reported). Each condition claims its own once-per-outage key atomically and re-arms once cleared:

- no OANDA heartbeat for > 2 minutes while OANDA's FX session is open (Sun 17:05 – Fri 16:59 New York time, excluding daily 16:59 – 17:05 break)
- an open transaction gap (`gap`)
- cursor stuck behind OANDA's `lastTransactionID` for over `OANDA_LISTENER_ATTENTION_MINUTES` (default 10) (`lag`)
- an undelivered outbox message older than that (`backlog`)
- active price alerts while FX market is open, with no pricing heartbeat for over `OANDA_LISTENER_ATTENTION_MINUTES` (`pricing`)
- M1 candle backfill failing (`pricing_backfill`)
- transaction replay failing for over `OANDA_LISTENER_ATTENTION_MINUTES` (`replay`)
- queued price alert messages dropped within the last 24h or while the alert outbox is saturated (`alert_drops`)

The precheck fails closed on a missing, corrupt, unreadable, unmigrated, or locked database (reporting exit 0 once per distinct error via `<db>.precheck-error`).

### Listener environment

| Variable | Default | Meaning |
| --- | --- | --- |
| `OANDA_LISTENER_DB` | `~/.local/share/oanda-mcp/listener.sqlite3` | Shared state for the listener and the MCP tools. |
| `ORCA_CLI_COMMAND` | `orca` | Absolute Orca CLI path. Under launchd use `/Applications/Orca.app/Contents/Resources/bin/orca`. |
| `OANDA_LISTENER_SENDER` | `oanda-listener` | `--from` label. Required outside an Orca terminal. |
| `OANDA_LISTENER_MESSAGE_TYPE` | `handoff` | `handoff` or `question`. `status` never wakes a bot. |
| `OANDA_LISTENER_MAX_OUTBOX` | `5000` | Transaction queue limit before backpressure (minimum 10). Must be ≥ subscription count. |
| `OANDA_LISTENER_MAX_ALERT_OUTBOX` | `200` | Independent price-alert queue cap (minimum 10). Oldest queued alerts evict on overflow. |
| `OANDA_LISTENER_ALERT_OUTBOX_TTL_HOURS` | empty (disabled) | Optional positive hours TTL for queued price alerts before eviction. |
| `OANDA_LISTENER_ALERT_BACKFILL_MAX_HOURS` | `168` | Maximum M1 candle lookback in hours (7 days) for alert sleep/disconnect backfill. |
| `OANDA_LISTENER_ATTENTION_MINUTES` | `10` | How long lag, backlog, pricing silence, or replay failure may last before `check-stale` reports it. |
| `OANDA_EVENTS_DEFAULT_BOT` / `OANDA_EVENTS_DEFAULT_CHAT` | `anda` / anda's chat | Seed for the default subscription (first run only). |

### Stable install

`deploy/install.sh <full-sha>` resolves the physical destination (symlinks followed) and installs only into `~/.local/share/oanda-mcp` or a directory inside it. It refuses a symlinked install tree or symlinked write targets, and `OANDA_MCP_INSTALL_DRY_RUN=1` validates without writing. It keeps uv/pip caches, config, and downloaded Pythons inside it, installs one pinned commit into `~/.local/share/oanda-mcp/releases/<sha>` with its own venv, copies `launch-listener`, `launch-mcp`, `check-stale`, and `skip-gap` into `~/.local/share/oanda-mcp/bin/`, and atomically switches `current` and `INSTALLED_COMMIT`. See `docs/DEPLOY.md` for install, v1→v2 upgrade, backup/rollback, and `guardrails.env` steps.

## Intent language

`direction`: buy/sell. `order_type`: market/limit/stop (default market). Every order requires at least one protective stop: fixed `stop_loss` and/or native `trailing_stop: {"distance_pips": "15"}` (validated against the instrument's `minimumTrailingStopDistance` and `maximumTrailingStopDistance`, serialized as `trailingStopLossOnFill`). Risk is modeled from whichever stop is nearer to entry. `take_profit` is optional. Market entry is executable ask/bid; omit `entry`. Pending orders require:

- `entry: {"kind":"absolute","price":"1.08000"}`, or
- `{ "kind": "previous_candle_low" | "previous_candle_high" | "last_completed_close" | "yesterday_high" | "yesterday_low", "granularity": "M15", "offset_pct": "0" }`.

Pending orders accept optional `expires_at` (timezone-aware ISO timestamp) **or** `expires_in_seconds` (positive integer seconds, resolved to a fresh GTD timestamp on each `prepare_order` call; omitted uses `DEFAULT_ORDER_EXPIRY`).

Granularities: M1, M2, M4, M5, M10, M15, M30, H1, H2, H3, H4, H6, H8, H12, D, W, M. References use only completed bars in the chosen timeframe. Yesterday means **last completed OANDA daily trading session**, including weekend/holiday behavior, not the UTC calendar date; OANDA's default daily session alignment applies. `offset_pct` multiplies the reference by `(1 + pct/100)`. Reference provenance includes candle timestamp. Prices round half-up to display precision.

Exits use `{"kind":"absolute","price":"..."}`, `{"kind":"distance","value":"..."}` (**raw price units/points, not pips**), or `{"kind":"risk_reward","ratio":"3"}`. TP ratio multiplies stop distance; SL ratio divides TP distance. Both exits cannot be ratios. All exits must be positive and on the correct side after rounding.

Size:

- `{"kind":"units","units":"1000"}`; omitted size uses `DEFAULT_UNITS`.
- `{"kind":"risk","risk_amount":"100","currency":"USD"}`; amount omitted uses `DEFAULT_RISK_PER_TRADE`. Currency, if supplied, must equal account currency.
- `{"kind":"percent_nav","percent":"1"}` risks 1% of current NAV to the stop, **not** 1% notional exposure.

Risk sizing divides the budget by modeled stop loss per unit and rounds down to instrument trade-units precision. The per-unit model uses `abs(adverse_entry - stop) * homeConversions.accountLoss`. The adverse entry is the fixed bound for markets and bounded STOP replacements, or the designated entry price for other pending orders. The preview reports both reference-entry risk, modeled adverse-entry risk, and `modeled_risk_pct_nav`. Notional uses the higher of the reference entry and bound, converted with `positionValue`. Margin uses the instrument rate as a floor and accepts a valid account override above it. A market stop must also be beyond the exit-side quote. Limit buys require entry ≤ ask and limit sells require entry ≥ bid. STOP buys require entry ≥ ask and STOP sells require entry ≤ bid.

### Practice tool calls

With `OANDA_ENV=practice` and `OANDA_TRADING_DISABLED=1`, call `get_price` with `{"instrument":"EUR_USD"}`. Call `prepare_order` with the following arguments to preview a one-unit market order without writing to the broker.

~~~json
{
  "intent": {
    "instrument": "EUR_USD",
    "direction": "buy",
    "order_type": "market",
    "stop_loss": {"kind": "distance", "value": "0.00200"},
    "size": {"kind": "units", "units": "1"}
  }
}
~~~

For an intentional practice order, enable practice writes with `OANDA_TRADING_DISABLED=0`, start the server, and prepare again. Show the exact `order_request`, position effect, risk and expiry to the user. After explicit approval, separately call `place_order` with `{"confirmation_token":"<token returned by prepare_order>"}`.

### Worked example 1

“Buy SPX at the previous 15-minute low with a 20-point TP and 10-point SL.”

1. Call `get_instruments`/`get_price` to confirm `SPX` maps to your available `SPX500_USD` CFD. The prior low may be below current ask, so choose a buy **limit**, not a market order.
2. Call `prepare_order`:

```json
{
  "intent": {
    "instrument": "SPX",
    "direction": "buy",
    "order_type": "limit",
    "entry": {"kind": "previous_candle_low", "granularity": "M15"},
    "take_profit": {"kind": "distance", "value": "20"},
    "stop_loss": {"kind": "distance", "value": "10"},
    "size": {"kind": "units", "units": "1"},
    "expires_in_seconds": 3600
  }
}
```

If the completed M15 low is 6000.14 and precision is 1, entry is 6000.1, TP 6020.1, SL 5990.1. On a USD account with 1 unit this previews $10 planned risk and R:R 2 (illustrative prices only). If the low is above ask, the limit is rejected; ask the user whether a stop was intended, never silently change the order type.

3. Display the preview, exact OANDA request and expiry. Ask “Place this 1-unit SPX500_USD limit with these exits?” After explicit approval only, call `place_order` with `{"confirmation_token":"<returned-token>"}`. Use the actual returned order ID, never invent one.

### Worked example 2

“Sell EUR/USD at yesterday's high, risking $100.”

A stop was not specified: **ask the user for the stop before preparing**. Suppose they choose a 0.0020 stop distance and a 3:1 TP. Set an explicit alias `"EUR/USD":"EUR_USD"` (as in `.env.example`), or use the real instrument name. For a USD account:

```json
{
  "intent": {
    "instrument": "EUR_USD",
    "direction": "sell",
    "order_type": "limit",
    "entry": {"kind": "yesterday_high"},
    "stop_loss": {"kind": "distance", "value": "0.0020"},
    "take_profit": {"kind": "risk_reward", "ratio": "3"},
    "size": {"kind": "risk", "risk_amount": "100", "currency": "USD"}
  }
}
```

At an illustrative last completed daily high of 1.10000: SL 1.10200, TP 1.09400, quantity 50,000 units, risk $100, R:R 3, subject to margin/exposure/guardrail limits. This sell limit needs entry ≥ current bid. Confirm the returned actual preview with the user, then submit its token. Do not silently convert a USD risk budget on a non-USD account; ask for an account-currency amount.

## Environment & guardrails

Credentials come **only** from environment variables; tokens are sent only as `Authorization: Bearer` headers and never logged/accepted as tool parameters. The server does not auto-load `.env`.

| Variable | Default | Meaning |
| --- | --- | --- |
| `OANDA_API_TOKEN` | empty | OANDA API token; required for broker calls, secret. |
| `OANDA_ACCOUNT_ID` | empty | Account ID; required for broker calls. |
| `OANDA_ENV` | `practice` | `practice` (`api-fxpractice.oanda.com`) or `live` (`api-fxtrade.oanda.com`). |
| `OANDA_ALLOW_LIVE` | `0` | Live **mutations** refuse without `1`. Not a recommendation to use live. |
| `OANDA_TRADING_DISABLED` | `0` | `1` blocks every broker mutation; reads/previews still work. Example file and `launch-mcp` safely default to `1`. |
| `DEFAULT_INSTRUMENT` | `EUR_USD` | Exact account-available instrument/alias. |
| `DEFAULT_GRANULARITY` | `M15` | Candle/reference default. |
| `DEFAULT_UNITS` | `1` | Size when omitted. |
| `DEFAULT_RISK_PER_TRADE` | `25` | Account-currency risk budget when risk sizing omits amount. |
| `MAX_RISK_PER_TRADE` | `100` | Maximum modeled loss in account currency. |
| `MAX_UNITS` | `100000` | Extra cap in addition to instrument limit. |
| `MAX_EXPOSURE` | `100000` | Proposed order notional + current filled `positionValue`, account currency. |
| `DEFAULT_ORDER_EXPIRY` | `3600` | Pending GTD duration, seconds; intent may supply `expires_at` or `expires_in_seconds`. |
| `STALE_DATA_SECONDS` | `30` | Older quotes reject preparation/placement; reads mark stale. |
| `PRICE_DRIFT_TOLERANCE_PCT` | `0.25` | Percentage (`0`–`10`) cap on spot movement between `prepare_order` and `place_order` for **MARKET** orders only (skipped on pending `LIMIT`/`STOP`/`MARKET_IF_TOUCHED` entries). Precedence: explicit `PRICE_DRIFT_TOLERANCE_PCT` > legacy `PRICE_DRIFT_TOLERANCE` (pips) > default `0.25%` (≈ 69 pts on `NAS100_USD`, 18 pts on `SPX500_USD`, 27.5 pips on `EUR_USD`). |
| `MARKET_PRICE_BOUND_PCT` | `0.10` | Percentage (`0`–`10`) cap for OANDA `MARKET` order `priceBound` slippage protection (conservatively rounded toward entry). Completely decoupled from `PRICE_DRIFT_TOLERANCE*` and `APPROVAL_MAX_DRIFT*`. |
| `PRICE_DRIFT_TOLERANCE` | unset | Legacy raw-pip fallback (`10^pipLocation`) for `MARKET` `place_order` drift only when `PRICE_DRIFT_TOLERANCE_PCT` is not explicitly set. Never affects `MARKET` `priceBound`. |
| `CONFIRMATION_TTL_SECONDS` | `300` | Single-use preview & mutation confirmation token TTL in seconds (`1`–`86400`; default 5 minutes). |
| `DUPLICATE_WINDOW_SECONDS` | `120` | Recent in-process logical-order reservation window. Unresolved outcomes have a separate process-lifetime reservation. |
| `INSTRUMENT_ALIASES` | SPX/EU/GU map | JSON map; supplying it replaces defaults, never fuzzy matches. |
| `ALLOWED_INSTRUMENTS` | unset (unrestricted) | Optional comma-separated list or JSON array of canonical OANDA instruments (e.g. `EUR_USD,GBP_USD,USD_JPY`). |
| `MAX_OPEN_POSITIONS` | unset (unrestricted) | Optional integer ≥ 1 capping distinct open instruments (scaling into an already-open instrument is still allowed). |
| `MAX_OPEN_POSITIONS_INCLUDE_PENDING` | `1` | When `1`, distinct instruments with pending entry orders (`LIMIT`/`STOP`/`MARKET_IF_TOUCHED`) also count toward `MAX_OPEN_POSITIONS`. |
| `MAX_DAILY_LOSS` | unset (unrestricted) | Optional positive amount in account currency. Computed from actual OANDA session transactions (`ORDER_FILL`, `DAILY_FINANCING`, `DIVIDEND_ADJUSTMENT`), never cumulative lifetime `account["pl"]`. Fails closed on broker error or transaction pagination truncation. |
| `DAILY_LOSS_RESET_TZ` | `America/New_York` | IANA timezone for FX trading-day rollover used by `MAX_DAILY_LOSS` and `get_daily_summary`. |
| `DAILY_LOSS_RESET_HOUR` | `17` | Hour (0–23) in `DAILY_LOSS_RESET_TZ` when the trading day rolls over (`17` = 5pm NY FX close). |
| `DAILY_LOSS_MODE` | `realized_plus_unrealized_drawdown` | How daily loss is calculated: `realized`, `realized_plus_unrealized_drawdown` (ignores unrealized profit), or `net_daily` (realized + unrealized). |
| `DAILY_LOSS_INCLUDE_PROSPECTIVE` | `0` | When `1`, rejects orders if `daily_loss + modeled_stop_risk > MAX_DAILY_LOSS`. |
| `APPROVAL_MAX_DRIFT_PCT` | `0.30` | Default maximum percentage drift (`0`–`10`) allowed between `reference_price` and current quote on `prepare_order` re-prepare. Precedence: tool arg (`max_drift_pct` / `max_drift_pips`) > explicit `APPROVAL_MAX_DRIFT_PCT` > legacy `APPROVAL_MAX_DRIFT_PIPS` > default `0.30%`. |
| `APPROVAL_MAX_DRIFT_PIPS` | unset | Legacy raw-pip fallback for `prepare_order(reference_price=...)` used only when neither a tool drift arg nor explicit `APPROVAL_MAX_DRIFT_PCT` is set. |
| `MAX_TOTAL_OPEN_RISK` | unset (disabled) | Optional cap in account currency across all open trades (to nearest stop/trailing trigger) + pending entry orders + new order. Any unprotected open trade/pending entry counts as unlimited risk and blocks new entries while set. |
| `MAX_TOTAL_OPEN_RISK_PCT_NAV` | unset (disabled) | Optional cap as percentage of current NAV (0–100]. Combined with `MAX_TOTAL_OPEN_RISK` using the tighter effective cap. |
| `OANDA_AUTONOMY` | `off` | Approval level: `off` (default; v2 behavior) or `protective` (allows provably protective `modify_position`, `close_position`, and entry-only `cancel_order` without a confirmation token when a non-empty `reason` is supplied). Invalid values fail closed. |
| `OANDA_BOT_NAME` | unset (`unknown`) | Bot identity pinned by a per-bot launcher; takes precedence over tool `bot` arguments across client extensions and the action journal. |
| `OANDA_ACTION_JOURNAL_PATH` | `~/.local/share/oanda-mcp/action-journal.jsonl` | Path to the `0600` append-only JSONL journal of autonomous protective actions (also respects `OANDA_DATA_DIR` / `OANDA_MCP_HOME`). |

Guardrails are enforced on `prepare_order`, `place_order`, and `modify_order`. Pure-reducing market orders (`estimated_units_opened == 0`) bypass entry guardrails so reducing risk is never blocked.

Configuration is loaded once on startup; restart to change it. The kill-switch environment is also checked at each mutation in-process. Changing a parent shell's environment does not modify an already-running child: **stop/restart the server to apply shell env changes**.

## Safety and limitations

- `prepare_order` never hits an order-writing endpoint. Its payload is deep-copied; tokens are random, short-lived and bound to exact payloads. Valid placement attempts consume tokens even if revalidation fails. Expired, unknown and reused tokens fail.
- Placement re-fetches price, account, pending orders, current exposure, and daily P&L (when `MAX_DAILY_LOSS` is set). The preview estimates with `positionFill=DEFAULT` using the account's hedging mode and existing position. On non-hedging accounts it can reduce opposite exposure before opening new trades. On hedging accounts it opens or extends exposure. Attached exits apply only to newly opened trades. Changed exposure or mode requires a new preview and approval. Exposure can still change after the final read, especially before a pending order fills.
- Only GETs retry transient failures, up to three attempts. For an unknown outcome, partial fill or mixed close, reconcile the broker's transaction history, pending orders and open positions using the returned IDs before starting a fresh mutation. A process-lifetime guard blocks repeats within the affected scope. Entry and replacement share an instrument scope, close uses instrument, cancel uses order ID, and protective edit uses trade ID. After manual reconciliation, restart the server to clear the guard and prepare again.
- A full order or closeout fill requires broker transaction and order IDs and matching signed units. For `ALL` closeouts, the request size for comparison comes from preflight. If OANDA rejects cancellation during replacement, the result includes the rejection transaction ID and guidance to inspect the original order.
- Existing matching pending entry orders reject duplicates beyond the recent window. Run one server process per account. Tokens, recent duplicates, `approval_item_id` dedup, and unresolved reservations reside in process memory. They survive reconnect only if the same server process stays running. A restarted stdio process loses in-process memory; broker orders, positions, and Orca Item states persist.
- Exposure/margin checks include filled account exposure but **do not reserve potential exposure across multiple different pending orders or unconfirmed previews**. Broker checks remain authoritative; do not treat this as an account-wide portfolio risk system.
- Market `priceBound` limits adverse entry fills and can cause broker cancellation. An unbounded pending STOP can gap beyond the modeled entry. Stop-loss execution, future conversion, short-side price improvement and changing margin can exceed modeled amounts. The risk model excludes fees and financing. LIMIT/STOP amendments preserve applicable bounds, fill policy and time-in-force. Protective price edits preserve supported expiry and reject custom triggers or unsupported guaranteed and trailing replacements. Cancel-all includes protective orders and can leave positions unprotected. The client must explicitly warn and obtain approval.
- Position exit updates and cancel-all can apply some broker requests before a later one fails. A failure identifies processed IDs. Cancel-all aborts before sending any cancellation if a selected order has an unresolved reservation. Closing uses current position units fetched just before the request, which another client can still change. Closes and cancels remain subject to kill/live gates and user approval.
- Read-only references use completed candles, not future data; prior daily session may be Friday on Monday. No calendar/news/strategy logic is implemented.

## Tests

```bash
uv pip install -e '.[dev]'
env -u OANDA_API_TOKEN -u OANDA_ACCOUNT_ID .venv/bin/pytest -q
.venv/bin/ruff check src tests
/bin/sh -n deploy/bin/launch-mcp deploy/bin/launch-listener deploy/bin/check-stale deploy/bin/skip-gap deploy/install.sh
```

Offline tests use respx and deny unmocked HTTP, never touch `~/.local/share` (each test gets its own `OANDA_LISTENER_DB` and `OANDA_ACTION_JOURNAL_PATH`), and never run the real Orca CLI. A real MCP SDK subprocess test starts `python -m oanda_mcp.server` and discovers all 24 tools over stdio without credentials. The opt-in practice integration is read-only. It requires practice credentials and `RUN_PRACTICE_TESTS=1`.

```bash
OANDA_ENV=practice RUN_PRACTICE_TESTS=1 .venv/bin/pytest -q tests/test_integration_practice.py
```

The listener's opt-in practice check reads the real transaction stream for about 30 seconds and makes one `sinceid` call. It reads credentials from the environment or `~/.config/oanda-mcp/practice.env`, and never prints the token:

```bash
RUN_PRACTICE_LISTENER_TEST=1 .venv/bin/pytest -q -s tests/test_integration_practice_listener.py
```

No live-account testing is permitted. Passing mocks do not establish broker/account eligibility or production safety.

## Source layout

```text
src/oanda_mcp/
  config.py models.py client.py instruments.py
  pricing.py sizing.py safety.py pnl.py orders.py outcomes.py service.py
  server.py logging_utils.py __init__.py history.py
  realtime/ config.py store.py events.py streaming.py listener.py
            delivery.py alerts.py health.py cli.py
deploy/ install.sh bin/{launch-listener,launch-mcp,check-stale,skip-gap}
        launchd/com.orca.oanda-listener.plist.template
docs/   DEPLOY.md BOT_WORKFLOW.md
tests/
  conftest.py test_client.py test_pricing.py test_sizing.py test_orders.py
  test_guardrails.py test_one_tap_approval.py test_summary.py
  test_server_tools.py test_mutations.py test_safety_edges.py
  test_review_regressions.py test_review_findings.py
  test_review_findings_2.py test_review_findings_3.py
  test_integration_practice.py test_history.py test_deploy.py
  test_realtime_{events,store_delivery,listener,alerts,health,tools}.py
  test_realtime_{alert_backfill,margin_calls,skip_gap,v2_schema_priority}.py
  test_integration_practice_listener.py realtime_helpers.py
```

API references: [OANDA v20](https://developer.oanda.com/rest-live-v20/introduction/), [Python MCP SDK](https://github.com/modelcontextprotocol/python-sdk).
