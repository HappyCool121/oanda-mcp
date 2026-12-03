# Universal Orca Bot Workflows (OANDA MCP v2)

Standard operating recipes for any Orca bot (`Gemma`, `anda`, `onda`, `narwy`, and future bots) using OANDA MCP v2 on **practice accounts only**.

## Core safety rules

- **Never submit without explicit owner approval.** `prepare_order` is read-only and never POSTs; `place_order`, `modify_order`, `cancel_order`, `modify_position`, and `close_position` all require explicit owner confirmation first.
- **Never leak secrets or private IDs.** Never write API tokens or `accountID` into Orca Items, chat summaries, logs, or tool arguments.
- **Prefer relative exits on market orders** (`distance` or `risk_reward`) unless the owner specified fixed prices, so re-preparing after a delayed Approve tap keeps the intended stop distance and R:R cleanly.
- **Prefer `expires_in_seconds` on pending orders** (`limit`/`stop`) instead of a fixed `expires_at`, so a delayed Approve tap generates a fresh GTD expiry on re-prepare.
- **Never auto-trade on `oanda-listener` notifications.** Listener messages are at-least-once informational handoffs (`event-id: ...`).

---

## 1. One-tap trade approval via Orca Items

### Step 1 — Prepare a read-only preview

Call `prepare_order` with the typed `OrderIntent`:

```json
{
  "intent": {
    "instrument": "EUR_USD",
    "direction": "buy",
    "order_type": "market",
    "stop_loss": {"kind": "distance", "value": "0.00200"},
    "take_profit": {"kind": "risk_reward", "ratio": "2"},
    "size": {"kind": "risk", "risk_amount": "25"}
  }
}
```

From the tool result, retain:

- `preview_table` (human-readable Markdown table)
- `canonical_intent` (resolved instrument name + preserved relative exits / `expires_in_seconds`)
- `approval_context.reference_price`
- `approval_context.default_max_drift_pct` (and instrument-scaled `approval_context.default_max_drift_pips`)
- `approval_context.repricing_mode` (`relative_exits`, `fixed_exits`, or `mixed`)

> Do **not** rely on the initial `confirmation_token` surviving an arbitrarily long wait — single-use tokens expire (default 300s / 5 minutes) and market tokens stay bound to the prepared `priceBound`. Instead, store `canonical_intent`, `reference_price`, and `default_max_drift_pct` (or `default_max_drift_pips` in legacy pip mode) on the Orca Item and re-prepare live when the owner approves. For fixed-price pending `LIMIT`/`STOP` orders, `place_order` does not reject on spot drift (entry side crossing, expiry, margin, and guardrails remain enforced), and `reference_price` is optional on re-prepare unless you explicitly want a spot-drift guard.

### Step 2 — Create the Orca Item and ask for one-tap approval

Create the Item with `preview_table` plus a fenced `json` approval payload (`--description-file -` avoids shell escaping):

```sh
ITEM_JSON=$(orca bot item add \
  --title "Trade approval: BUY EUR_USD (market, risk 25)" \
  --done-means "Owner approves and order is submitted, or owner rejects and item is canceled" \
  --description-file - \
  --json <<'EOF'
<paste preview_table here>

### Approval payload (do not edit)

```json
{
  "canonical_intent": {
    "instrument": "EUR_USD",
    "direction": "buy",
    "order_type": "market",
    "stop_loss": {"kind": "distance", "value": "0.00200"},
    "take_profit": {"kind": "risk_reward", "ratio": "2"},
    "size": {"kind": "risk", "risk_amount": "25"}
  },
  "reference_price": "1.10000",
  "default_max_drift_pct": "0.30"
}
```
EOF
)
```

Extract the item ID `<id>` from `ITEM_JSON`, then move it to `needs-you` with one-tap `Approve` and `Reject` options:

```sh
orca bot item set <id> \
  --status needs-you \
  --comment "Ready on practice account. Approve will re-check live price (max 0.30% drift) and guardrails, then submit." \
  --ask "Place this practice order?" \
  --option "Approve | Re-prepare live within drift cap and submit" \
  --option "Reject | Cancel trade proposal"
```

### Step 3 — Act on the owner's reply

#### If the owner chooses **Approve**

1. **Check item state first (idempotency):** run `orca bot item show <id>`. If the item is already `done` or `canceled`, stop immediately and do **not** submit a trade.
2. **Parse the fenced JSON block** from the item description (`canonical_intent`, `reference_price`, `default_max_drift_pct` or legacy `default_max_drift_pips`).
3. **Live re-prepare with drift check and item dedup:**
   ```json
   {
     "intent": "<canonical_intent>",
     "reference_price": "<reference_price>",
     "max_drift_pct": "<default_max_drift_pct>",
     "approval_item_id": "orca-item-<id>"
   }
   ```
   *(If the server is running in legacy pip mode where `default_max_drift_pct` is `null`, pass `"max_drift_pips": "<default_max_drift_pips>"` instead, or omit both to use the server default. For fixed-price `LIMIT`/`STOP` orders, you may omit `reference_price` if spot drift should not block a still-valid entry.)*
4. **Branch on the re-prepare result:**
   - **Success:** immediately call `place_order({"confirmation_token": "<new_token>"})`.
     - If `place_order` succeeds (`reconciliation_required: false`): close the item with `orca bot item done <id>` and record the broker status, order ID, trade ID(s), and fill/entry price.
     - If `place_order` returns an ambiguous/unknown outcome (`reconciliation_required: true` or transport error): **do not retry**. Inspect `get_orders`, `get_positions`, and `get_transactions`, comment the reconciliation findings on the item, and set `--status needs-you` if owner attention is needed.
   - **Failure (drift exceeded, guardrail breached, stale quote, insufficient margin, or duplicate `approval_item_id`):** **place nothing**. Comment the exact reason (and optionally a fresh preview) on the item, and re-ask the owner:
     ```sh
     orca bot item set <id> \
       --status needs-you \
       --comment "Order NOT placed: <exact prepare_order error>." \
       --ask "Refresh at current market price or cancel?" \
       --option "Re-quote | Prepare a fresh preview at live price" \
       --option "Reject | Cancel trade proposal"
     ```

#### If the owner chooses **Reject**

Place nothing and close the item:

```sh
orca bot item cancel <id> --reason "Rejected by owner"
```

---

## 2. Daily trading summary automation (Tue–Sat 06:30 SGT)

### Why Tue–Sat 06:30 SGT?

OANDA's FX trading day rolls over at **17:00 `America/New_York`** (05:00 SGT during EDT / 06:00 SGT during EST). Scheduling at **06:30 `Asia/Singapore` on Tuesday through Saturday** runs 0.5–1.5 hours after each Monday–Friday New York close — always inside `get_daily_summary`'s 3-hour post-rollover window. Calling `get_daily_summary()` with no arguments therefore automatically summarizes the just-completed 24-hour FX session (`window.kind == "completed_session"`).

### Create the Orca automation

Replace `<bot-name>` (and optional `--runs-in chat:<chat-id>`) with the target bot:

```sh
orca automations create \
  --name "OANDA daily trading summary" \
  --bot <bot-name> \
  --trigger "30 6 * * 2-6" \
  --timezone Asia/Singapore \
  --prompt "Run get_daily_summary() (read-only, default window) and post a concise daily practice-account recap for the owner: session window (start/end), net realized P&L (trading P&L, financing, commissions/fees), fill counts and win/loss closes, open positions with unrealized P&L, pending orders, and guardrail headroom (daily loss used/remaining, open position count). If truncated is true, explicitly note that transaction history exceeded the summary page limit. Never place trades or print account IDs or tokens."
```

### Checking a custom window on demand

Pass explicit ISO timestamps whenever the owner asks for a specific period (for example, a weekly review or an intra-session check):

```json
{
  "start": "2026-12-01T22:00:00Z",
  "end": "2026-12-02T22:00:00Z"
}
```

`get_daily_summary` always omits `accountID` from its returned `account` snapshot and never touches any broker write endpoint.
