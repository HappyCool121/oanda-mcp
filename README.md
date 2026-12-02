# OANDA execution MCP (v1)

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

Use an absolute path to this checkout's virtualenv. Export credentials to the process launching the client or configure them in the client's private environment. GUI apps may omit shell exports. Keep the local `.env` private and ignored by Git. Keep credential values out of tracked config, tool arguments and chat.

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

## Twelve tools

| Tool | Arguments / behavior |
| --- | --- |
| `get_price` | Optional `instrument`; bid, ask, mid, spread, time, age, `stale`, tradeable. |
| `get_candles` | `query`: instrument, granularity, `count` **or** timezone-aware `from` + `to`, `price` M/B/A. Completed only by default. `include_incomplete=true` explicitly returns flagged forming bars; helpers still use completed bars only. |
| `get_instruments` | Optional instrument; display name, pip location/precision, margin, units precision/min/max. Catalog cached for 5 minutes. |
| `get_account` | Balance, NAV, realized/unrealized P&L, margin, trade/position/order counts, currency. |
| `get_orders` | Pending orders, optional instrument, normalized side/prices/bounds/exits/IDs. |
| `get_positions` | Open positions, optional instrument, long/short units, average prices, P&L, trade IDs. |
| `prepare_order` | `intent` described below; read-only preview JSON and Markdown table, exact `order_request`, token, expiry. **Never POSTs.** |
| `place_order` | Required `confirmation_token`; revalidates and submits the unchanged prepared payload once. Returns broker status and real IDs. |
| `modify_order` | `order_id`, optional `entry_price`, `take_profit`, `stop_loss`, timezone-aware `expires_at`; at least one. Pending entry LIMIT/STOP with safety revalidation. Returns the original and replacement IDs and the broker outcome. |
| `cancel_order` | Exactly one `order_id` **or** `all_orders=true`. An optional instrument filters the explicit all case. |
| `modify_position` | Instrument, absolute `stop_loss` and/or `take_profit`, optional long/short `side`. Validates all selected trades then PUTs `/trades/{id}/orders`; profitable trailing protective price updates are allowed. |
| `close_position` | Instrument, `side` long/short/both, string `units` ALL, explicit number, or `50%`. Both sides requires ALL. Fractions floor to instrument units precision. Reports each requested side's outcome. |

Numbers are returned as decimal strings to avoid binary floating-point surprises. Errors are MCP tool errors; never interpret an error or an unknown transport outcome as a fill.

### Intent language

`direction`: buy/sell. `order_type`: market/limit/stop (default market). A mandatory `stop_loss` makes risk measurable; `take_profit` is optional. Market entry is executable ask/bid; omit `entry`. Pending orders require:

- `entry: {"kind":"absolute","price":"1.08000"}`, or
- `{ "kind": "previous_candle_low" | "previous_candle_high" | "last_completed_close" | "yesterday_high" | "yesterday_low", "granularity": "M15", "offset_pct": "0" }`.

Granularities: M1, M2, M4, M5, M10, M15, M30, H1, H2, H3, H4, H6, H8, H12, D, W, M. References use only completed bars in the chosen timeframe. Yesterday means **last completed OANDA daily trading session**, including weekend/holiday behavior, not the UTC calendar date; OANDA's default daily session alignment applies. `offset_pct` multiplies the reference by `(1 + pct/100)`. Reference provenance includes candle timestamp. Prices round half-up to display precision.

Exits use `{"kind":"absolute","price":"..."}`, `{"kind":"distance","value":"..."}` (**raw price units/points, not pips**), or `{"kind":"risk_reward","ratio":"3"}`. TP ratio multiplies stop distance; SL ratio divides TP distance. Both exits cannot be ratios. All exits must be positive and on the correct side after rounding.

Size:

- `{"kind":"units","units":"1000"}`; omitted size uses `DEFAULT_UNITS`.
- `{"kind":"risk","risk_amount":"100","currency":"USD"}`; amount omitted uses `DEFAULT_RISK_PER_TRADE`. Currency, if supplied, must equal account currency.
- `{"kind":"percent_nav","percent":"1"}` risks 1% of current NAV to the stop, **not** 1% notional exposure.

Risk sizing divides the budget by modeled stop loss per unit and rounds down to instrument trade-units precision. The per-unit model uses `abs(adverse_entry - stop) * homeConversions.accountLoss`. The adverse entry is the fixed bound for markets and bounded STOP replacements, or the designated entry price for other pending orders. The preview reports both reference-entry risk and modeled adverse-entry risk. Notional uses the higher of the reference entry and bound, converted with `positionValue`. Margin uses the instrument rate as a floor and accepts a valid account override above it. A market stop must also be beyond the exit-side quote. Limit buys require entry ≤ ask and limit sells require entry ≥ bid. STOP buys require entry ≥ ask and STOP sells require entry ≤ bid.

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
    "size": {"kind": "units", "units": "1"}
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

At an illustrative last completed daily high of 1.10000: SL 1.10200, TP 1.09400, quantity 50,000 units, risk $100, R:R 3, subject to margin/exposure limits. This sell limit needs entry ≥ current bid. Confirm the returned actual preview with the user, then submit its token. Do not silently convert a USD risk budget on a non-USD account; ask for an account-currency amount.

## Environment

Credentials come **only** from environment variables; tokens are sent only as `Authorization: Bearer` headers and never logged/accepted as tool parameters. The server does not auto-load `.env`.

| Variable | Default | Meaning |
| --- | --- | --- |
| `OANDA_API_TOKEN` | empty | OANDA API token; required for broker calls, secret. |
| `OANDA_ACCOUNT_ID` | empty | Account ID; required for broker calls. |
| `OANDA_ENV` | practice | practice (`api-fxpractice.oanda.com`) or live (`api-fxtrade.oanda.com`). |
| `OANDA_ALLOW_LIVE` | 0 | Live **mutations** refuse without 1. Not a recommendation to use live. |
| `OANDA_TRADING_DISABLED` | 0 | 1 blocks every broker mutation; reads/previews still work. Example file safely sets 1. |
| `DEFAULT_INSTRUMENT` | EUR_USD | Exact account-available instrument/alias. |
| `DEFAULT_GRANULARITY` | M15 | Candle/reference default. |
| `DEFAULT_UNITS` | 1 | Size when omitted. |
| `DEFAULT_RISK_PER_TRADE` | 25 | Account-currency risk budget when risk sizing omits amount. |
| `MAX_RISK_PER_TRADE` | 100 | Maximum modeled loss in account currency. |
| `MAX_UNITS` | 100000 | Extra cap in addition to instrument limit. |
| `MAX_EXPOSURE` | 100000 | Proposed order notional + current filled `positionValue`, account currency. |
| `DEFAULT_ORDER_EXPIRY` | 3600 | Pending GTD duration, seconds; intent may supply `expires_at`. |
| `STALE_DATA_SECONDS` | 30 | Older quotes reject preparation/placement; reads mark stale. |
| `PRICE_DRIFT_TOLERANCE` | 3 | **Instrument pips**, `10^pipLocation`, not raw price units. Market payload includes a fixed `priceBound`. |
| `CONFIRMATION_TTL_SECONDS` | 120 | Single-use preview TTL. |
| `DUPLICATE_WINDOW_SECONDS` | 120 | Recent in-process logical-order reservation window. Unresolved outcomes have a separate process-lifetime reservation. |
| `INSTRUMENT_ALIASES` | SPX/EU/GU map | JSON map; supplying it replaces defaults, never fuzzy matches. |

Configuration is loaded once on startup; restart to change it. The kill-switch environment is also checked at each mutation in-process. Changing a parent shell's environment does not modify an already-running child: **stop/restart the server to apply shell env changes**.

## Safety and limitations

- `prepare_order` never hits an order-writing endpoint. Its payload is deep-copied; tokens are random, short-lived and bound to exact payloads. Valid placement attempts consume tokens even if revalidation fails. Expired, unknown and reused tokens fail.
- Placement re-fetches price, account, pending orders and current exposure. The preview estimates with `positionFill=DEFAULT` using the account's hedging mode and existing position. On non-hedging accounts it can reduce opposite exposure before opening new trades. On hedging accounts it opens or extends exposure. Attached exits apply only to newly opened trades. Changed exposure or mode requires a new preview and approval. Exposure can still change after the final read, especially before a pending order fills.
- Only GETs retry transient failures, up to three attempts. For an unknown outcome, partial fill or mixed close, reconcile the broker's transaction history, pending orders and open positions using the returned IDs before starting a fresh mutation. A process-lifetime guard blocks repeats within the affected scope. Entry and replacement share an instrument scope, close uses instrument, cancel uses order ID, and protective edit uses trade ID. After manual reconciliation, restart the server to clear the guard and prepare again.
- A full order or closeout fill requires broker transaction and order IDs and matching signed units. For `ALL` closeouts, the request size for comparison comes from preflight. If OANDA rejects cancellation during replacement, the result includes the rejection transaction ID and guidance to inspect the original order.
- Existing matching pending entry orders reject duplicates beyond the recent window. Run one server process per account. Tokens, recent duplicates and unresolved reservations reside in process memory. They survive reconnect only if the same server process stays running. A restarted stdio process loses all three. Broker orders and positions persist on the broker. v1 has no durable cross-process idempotency.
- Exposure/margin checks include filled account exposure but **do not reserve potential exposure across multiple different pending orders or unconfirmed previews**. Broker checks remain authoritative; do not treat this as an account-wide portfolio risk system.
- Market `priceBound` limits adverse entry fills and can cause broker cancellation. An unbounded pending STOP can gap beyond the modeled entry. Stop-loss execution, future conversion, short-side price improvement and changing margin can exceed modeled amounts. The risk model excludes fees and financing. LIMIT/STOP amendments preserve applicable bounds, fill policy and time-in-force. Protective price edits preserve supported expiry and reject custom triggers or unsupported guaranteed and trailing replacements. Cancel-all includes protective orders and can leave positions unprotected. The client must explicitly warn and obtain approval.
- Position exit updates and cancel-all can apply some broker requests before a later one fails. A failure identifies processed IDs. Cancel-all aborts before sending any cancellation if a selected order has an unresolved reservation. Closing uses current position units fetched just before the request, which another client can still change. Closes and cancels remain subject to kill/live gates and user approval.
- Read-only references use completed candles, not future data; prior daily session may be Friday on Monday. No calendar/news/strategy logic is implemented.

## Tests

```bash
uv pip install -e '.[dev]'
env -u OANDA_API_TOKEN -u OANDA_ACCOUNT_ID .venv/bin/pytest -q
.venv/bin/ruff check src tests
```

Offline tests use respx and deny unmocked HTTP. A real MCP SDK subprocess test starts `python -m oanda_mcp.server` and discovers all twelve tools over stdio without credentials. The opt-in practice integration is read-only. It requires practice credentials and `RUN_PRACTICE_TESTS=1`.

```bash
OANDA_ENV=practice RUN_PRACTICE_TESTS=1 .venv/bin/pytest -q tests/test_integration_practice.py
```

No live-account testing is permitted. Passing mocks do not establish broker/account eligibility or production safety.

## Source layout

```text
src/oanda_mcp/
  config.py models.py client.py instruments.py
  pricing.py sizing.py safety.py orders.py outcomes.py service.py
  server.py logging_utils.py __init__.py
tests/
  conftest.py test_client.py test_pricing.py test_sizing.py test_orders.py
  test_server_tools.py test_mutations.py test_safety_edges.py test_review_regressions.py
  test_integration_practice.py
```

API references: [OANDA v20](https://developer.oanda.com/rest-live-v20/introduction/), [Python MCP SDK](https://github.com/modelcontextprotocol/python-sdk).
