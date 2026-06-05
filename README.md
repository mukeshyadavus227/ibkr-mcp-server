# IBKR_MCP (read-only)

A **read-only** Model Context Protocol (MCP) server for Interactive Brokers.
It exposes account, portfolio, orders/executions, market data, **option chains,
Greeks and implied volatility (IV)**, historical data, news, fundamentals,
scanners and Flex statements to Claude / Codex / any MCP client.

It is purpose-built to attach to an **already-running** IB Gateway — specifically
the `gnzsnz/ib-gateway` container used by Sierra Chart (`ibkr-sierra`) — and pull
data **without impacting** that gateway or Sierra Chart.

> Read-only by construction: this server ships **no** order/trade tools. The
> mutating tools and the underlying write methods have been removed, not merely
> flag-gated. A guard test (`tests/test_readonly_surface.py`) fails the build if
> any write capability is ever reintroduced.

## Why this is safe to run next to Sierra Chart

- **TWS socket API, not a second login.** It connects to your existing gateway as
  just another API client. IBKR allows multiple API clients on one gateway as long
  as each uses a **distinct `clientId`** — unlike a second *gateway login*, which
  would bump Sierra's session.
- **Unique clientId.** Defaults to `119` (read-only MCP range). Set
  `IBKR_CLIENT_ID` to anything that does **not** collide with Sierra Chart's id.
- **Reuses your existing market-data subscriptions** (no second username, no extra
  market-data fee).
- **Snapshot market data** (not persistent streaming) to minimize contention for
  the account's shared market-data lines.
- **It does not modify the `ibkr-sierra` stack** and never toggles the gateway's
  global "Read-Only API" setting (that would affect Sierra). Read-only is enforced
  in this application only.

## Architecture

```
Sierra Chart ──┐                      ┌─ clientId = (Sierra's)
               ├─► ibgw-sierra (IB Gateway, gnzsnz/ib-gateway)
IBKR_MCP ──────┘                      └─ clientId = 119 (this server, read-only)
        TWS socket API: live 4001->socat 4003, paper 4002->socat 4004
```

Stack: Python 3.12 · `ib_async` · `FastMCP` (HTTP transport) · FastAPI/uvicorn.

## Deploy alongside `ibkr-sierra` (recommended)

The compose file joins the gateway's existing docker network and reaches it by
container name, so **no new host ports** are exposed and the `ibkr-sierra` stack is
untouched.

1. Confirm the gateway's network name (the ibkr-sierra project default):
   ```bash
   docker network ls | grep ibkr-sierra      # expect: ibkr-sierra_default
   ```
   If yours differs, set `name:` under `networks.ibkr-sierra-net` in
   `docker-compose.yml` accordingly.

2. Pick a `clientId` that does not collide with Sierra Chart, then start it:
   ```bash
   cp .env.example .env       # edit IBKR_CLIENT_ID / IBKR_PORT as needed
   docker compose up -d --build
   ```

3. Health check:
   ```bash
   curl http://127.0.0.1:8000/health      # {"status":"ok","ibkrTimeoutSeconds":15}
   ```

### Live vs paper (auto-detected)

Leave `IBKR_PORT` empty and the server probes `IBKR_PORT_CANDIDATES`
(default `4003,4004`) and uses the first reachable one — live (`4003`) before paper
(`4004`). The `gnzsnz/ib-gateway` image only opens the socat port matching its
`TRADING_MODE`, so the reachable port identifies the mode. Set `IBKR_PORT`
explicitly to skip probing.

### Alternative deployments

- **On the host (not in Docker):** the gateway ports are published to the host as
  `127.0.0.1:4011` (live) / `127.0.0.1:4012` (paper). Run the server on the host
  with `IBKR_HOST=127.0.0.1 IBKR_PORT_CANDIDATES=4011,4012`.
- **`network_mode: host`** (Linux) also reaches `127.0.0.1:4011/4012`.
- `host.docker.internal` will **not** work from a separate container because the
  gateway binds its host ports to loopback only — use the shared-network approach.

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `IBKR_HOST` | `ibgw-sierra` | Gateway host (container name on the shared network). |
| `IBKR_PORT` | _(empty → auto)_ | Force a port; empty triggers auto-detect. |
| `IBKR_PORT_CANDIDATES` | `4003,4004` | Auto-detect order (live, then paper). |
| `IBKR_CLIENT_ID` | `119` | Unique clientId; must differ from Sierra's. |
| `IBKR_ACCOUNT` | _(auto)_ | Default account id; resolved from gateway if blank. |
| `IBKR_TIMEOUT_SECONDS` | `15` | Connect/request timeout. |
| `IBKR_FLEX_TOKEN` / `IBKR_FLEX_QUERY_ID` | _(empty)_ | Optional Flex reporting. |
| `MCP_PORT` / `MCP_BIND_HOST` | `8000` / `0.0.0.0` | MCP HTTP server. |

See [CLIENT_ID_POLICY.md](CLIENT_ID_POLICY.md) for clientId allocation.

## Tools (read-only)

Account & portfolio: `ibkr_get_portfolio`, `ibkr_get_account_summary`,
`ibkr_get_account_values`, `ibkr_get_open_orders`, `ibkr_get_executions`,
`ibkr_get_transactions`.

Reference & market data: `ibkr_search_symbols`, `ibkr_get_contract_details`,
`ibkr_get_market_data_snapshot` (**option Greeks + IV**), `ibkr_get_option_chain`
(expirations/strikes), `ibkr_get_market_depth_snapshot`, `ibkr_get_historical_bars`,
`ibkr_get_historical_ticks`, `ibkr_get_head_timestamp`, `ibkr_debug_market_data_snapshot`.

News / fundamentals / scanners: `ibkr_get_news_providers`, `ibkr_get_historical_news`,
`ibkr_get_news_article`, `ibkr_get_fundamental_data`, `ibkr_get_scanner_params`,
`ibkr_run_scanner`.

Flex statements: `ibkr_get_flex_statement`, `ibkr_get_cash_activity`,
`ibkr_get_statement_summary`, `ibkr_get_dividends`, `ibkr_get_trade_confirmations`,
`ibkr_get_statement_topics`.

### Options chain + Greeks + IV

`ibkr_get_option_chain` returns expirations/strikes for an underlying; then call
`ibkr_get_market_data_snapshot` on a specific option contract to get delta/gamma/
theta/vega and implied volatility (from `ib_async` model greeks). Request specific
expirations/strikes rather than an entire chain at once to limit market-data-line
contention with Sierra. Without a live options market-data subscription, the server
falls back to delayed data (type 3).

Example:
```bash
curl -s -X POST http://127.0.0.1:8000/mcp \
  -H 'Accept: application/json' -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call",
       "params":{"name":"ibkr_get_option_chain","arguments":{"symbol":"SPY"}}}'
```

## Register with an MCP client

```bash
# Codex
codex mcp add ibkr-readonly --transport http --url http://127.0.0.1:8000/mcp
```
For Claude clients, add an HTTP MCP server pointing at `http://127.0.0.1:8000/mcp`.

## Tests

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -e '.[test]'
.venv/bin/python -m pytest -q
```
`tests/test_readonly_surface.py` asserts no write tools/methods exist.

## Credits

Derived from the open-source `ibkr-mcp-server` (TWS-socket / `ib_async` / FastMCP),
stripped to a read-only surface and adapted to attach to an existing
`gnzsnz/ib-gateway` instance.
