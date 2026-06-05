# IBKR Client ID Policy (read-only server)

Every TWS API connection to a gateway must use a **unique `clientId`**. This
server shares the `ibkr-sierra` gateway with Sierra Chart, so its id must never
collide with Sierra's.

## Rules

- Concurrent IBKR API clients must never share a `clientId`.
- This server's id (`IBKR_CLIENT_ID`) must differ from Sierra Chart's id.
- Live and paper deployments use separate ids.
- Each running instance gets its own fixed id.

## Recommended allocation

- Application clients (Sierra Chart, etc.): `10-49`
- **Read-only MCP instances (this server): `100-119`**
- Paper application clients: `210-249`
- Paper read-only MCP instances: `300-319`

## This server

- Default: `IBKR_CLIENT_ID=119`.
- Find Sierra Chart's id in its IB/Teton data-source settings and pick a
  different value in `100-119`.

## How to confirm coexistence

After starting this server, both clients should be connected with **no**
"clientId already in use" error, and Sierra Chart keeps running normally. Because
this is a non-master client, it sees account/positions/market data globally;
open-order visibility may be limited to its own id — which is fine for read-only.
