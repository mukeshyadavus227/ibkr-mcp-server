"""Guard tests: IBKR_MCP must expose ZERO write/trading capability."""
import anyio
import httpx

from mcp_ibkr import server
from mcp_ibkr.ibkr_client import IBKRClient

FORBIDDEN_TOOLS = {
    "ibkr_preview_order",
    "ibkr_place_order",
    "ibkr_cancel_order",
    "ibkr_global_cancel",
    "ibkr_bracket_order",
    "ibkr_oca_group",
    "ibkr_exercise_options",
}

FORBIDDEN_CLIENT_METHODS = {
    "preview_order",
    "place_order",
    "place_bracket_order",
    "apply_oca_group_and_place",
    "cancel_order_by_id",
    "global_cancel",
    "exercise_options",
}


def _list_tool_names() -> set[str]:
    app = server.create_app()

    async def _call():
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://testserver"
            ) as client:
                return await client.post(
                    "/mcp",
                    headers={
                        "Accept": "application/json",
                        "Content-Type": "application/json",
                    },
                    json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
                )

    response = anyio.run(_call)
    payload = response.json()
    return {tool["name"] for tool in payload["result"]["tools"]}


def test_no_write_tools_registered():
    names = _list_tool_names()
    assert names, "expected read-only tools to be registered"
    leaked = names & FORBIDDEN_TOOLS
    assert not leaked, f"write tools must not be registered: {sorted(leaked)}"


def test_core_read_only_tools_present():
    names = _list_tool_names()
    for expected in (
        "ibkr_get_portfolio",
        "ibkr_get_account_summary",
        "ibkr_get_option_chain",
        "ibkr_get_market_data_snapshot",
    ):
        assert expected in names, f"missing read-only tool: {expected}"


def test_client_exposes_no_write_methods():
    present = {name for name in FORBIDDEN_CLIENT_METHODS if hasattr(IBKRClient, name)}
    assert not present, f"client must not expose write methods: {sorted(present)}"


def test_identity_has_no_trading_flag():
    identity = server._ibkr_connection_identity()
    assert "ibkr_trading_enabled" not in identity
    assert identity["ibkr_read_only"] is True
