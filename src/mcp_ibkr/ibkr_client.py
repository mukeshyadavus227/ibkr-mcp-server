import copy
import asyncio
import logging
import math
import os
import socket
import threading
from dataclasses import fields as dataclass_fields
from typing import Iterable, Optional

from ib_async import IB, util
import ib_async.client as ib_client
import ib_async.connection as ib_connection
import ib_async.wrapper as ib_wrapper
from ib_async.contract import Contract, ContractDescription, ContractDetails
from ib_async.objects import AccountValue, ExecutionFilter, Fill, ScannerSubscription
from ib_async.order import LimitOrder, Order, OrderState, StopOrder, Trade

from .models import PnlResult, PositionModel, PositionSnapshot, TotalsModel

logger = logging.getLogger(__name__)

_THREAD_LOCAL_LOOP = threading.local()


def _thread_local_get_loop():
    """
    ib_async caches util.getLoop() process-wide, which breaks when requests are
    served via different worker threads. Use one event loop per thread instead.
    """
    loop = getattr(_THREAD_LOCAL_LOOP, "loop", None)
    if loop is not None and loop.is_closed():
        loop = None

    try:
        running_loop = asyncio.get_running_loop()
    except RuntimeError:
        running_loop = None

    if running_loop is not None:
        _THREAD_LOCAL_LOOP.loop = running_loop
        return running_loop

    if loop is None:
        loop = asyncio.new_event_loop()
        _THREAD_LOCAL_LOOP.loop = loop

    asyncio.set_event_loop(loop)
    return loop


# ib_async caches its default loop globally, and some modules bind getLoop
# directly at import time. Override all known entry points for this process.
util.getLoop = _thread_local_get_loop
ib_connection.getLoop = _thread_local_get_loop
ib_client.getLoop = _thread_local_get_loop
ib_wrapper.getLoop = _thread_local_get_loop


def _normalize_market_data_contract(contract: Contract) -> Contract:
    exchange = getattr(contract, "exchange", None)
    if exchange and exchange.upper() == "IBIS":
        contract_copy = copy.copy(contract)
        contract_copy.exchange = "SMART"
        if not getattr(contract_copy, "primaryExchange", None):
            contract_copy.primaryExchange = "IBIS"
        return contract_copy
    return contract

class IBKRConnectionError(Exception):
    pass


class IBKRMarketDataTimeoutError(TimeoutError):
    pass


_MARKET_DATA_SUBSCRIPTION_ERROR_CODES = {354, 10090}
_DELAYED_MARKET_DATA_TYPE = 3


def _market_data_timeout_message(timeout_seconds: int) -> str:
    return (
        f"market data snapshot timed out after {timeout_seconds} seconds; "
        "try increasing IBKR_TIMEOUT_SECONDS, reducing requested contracts, "
        "or using delayed market data"
    )


def _market_data_error_note(error: tuple[int | None, int | None, str, object]) -> str:
    req_id, error_code, error_message, contract = error
    symbol = getattr(contract, "symbol", None) if contract is not None else None
    parts = [f"IBKR market data error {error_code}"]
    if req_id is not None:
        parts.append(f"reqId {req_id}")
    if symbol:
        parts.append(f"symbol {symbol}")
    return f"{', '.join(parts)}: {error_message}"


def _is_market_data_subscription_error(
    error: tuple[int | None, int | None, str, object]
) -> bool:
    return error[1] in _MARKET_DATA_SUBSCRIPTION_ERROR_CODES


def _to_float(value: object) -> Optional[float]:
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(number):
        return None
    return number


def _to_int(value: object) -> Optional[int]:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _coerce_bool(value: object) -> Optional[bool]:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in {"1", "true", "yes", "y", "on"}:
            return True
        if lowered in {"0", "false", "no", "n", "off"}:
            return False
    return None


def _best_price(ticker: object) -> Optional[float]:
    price = None
    if hasattr(ticker, "marketPrice"):
        try:
            price = ticker.marketPrice()
        except Exception:
            price = None
    if price is None:
        price = getattr(ticker, "last", None) or getattr(ticker, "close", None)
    return _to_float(price)


def _position_model(snapshot: PositionSnapshot) -> PositionModel:
    return PositionModel(
        symbol=snapshot.symbol,
        secType=snapshot.sec_type,
        exchange=snapshot.exchange,
        currency=snapshot.currency,
        conId=snapshot.con_id,
        position=snapshot.position,
        avgCost=snapshot.avg_cost,
    )


_ORDER_INT_FIELDS = {
    "orderId",
    "clientId",
    "permId",
    "parentId",
    "ocaType",
    "displaySize",
    "triggerMethod",
    "minQty",
    "origin",
    "shortSaleSlot",
    "exemptCode",
    "referenceContractId",
}
_ORDER_FLOAT_FIELDS = {
    "totalQuantity",
    "lmtPrice",
    "auxPrice",
    "trailStopPrice",
    "trailingPercent",
    "cashQty",
    "discretionaryAmt",
}
_ORDER_BOOL_FIELDS = {
    "transmit",
    "outsideRth",
    "hidden",
    "allOrNone",
    "whatIf",
    "sweepToFill",
    "blockOrder",
}


_RESOLVED_PORT: dict[str, int] = {}


def _port_reachable(host: str, port: int, timeout: float = 2.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _resolve_ibkr_port(host: str) -> int:
    """Resolve the read-only TWS API port.

    Precedence: explicit IBKR_PORT > first reachable IBKR_PORT_CANDIDATES
    (live 4003 before paper 4004) > first candidate. The gnzsnz/ib-gateway
    image only exposes the socat port matching its TRADING_MODE, so the first
    reachable candidate identifies live vs paper. This server never writes.
    """
    explicit = os.getenv("IBKR_PORT", "").strip()
    if explicit:
        return int(explicit)
    candidates = [
        int(part.strip())
        for part in os.getenv("IBKR_PORT_CANDIDATES", "4003,4004").split(",")
        if part.strip()
    ] or [4003, 4004]
    cache_key = f"{host}:{','.join(str(c) for c in candidates)}"
    cached = _RESOLVED_PORT.get(cache_key)
    if cached is not None:
        return cached
    for candidate in candidates:
        if _port_reachable(host, candidate):
            _RESOLVED_PORT[cache_key] = candidate
            logger.info("auto-detected IBKR port %s on %s", candidate, host)
            return candidate
    logger.warning(
        "no IBKR port reachable on %s among %s; using %s",
        host,
        candidates,
        candidates[0],
    )
    return candidates[0]


class IBKRClient:
    def __init__(
        self,
        host: str,
        port: int,
        client_id: int,
        timeout_seconds: int,
    ) -> None:
        self.host = host
        self.port = port
        self.client_id = client_id
        self.timeout_seconds = timeout_seconds
        self.ib = IB()

    @classmethod
    def from_env(cls) -> "IBKRClient":
        host = os.getenv("IBKR_HOST", "ibgw-sierra")
        port = _resolve_ibkr_port(host)
        client_id = int(os.getenv("IBKR_CLIENT_ID", "119"))
        timeout_seconds = int(os.getenv("IBKR_TIMEOUT_SECONDS", "15"))
        return cls(host, port, client_id, timeout_seconds)

    def connect(self) -> None:
        try:
            _thread_local_get_loop()
            connected = self.ib.connect(
                self.host,
                self.port,
                clientId=self.client_id,
                timeout=self.timeout_seconds,
            )
        except Exception as exc:
            raise IBKRConnectionError(
                f"failed to connect to TWS at {self.host}:{self.port}"
            ) from exc
        if not connected:
            raise IBKRConnectionError(
                f"failed to connect to TWS at {self.host}:{self.port}"
            )

    def disconnect(self) -> None:
        try:
            if self.ib.isConnected():
                self.ib.disconnect()
        except Exception:
            logger.warning("disconnect failed", exc_info=True)

    def get_positions(self) -> list[PositionSnapshot]:
        positions = []
        for position in self.ib.positions():
            contract = position.contract
            exchange = contract.exchange or getattr(contract, "primaryExchange", "") or "SMART"
            positions.append(
                PositionSnapshot(
                    symbol=contract.symbol,
                    sec_type=contract.secType,
                    exchange=exchange,
                    currency=contract.currency or "BASE",
                    con_id=contract.conId,
                    position=float(position.position),
                    avg_cost=_to_float(position.avgCost),
                    contract=contract,
                )
            )
        return positions

    @staticmethod
    def contract_from_input(data: dict[str, object]) -> Contract:
        if not isinstance(data, dict):
            raise ValueError("contract must be an object")
        allowed_fields = {
            "conId",
            "symbol",
            "secType",
            "exchange",
            "currency",
            "primaryExchange",
            "lastTradeDateOrContractMonth",
            "strike",
            "right",
            "multiplier",
            "localSymbol",
            "tradingClass",
            "includeExpired",
            "secIdType",
            "secId",
        }
        kwargs: dict[str, object] = {}
        for key in allowed_fields:
            if key not in data:
                continue
            value = data.get(key)
            if value is None:
                continue
            if key in {"conId"}:
                coerced = _to_int(value)
                if coerced is not None:
                    kwargs[key] = coerced
            elif key in {"strike"}:
                coerced = _to_float(value)
                if coerced is not None:
                    kwargs[key] = coerced
            elif key in {"includeExpired"}:
                coerced = _coerce_bool(value)
                if coerced is not None:
                    kwargs[key] = coerced
            else:
                kwargs[key] = str(value)

        if not kwargs:
            raise ValueError("contract requires at least one field")
        return Contract(**kwargs)

    @staticmethod
    def order_from_input(
        data: dict[str, object],
        default_transmit: bool = False,
    ) -> Order:
        if not isinstance(data, dict):
            raise ValueError("order must be an object")
        allowed_fields = {field.name for field in dataclass_fields(Order)}
        kwargs: dict[str, object] = {}
        for key in allowed_fields:
            if key not in data:
                continue
            value = data.get(key)
            if value is None:
                continue
            if key in _ORDER_INT_FIELDS:
                coerced = _to_int(value)
                if coerced is not None:
                    kwargs[key] = coerced
            elif key in _ORDER_FLOAT_FIELDS:
                coerced = _to_float(value)
                if coerced is not None:
                    kwargs[key] = coerced
            elif key in _ORDER_BOOL_FIELDS:
                coerced = _coerce_bool(value)
                if coerced is not None:
                    kwargs[key] = coerced
            else:
                kwargs[key] = value

        if "transmit" not in kwargs:
            kwargs["transmit"] = default_transmit

        required_fields = {"action", "totalQuantity", "orderType"}
        missing = [
            name
            for name in required_fields
            if kwargs.get(name) in (None, "", 0, 0.0)
        ]
        if missing:
            raise ValueError(f"order missing required field(s): {', '.join(sorted(missing))}")

        return Order(**kwargs)

    def get_managed_accounts(self) -> list[str]:
        return list(self.ib.managedAccounts())

    def get_account_summary(self, account: str) -> list[AccountValue]:
        return list(
            util.run(
                self.ib.accountSummaryAsync(account),
                timeout=self.timeout_seconds,
            )
        )

    def get_account_values(self, account: str) -> list[AccountValue]:
        try:
            util.run(
                self.ib.reqAccountUpdatesAsync(account),
                timeout=min(self.timeout_seconds, 2),
            )
        except TimeoutError:
            logger.warning("account updates refresh timed out; using cached values")
        values = list(self.ib.accountValues(account))
        try:
            self.ib.client.reqAccountUpdates(False, account)
        except Exception:
            logger.warning("account updates unsubscribe failed", exc_info=True)
        return values

    def get_open_orders(self, include_all: bool = True) -> list[Trade]:
        request = self.ib.reqAllOpenOrdersAsync() if include_all else self.ib.reqOpenOrdersAsync()
        return list(
            util.run(
                request,
                timeout=self.timeout_seconds,
            )
        )

    def get_executions(self, exec_filter: Optional[ExecutionFilter]) -> list[Fill]:
        return list(
            util.run(
                self.ib.reqExecutionsAsync(exec_filter),
                timeout=self.timeout_seconds,
            )
        )

    def search_symbols(self, query: str) -> list[ContractDescription]:
        result = util.run(
            self.ib.reqMatchingSymbolsAsync(query),
            timeout=self.timeout_seconds,
        )
        return list(result or [])

    def get_contract_details(self, contract: Contract) -> list[ContractDetails]:
        return list(
            util.run(
                self.ib.reqContractDetailsAsync(contract),
                timeout=self.timeout_seconds,
            )
        )

    def _qualify_contracts(self, contracts: Iterable[Contract]) -> tuple[list[Contract], list[str]]:
        contracts_list = list(contracts)
        if not contracts_list:
            return [], []
        qualified = util.run(
            self.ib.qualifyContractsAsync(*contracts_list),
            timeout=self.timeout_seconds,
        )
        notes: list[str] = []
        qualified_contracts: list[Contract] = []
        for contract, result in zip(contracts_list, qualified or []):
            if isinstance(result, Contract):
                qualified_contracts.append(result)
            else:
                notes.append(
                    f"contract not qualified: {getattr(contract, 'symbol', '')} {getattr(contract, 'secType', '')}"
                )
        return qualified_contracts, notes

    def qualify_contract(self, contract: Contract) -> tuple[Contract | None, list[str]]:
        qualified, notes = self._qualify_contracts([contract])
        return (qualified[0] if qualified else None), notes

    def get_market_data_snapshot(
        self,
        contracts: Iterable[Contract],
        regulatory_snapshot: bool = False,
    ) -> tuple[list[object], list[str]]:
        qualified_contracts, notes = self._qualify_contracts(contracts)
        if not qualified_contracts:
            return [], notes
        normalized_contracts = [
            _normalize_market_data_contract(contract) for contract in qualified_contracts
        ]
        captured_errors: list[tuple[int | None, int | None, str, object]] = []

        def on_error(req_id, error_code, error_message, contract):
            captured_errors.append((req_id, error_code, str(error_message), contract))

        error_event = getattr(self.ib, "errorEvent", None)
        if error_event is not None:
            try:
                error_event += on_error
            except Exception:
                error_event = None

        def request_tickers() -> list[object]:
            return list(
                util.run(
                    self.ib.reqTickersAsync(
                        *normalized_contracts,
                        regulatorySnapshot=regulatory_snapshot,
                    ),
                    timeout=self.timeout_seconds,
                )
            )

        try:
            try:
                tickers = request_tickers()
            except TimeoutError as exc:
                if any(_is_market_data_subscription_error(error) for error in captured_errors):
                    notes.extend(
                        _market_data_error_note(error)
                        for error in captured_errors
                        if _is_market_data_subscription_error(error)
                    )
                    notes.append(
                        "live market data subscription unavailable; retrying with delayed market data"
                    )
                    try:
                        self.ib.reqMarketDataType(_DELAYED_MARKET_DATA_TYPE)
                        notes.append(
                            f"market data type set to {_DELAYED_MARKET_DATA_TYPE} for delayed fallback"
                        )
                        tickers = request_tickers()
                    except TimeoutError as delayed_exc:
                        raise IBKRMarketDataTimeoutError(
                            _market_data_timeout_message(self.timeout_seconds)
                        ) from delayed_exc
                    except Exception as fallback_exc:
                        notes.append(
                            f"delayed market data fallback failed: {fallback_exc}"
                        )
                        raise IBKRMarketDataTimeoutError(
                            _market_data_timeout_message(self.timeout_seconds)
                        ) from exc
                    notes.append(
                        "used delayed market data fallback; check IBKR market data subscriptions for live quotes"
                    )
                else:
                    raise IBKRMarketDataTimeoutError(
                        _market_data_timeout_message(self.timeout_seconds)
                    ) from exc
            else:
                subscription_errors = [
                    error
                    for error in captured_errors
                    if _is_market_data_subscription_error(error)
                ]
                if subscription_errors:
                    notes.extend(_market_data_error_note(error) for error in subscription_errors)
                    notes.append(
                        "live market data subscription issue; use market_data_type=3 for delayed data or update IBKR market data subscriptions"
                    )
            return tickers, notes
        finally:
            if error_event is not None:
                try:
                    error_event -= on_error
                except Exception:
                    pass

    def get_historical_bars(
        self,
        contract: Contract,
        end_date_time: object,
        duration_str: str,
        bar_size_setting: str,
        what_to_show: str,
        use_rth: bool,
        format_date: int = 1,
    ) -> tuple[list[object], list[str]]:
        qualified_contracts, notes = self._qualify_contracts([contract])
        if not qualified_contracts:
            return [], notes
        bars = list(
            util.run(
                self.ib.reqHistoricalDataAsync(
                    qualified_contracts[0],
                    end_date_time,
                    duration_str,
                    bar_size_setting,
                    what_to_show,
                    use_rth,
                    format_date,
                ),
                timeout=self.timeout_seconds,
            )
        )
        return bars, notes

    def get_historical_ticks(
        self,
        contract: Contract,
        start_date_time: object,
        end_date_time: object,
        number_of_ticks: int,
        what_to_show: str,
        use_rth: bool,
        ignore_size: bool = False,
    ) -> tuple[list[object], list[str]]:
        qualified_contracts, notes = self._qualify_contracts([contract])
        if not qualified_contracts:
            return [], notes
        ticks = list(
            util.run(
                self.ib.reqHistoricalTicksAsync(
                    qualified_contracts[0],
                    start_date_time,
                    end_date_time,
                    number_of_ticks,
                    what_to_show,
                    use_rth,
                    ignore_size,
                ),
                timeout=self.timeout_seconds,
            )
        )
        return ticks, notes

    def get_head_timestamp(
        self,
        contract: Contract,
        what_to_show: str,
        use_rth: bool,
        format_date: int = 1,
    ) -> tuple[object | None, list[str]]:
        qualified_contracts, notes = self._qualify_contracts([contract])
        if not qualified_contracts:
            return None, notes
        timestamp = util.run(
            self.ib.reqHeadTimeStampAsync(
                qualified_contracts[0],
                what_to_show,
                use_rth,
                format_date,
            ),
            timeout=self.timeout_seconds,
        )
        return timestamp, notes

    def get_market_depth_snapshot(
        self,
        contract: Contract,
        num_rows: int = 5,
        is_smart_depth: bool = False,
    ) -> tuple[list[object], list[object], list[str]]:
        qualified_contracts, notes = self._qualify_contracts([contract])
        if not qualified_contracts:
            return [], [], notes
        normalized_contract = _normalize_market_data_contract(qualified_contracts[0])
        ticker = self.ib.reqMktDepth(
            normalized_contract,
            numRows=num_rows,
            isSmartDepth=is_smart_depth,
        )
        try:
            util.sleep(min(self.timeout_seconds, 1))
        finally:
            try:
                self.ib.cancelMktDepth(normalized_contract, isSmartDepth=is_smart_depth)
            except Exception:
                logger.warning("market depth cancel failed", exc_info=True)
        return list(getattr(ticker, "domBids", []) or []), list(
            getattr(ticker, "domAsks", []) or []
        ), notes

    def get_option_chain(
        self,
        underlying_symbol: str,
        exchange: str,
        sec_type: str,
        underlying_con_id: int,
    ) -> list[object]:
        return list(
            util.run(
                self.ib.reqSecDefOptParamsAsync(
                    underlying_symbol,
                    exchange,
                    sec_type,
                    underlying_con_id,
                ),
                timeout=self.timeout_seconds,
            )
        )

    def get_news_providers(self) -> list[object]:
        return list(
            util.run(
                self.ib.reqNewsProvidersAsync(),
                timeout=self.timeout_seconds,
            )
        )

    def get_historical_news(
        self,
        con_id: int,
        provider_codes: str,
        start_time: object,
        end_time: object,
        total_results: int,
    ) -> list[object]:
        result = util.run(
            self.ib.reqHistoricalNewsAsync(
                con_id,
                provider_codes,
                start_time,
                end_time,
                total_results,
            ),
            timeout=self.timeout_seconds,
        )
        if result is None:
            return []
        if isinstance(result, (list, tuple)):
            return list(result)
        return [result]

    def get_fundamental_data(
        self,
        contract: Contract,
        report_type: str,
    ) -> tuple[str | None, list[str]]:
        qualified_contracts, notes = self._qualify_contracts([contract])
        if not qualified_contracts:
            return None, notes
        data = util.run(
            self.ib.reqFundamentalDataAsync(
                qualified_contracts[0],
                report_type,
            ),
            timeout=self.timeout_seconds,
        )
        return data, notes

    def get_scanner_params(self) -> str:
        return util.run(
            self.ib.reqScannerParametersAsync(),
            timeout=self.timeout_seconds,
        )

    def get_news_article(self, provider_code: str, article_id: str) -> object:
        return util.run(
            self.ib.reqNewsArticleAsync(provider_code, article_id),
            timeout=self.timeout_seconds,
        )

    @staticmethod
    def scanner_subscription_from_input(data: dict[str, object]) -> ScannerSubscription:
        if not isinstance(data, dict):
            raise ValueError("scanner subscription must be an object")
        allowed_fields = {
            "numberOfRows",
            "instrument",
            "locationCode",
            "scanCode",
            "abovePrice",
            "belowPrice",
            "aboveVolume",
            "marketCapAbove",
            "marketCapBelow",
            "moodyRatingAbove",
            "moodyRatingBelow",
            "spRatingAbove",
            "spRatingBelow",
            "maturityDateAbove",
            "maturityDateBelow",
            "couponRateAbove",
            "couponRateBelow",
            "excludeConvertible",
            "averageOptionVolumeAbove",
            "scannerSettingPairs",
            "stockTypeFilter",
        }
        kwargs: dict[str, object] = {}
        for key in allowed_fields:
            if key not in data:
                continue
            value = data.get(key)
            if value is None:
                continue
            if key in {"numberOfRows", "aboveVolume", "averageOptionVolumeAbove"}:
                coerced = _to_int(value)
                if coerced is not None:
                    kwargs[key] = coerced
            elif key in {
                "abovePrice",
                "belowPrice",
                "marketCapAbove",
                "marketCapBelow",
                "couponRateAbove",
                "couponRateBelow",
            }:
                coerced = _to_float(value)
                if coerced is not None:
                    kwargs[key] = coerced
            elif key in {"excludeConvertible"}:
                coerced = _coerce_bool(value)
                if coerced is not None:
                    kwargs[key] = coerced
            else:
                kwargs[key] = str(value)
        if not kwargs:
            raise ValueError("scanner subscription requires at least one field")
        return ScannerSubscription(**kwargs)

    def run_scanner(
        self,
        subscription: ScannerSubscription,
    ) -> list[object]:
        return list(
            util.run(
                self.ib.reqScannerDataAsync(subscription),
                timeout=self.timeout_seconds,
            )
        )

    def get_pnl_best_effort(
        self,
        account: Optional[str],
        positions: Iterable[PositionSnapshot],
    ) -> PnlResult:
        notes: list[str] = []
        positions_list = list(positions)
        output_positions = [_position_model(snapshot) for snapshot in positions_list]

        market_prices: dict[int, float] = {}
        portfolio_items_by_con_id: dict[int, object] = {}
        market_data_missing = False
        if positions_list:
            try:
                normalized_contracts = [
                    _normalize_market_data_contract(pos.contract)
                    for pos in positions_list
                ]
                tickers = util.run(
                    self.ib.reqTickersAsync(*normalized_contracts),
                    timeout=self.timeout_seconds,
                )
                for ticker in tickers:
                    contract = getattr(ticker, "contract", None)
                    if not contract:
                        continue
                    price = _best_price(ticker)
                    if price is not None:
                        market_prices[contract.conId] = price
            except Exception:
                logger.warning("market data request failed", exc_info=True)

            def _collect_portfolio_items(target_account: str) -> list[object]:
                items = list(self.ib.portfolio(target_account))
                if items or not target_account:
                    return items
                # Fallback: some gateways don't return account-filtered rows reliably.
                return [
                    item
                    for item in self.ib.portfolio()
                    if getattr(item, "account", None) == target_account
                ]

            try:
                target_account = account or ""
                portfolio_items = _collect_portfolio_items(target_account)
                util.run(
                    self.ib.reqAccountUpdatesAsync(target_account),
                    timeout=min(self.timeout_seconds, 2),
                )
                refreshed_items = _collect_portfolio_items(target_account)
                if refreshed_items:
                    portfolio_items = refreshed_items
                for item in portfolio_items:
                    contract = getattr(item, "contract", None)
                    con_id = _to_int(getattr(contract, "conId", None)) if contract else None
                    if con_id is not None:
                        portfolio_items_by_con_id[con_id] = item
            except TimeoutError:
                logger.info("portfolio refresh timed out; using cached portfolio rows")
                target_account = account or ""
                for item in _collect_portfolio_items(target_account):
                    contract = getattr(item, "contract", None)
                    con_id = _to_int(getattr(contract, "conId", None)) if contract else None
                    if con_id is not None:
                        portfolio_items_by_con_id[con_id] = item
            except Exception:
                logger.warning("portfolio P&L request failed", exc_info=True)
            finally:
                try:
                    self.ib.client.reqAccountUpdates(False, account or "")
                except Exception:
                    logger.warning("account updates unsubscribe failed", exc_info=True)

        for position in output_positions:
            portfolio_item = portfolio_items_by_con_id.get(position.conId)
            price = market_prices.get(position.conId)
            if price is None and portfolio_item is not None:
                price = _to_float(getattr(portfolio_item, "marketPrice", None))
            if price is None:
                market_data_missing = True
            else:
                position.marketPrice = price
                portfolio_market_value = (
                    _to_float(getattr(portfolio_item, "marketValue", None))
                    if portfolio_item is not None
                    else None
                )
                position.marketValue = (
                    portfolio_market_value
                    if portfolio_market_value is not None
                    else price * position.position
                )
                if position.avgCost is not None:
                    position.unrealizedPnl = (price - position.avgCost) * position.position

            if portfolio_item is not None:
                portfolio_unrealized = _to_float(
                    getattr(portfolio_item, "unrealizedPNL", None)
                )
                if portfolio_unrealized is not None:
                    position.unrealizedPnl = portfolio_unrealized

                portfolio_realized = _to_float(getattr(portfolio_item, "realizedPNL", None))
                if portfolio_realized is not None:
                    position.realizedPnl = portfolio_realized

        total_unrealized = None
        unrealized_values = [
            pos.unrealizedPnl
            for pos in output_positions
            if pos.unrealizedPnl is not None
        ]
        if unrealized_values:
            total_unrealized = sum(unrealized_values)
        elif output_positions:
            market_data_missing = True

        total_realized = None
        realized_values = [
            pos.realizedPnl
            for pos in output_positions
            if pos.realizedPnl is not None
        ]
        if realized_values:
            total_realized = sum(realized_values)

        net_liquidation = None
        currency = None
        try:
            summary = util.run(
                self.ib.accountSummaryAsync(account) if account else self.ib.accountSummaryAsync(),
                timeout=self.timeout_seconds,
            )
            for item in summary:
                if item.tag == "NetLiquidation" and item.currency in ("", "BASE"):
                    net_liquidation = _to_float(item.value)
                if item.tag in ("BaseCurrency", "Currency") and item.value:
                    currency = item.value
        except Exception:
            logger.warning("account summary request failed", exc_info=True)
            notes.append("account summary unavailable; netLiquidation set to null")

        if market_data_missing:
            notes.append("market data unavailable for some positions; prices and P&L set to null where missing")
        if total_realized is None:
            notes.append("realizedPnl not available via current implementation")

        totals = TotalsModel(
            unrealizedPnl=total_unrealized,
            realizedPnl=total_realized,
            netLiquidation=net_liquidation,
        )

        return PnlResult(
            positions=output_positions,
            totals=totals,
            notes=notes,
            currency=currency,
        )
