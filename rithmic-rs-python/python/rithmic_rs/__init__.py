"""Async-friendly Python bindings for ``rithmic-rs``.

The Rust extension (``rithmic_rs._core``) exposes blocking methods that release
the GIL. This package wraps them with :func:`asyncio.to_thread` so the public
API is awaitable and never blocks the asyncio event loop. Callbacks are
delivered on the event loop via ``call_soon_threadsafe`` when a loop is bound.
"""

from __future__ import annotations

import asyncio
import enum
import os
from typing import Any, Dict, Optional

from . import _core
from ._core import (
    AccountLoginInfo,
    AccountSummaryRow,
    FillConfirmation,
    InstrumentInfo,
    MessageEvent,
    NormalizedBar,
    OrderState,
    PlantHealth,
    PositionRow,
    RithmicException,
    SupervisorStats,
    classify_order_fill,
    protocol_constants,
    unix_to_yyyymmdd,
    validate_instrument_type,
    yyyymmdd_to_unix,
)

# Re-export a familiar name for the native module's exception.
RithmicError = RithmicException


class OrderSide(str, enum.Enum):
    Buy = "BUY"
    Sell = "SELL"
    BUY = "BUY"
    SELL = "SELL"

    def __str__(self) -> str:
        return self.value


class OrderType(str, enum.Enum):
    Market = "MARKET"
    Limit = "LIMIT"
    StopMarket = "STOP_MARKET"
    StopLimit = "STOP_LIMIT"
    MarketIfTouched = "MARKET_IF_TOUCHED"
    LimitIfTouched = "LIMIT_IF_TOUCHED"
    MARKET = "MARKET"
    LIMIT = "LIMIT"
    STOP_MARKET = "STOP_MARKET"
    STOP_LIMIT = "STOP_LIMIT"
    MKT = "MKT"
    LMT = "LMT"

    def __str__(self) -> str:
        return self.value


class TimeInForce(str, enum.Enum):
    Day = "DAY"
    Gtc = "GTC"
    Ioc = "IOC"
    Fok = "FOK"
    DAY = "DAY"
    GTC = "GTC"
    IOC = "IOC"
    FOK = "FOK"

    def __str__(self) -> str:
        return self.value


class OrderStatus(str, enum.Enum):
    Open = "open"
    Complete = "complete"
    Cancelled = "cancelled"
    Pending = "pending"
    Rejected = "rejected"
    Partial = "partial"
    Expired = "expired"
    TriggerPending = "trigger pending"
    OpenPending = "open pending"
    ModifyPending = "modify pending"
    CancelPending = "cancel pending"
    Modified = "modified"
    ModifiedTriggerPending = "modified, trigger pending"
    Unknown = "unknown"

    def __str__(self) -> str:
        return self.value


class TimeBarType(str, enum.Enum):
    SecondBar = "second"
    MinuteBar = "minute"
    DailyBar = "daily"
    WeeklyBar = "weekly"
    SECOND_BAR = "second"
    MINUTE_BAR = "minute"
    DAILY_BAR = "daily"
    WEEKLY_BAR = "weekly"

    def __str__(self) -> str:
        return self.value


class FillOutcome(str, enum.Enum):
    Full = "full"
    Partial = "partial"
    Rejected = "rejected"
    Cancelled = "cancelled"
    Timeout = "timeout"
    FULL = "full"
    PARTIAL = "partial"
    REJECTED = "rejected"
    CANCELLED = "cancelled"
    TIMEOUT = "timeout"

    def __str__(self) -> str:
        return self.value


class LoginFailure(str, enum.Enum):
    Fatal = "fatal"
    Transient = "transient"


class MarketData(enum.IntFlag):
    LAST_TRADE = 1
    BBO = 2
    ORDER_BOOK = 4
    OPEN = 8
    OPENING_INDICATOR = 16
    HIGH_LOW = 32
    HIGH_BID_LOW_ASK = 64
    CLOSE = 128
    CLOSING_INDICATOR = 256
    SETTLEMENT = 512
    MARKET_MODE = 1024
    OPEN_INTEREST = 2048
    MARGIN_RATE = 4096
    HIGH_PRICE_LIMIT = 8192
    LOW_PRICE_LIMIT = 16384
    PROJECTED_SETTLEMENT = 32768
    ADJUSTED_CLOSE = 65536

    TRADES = 1
    QUOTE = 2
    BOOK = 4


class EntitlementKind(str, enum.Enum):
    Exchange = "exchange"
    Application = "application"
    All = "all"


class PlaybackKind(str, enum.Enum):
    Accounts = "accounts"
    Users = "users"
    All = "all"


def _unwrap(value: Any) -> Any:
    if isinstance(value, enum.Enum):
        return value.value
    if isinstance(value, dict):
        return {k: _unwrap(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_unwrap(v) for v in value]
    return value


def _order_payload(order: Any, kwargs: Dict[str, Any]) -> Dict[str, Any]:
    if order is None:
        payload: Dict[str, Any] = {}
    elif isinstance(order, dict):
        payload = dict(order)
    else:
        payload = {}
        for name in (
            "symbol",
            "exchange",
            "quantity",
            "side",
            "transaction_type",
            "action",
            "price_type",
            "order_type",
            "price",
            "trigger_price",
            "duration",
            "time_in_force",
            "tif",
            "user_tag",
            "localid",
            "trade_route",
            "window_name",
            "manual_or_auto",
            "target_ticks",
            "stop_ticks",
            "target",
            "stop",
            "targets",
            "stops",
            "legs",
        ):
            if hasattr(order, name):
                payload[name] = getattr(order, name)
        if not payload and isinstance(order, (tuple, list)):
            # Positional convenience: (symbol, exchange, quantity, side, price_type, price)
            keys = ("symbol", "exchange", "quantity", "side", "price_type", "price")
            payload = dict(zip(keys, order))
    payload.update(kwargs)
    return _unwrap(payload)


def _env_defaults(env: str) -> Dict[str, str]:
    prefix = f"RITHMIC_{env.upper()}"
    return {
        "user": os.environ.get(f"{prefix}_USER", ""),
        "password": os.environ.get(f"{prefix}_PW", ""),
        "url": os.environ.get(f"{prefix}_URL", ""),
        "beta_url": os.environ.get(f"{prefix}_ALT_URL", ""),
        "app_name": os.environ.get("RITHMIC_APP_NAME", ""),
        "app_version": os.environ.get("RITHMIC_APP_VERSION", ""),
        "system_name": os.environ.get(
            f"{prefix}_SYSTEM_NAME",
            {
                "demo": "Rithmic Paper Trading",
                "live": "Rithmic 01",
                "test": "Rithmic Test",
            }.get(env.lower(), "Rithmic Paper Trading"),
        ),
        "account_id": os.environ.get(f"{prefix}_ACCOUNT_ID", ""),
        "fcm_id": os.environ.get(f"{prefix}_FCM_ID", ""),
        "ib_id": os.environ.get(f"{prefix}_IB_ID", ""),
    }


class RithmicClient:
    """Asyncio-friendly facade over the ticker, order, PnL and history plants."""

    _SYNC_METHODS = {
        "is_connected",
        "health",
        "stats",
        "supervisor_stats",
        "tracked_order",
        "tracked_orders",
        "protocol_constants",
        "clear_callbacks",
        "set_event_loop",
        "clear_event_loop",
        "record_lag",
    }

    def __init__(
        self,
        *,
        config: Any = None,
        account: Any = None,
        user: Optional[str] = None,
        password: Optional[str] = None,
        url: Optional[str] = None,
        beta_url: Optional[str] = None,
        app_name: Optional[str] = None,
        app_version: Optional[str] = None,
        system_name: Optional[str] = None,
        account_id: Optional[str] = None,
        fcm_id: Optional[str] = None,
        ib_id: Optional[str] = None,
        env: str = "demo",
        reconnect: bool = True,
        max_attempts: Optional[int] = None,
        initial_backoff_ms: float = 500.0,
        max_backoff_ms: float = 60000.0,
        jitter: float = 0.25,
        stable_session_threshold_secs: float = 30.0,
        forced_logout_storm_threshold: Optional[int] = None,
        login_timeout_secs: Optional[float] = None,
        event_loop: Any = None,
        **kwargs: Any,
    ) -> None:
        defaults = _env_defaults(env)

        if config is not None:
            for key in (
                "user",
                "password",
                "url",
                "beta_url",
                "app_name",
                "app_version",
                "system_name",
            ):
                if getattr(config, key, None) is None and isinstance(config, dict):
                    value = config.get(key)
                else:
                    value = getattr(config, key, None) if not isinstance(config, dict) else config.get(key)
                if value is not None:
                    if key == "user":
                        user = value
                    elif key == "password":
                        password = value
                    elif key == "url":
                        url = value
                    elif key == "beta_url":
                        beta_url = value
                    elif key == "app_name":
                        app_name = value
                    elif key == "app_version":
                        app_version = value
                    elif key == "system_name":
                        system_name = value

        if account is not None:
            if isinstance(account, dict):
                account_id = account_id or account.get("account_id")
                fcm_id = fcm_id or account.get("fcm_id")
                ib_id = ib_id or account.get("ib_id")
            else:
                account_id = account_id or getattr(account, "account_id", None)
                fcm_id = fcm_id or getattr(account, "fcm_id", None)
                ib_id = ib_id or getattr(account, "ib_id", None)

        self._inner = _core.RithmicClient(
            user=user if user is not None else defaults["user"],
            password=password if password is not None else defaults["password"],
            url=url if url is not None else defaults["url"],
            beta_url=beta_url if beta_url is not None else defaults["beta_url"],
            app_name=app_name if app_name is not None else defaults["app_name"],
            app_version=app_version if app_version is not None else defaults["app_version"],
            system_name=system_name if system_name is not None else defaults["system_name"],
            account_id=account_id if account_id is not None else defaults["account_id"],
            fcm_id=fcm_id if fcm_id is not None else defaults["fcm_id"],
            ib_id=ib_id if ib_id is not None else defaults["ib_id"],
            env=env,
            reconnect=reconnect,
            max_attempts=max_attempts,
            initial_backoff_ms=initial_backoff_ms,
            max_backoff_ms=max_backoff_ms,
            jitter=jitter,
            stable_session_threshold_secs=stable_session_threshold_secs,
            forced_logout_storm_threshold=forced_logout_storm_threshold,
            login_timeout_secs=login_timeout_secs,
            **kwargs,
        )
        self._bound_loop = None
        if event_loop is not None:
            self.set_event_loop(event_loop)
        else:
            self._bind_running_loop()

    @classmethod
    def from_env(cls, env: str = "demo", **kwargs: Any) -> "RithmicClient":
        """Build a client from ``RITHMIC_{DEMO,LIVE,TEST}_*`` variables."""
        return cls(env=env, **kwargs)

    def _bind_running_loop(self) -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        self.set_event_loop(loop)

    def set_event_loop(self, loop: Any) -> None:
        self._bound_loop = loop
        self._inner.set_event_loop(loop)

    def clear_event_loop(self) -> None:
        self._bound_loop = None
        self._inner.clear_event_loop()

    def register_callback(self, kind: str, callback: Any) -> None:
        # Bind the current loop lazily if the client was constructed outside it.
        if self._bound_loop is None:
            self._bind_running_loop()
        self._inner.register_callback(kind, callback)

    def is_connected(self, plant: Optional[str] = None) -> bool:
        return self._inner.is_connected(plant)

    def health(self, plant: str = "ticker") -> PlantHealth:
        return self._inner.health(plant)

    def stats(self, plant: str = "ticker") -> SupervisorStats:
        return self._inner.stats(plant)

    def supervisor_stats(self, plant: str = "ticker") -> SupervisorStats:
        return self._inner.stats(plant)

    def tracked_order(self, order_id: str) -> Optional[OrderState]:
        return self._inner.tracked_order(order_id)

    def tracked_orders(self) -> list[OrderState]:
        return self._inner.tracked_orders()

    def protocol_constants(self) -> Dict[str, str]:
        return _core.protocol_constants()

    def __repr__(self) -> str:
        return repr(self._inner)

    def __getattr__(self, name: str) -> Any:
        attr = getattr(self._inner, name)
        if not callable(attr):
            return attr
        if name in self._SYNC_METHODS:
            return attr

        async def async_call(*args: Any, **kwargs: Any) -> Any:
            # Bind loop lazily on first awaited call if needed.
            self._bind_running_loop()
            # Normalize Python enums inside nested order mappings.
            args = tuple(_unwrap(arg) for arg in args)
            kwargs = {key: _unwrap(value) for key, value in kwargs.items()}
            return await asyncio.to_thread(attr, *args, **kwargs)

        return async_call

    async def login(self) -> None:
        await asyncio.to_thread(self._inner.login)

    async def connect(self) -> None:
        await self.login()

    async def start(self) -> None:
        await self.login()

    async def disconnect(self) -> None:
        await asyncio.to_thread(self._inner.disconnect)

    async def shutdown(self) -> None:
        await self.disconnect()

    async def close(self) -> None:
        await self.disconnect()

    async def place_order(self, order: Any = None, **kwargs: Any) -> Any:
        payload = _order_payload(order, kwargs)
        return await asyncio.to_thread(self._inner.place_order, payload)

    async def place_bracket_order(self, order: Any = None, **kwargs: Any) -> Any:
        payload = _order_payload(order, kwargs)
        return await asyncio.to_thread(self._inner.place_bracket_order, payload)

    async def place_oco_order(self, order: Any = None, **kwargs: Any) -> Any:
        payload = _order_payload(order, kwargs)
        return await asyncio.to_thread(self._inner.place_oco_order, payload)

    async def modify_order(self, order: Any = None, **kwargs: Any) -> Any:
        payload = _order_payload(order, kwargs)
        return await asyncio.to_thread(self._inner.modify_order, payload)

    async def submit_market_and_confirm(
        self,
        order: Any = None,
        *,
        timeout_secs: float = 5.0,
        cancel_on_timeout: bool = False,
        cancel_grace_secs: float = 2.0,
        ensure_subscribed: bool = True,
        reconcile_show_orders: bool = True,
        reconcile_grace_secs: float = 0.5,
        **kwargs: Any,
    ) -> FillConfirmation:
        payload = _order_payload(order, kwargs)
        return await asyncio.to_thread(
            self._inner.submit_market_and_confirm,
            payload,
            timeout_secs,
            cancel_on_timeout,
            cancel_grace_secs,
            ensure_subscribed,
            reconcile_show_orders,
            reconcile_grace_secs,
        )

    async def exit_position(
        self, symbol: Optional[str] = None, exchange: Optional[str] = None
    ) -> Any:
        return await asyncio.to_thread(self._inner.exit_position, symbol, exchange)

    @property
    def ticker(self) -> "TickerPlant":
        return TickerPlant(self)

    @property
    def order(self) -> "OrderPlant":
        return OrderPlant(self)

    @property
    def pnl(self) -> "PnlPlant":
        return PnlPlant(self)

    @property
    def history(self) -> "HistoryPlant":
        return HistoryPlant(self)


class _PlantBase:
    _PREFIX: str = ""

    def __init__(self, client: RithmicClient) -> None:
        self._client = client

    def __getattr__(self, name: str) -> Any:
        method = getattr(self._client, name)
        return method

    def register_callback(self, kind: str, callback: Any) -> None:
        self._client.register_callback(kind, callback)


class TickerPlant(_PlantBase):
    """Ticker-plant view of :class:`RithmicClient`."""

    def __init__(self, client: RithmicClient) -> None:
        self._client = client

    async def subscribe(
        self, symbol: str, exchange: str, feeds: Any = MarketData.LAST_TRADE | MarketData.BBO
    ) -> None:
        return await self._client.subscribe(symbol, exchange, feeds)

    async def unsubscribe(
        self, symbol: str, exchange: str, feeds: Any = MarketData.LAST_TRADE | MarketData.BBO
    ) -> None:
        return await self._client.unsubscribe(symbol, exchange, feeds)

    async def subscribe_depth_by_order_update(self, symbol: str, exchange: str) -> None:
        return await self._client.subscribe_depth_by_order_update(symbol, exchange)

    async def unsubscribe_depth_by_order_update(self, symbol: str, exchange: str) -> None:
        return await self._client.unsubscribe_depth_by_order_update(symbol, exchange)

    async def get_depth_by_order_snapshot(self, symbol: str, exchange: str) -> Any:
        return await self._client.get_depth_by_order_snapshot(symbol, exchange)

    async def get_reference_data(self, symbol: str, exchange: str) -> Any:
        return await self._client.get_reference_data(symbol, exchange)

    async def get_instrument_info(self, symbol: str, exchange: str) -> InstrumentInfo:
        return await self._client.get_instrument_info(symbol, exchange)

    async def get_front_month_contract(self, symbol: str, exchange: str) -> Any:
        return await self._client.get_front_month_contract(symbol, exchange)

    async def front_month_contract(self, symbol: str, exchange: str) -> Optional[str]:
        return await self._client.front_month_symbol(symbol, exchange)

    async def search_symbols(self, *args: Any, **kwargs: Any) -> Any:
        return await self._client.search_symbols(*args, **kwargs)

    async def get_system_info(self) -> Any:
        return await self._client.get_system_info()


class OrderPlant(_PlantBase):
    """Order-plant view of :class:`RithmicClient`."""

    def __init__(self, client: RithmicClient) -> None:
        self._client = client

    async def subscribe_order_updates(self) -> None:
        return await self._client.subscribe_order_updates()

    async def subscribe_bracket_updates(self) -> None:
        return await self._client.subscribe_bracket_updates()

    async def place_order(self, order: Any = None, **kwargs: Any) -> Any:
        return await self._client.place_order(order, **kwargs)

    async def place_bracket_order(self, order: Any = None, **kwargs: Any) -> Any:
        return await self._client.place_bracket_order(order, **kwargs)

    async def place_oco_order(self, order: Any = None, **kwargs: Any) -> Any:
        return await self._client.place_oco_order(order, **kwargs)

    async def cancel_order(self, order_id: Any) -> Any:
        return await self._client.cancel_order(order_id)

    async def cancel_all_orders(self) -> Any:
        return await self._client.cancel_all_orders()

    async def show_orders(self) -> Any:
        return await self._client.show_orders()

    async def get_order(self, order_id: str) -> Optional[OrderState]:
        return await self._client.get_order(order_id)

    async def submit_market_and_confirm(self, order: Any = None, **kwargs: Any) -> FillConfirmation:
        return await self._client.submit_market_and_confirm(order, **kwargs)

    async def trade_route_for(self, exchange: str) -> str:
        return await self._client.trade_route_for(exchange)

    async def get_account_login_info(self) -> AccountLoginInfo:
        return await self._client.get_account_login_info()


class PnlPlant(_PlantBase):
    """PnL-plant view of :class:`RithmicClient`."""

    def __init__(self, client: RithmicClient) -> None:
        self._client = client

    async def list_account_summary(self, **kwargs: Any) -> list[AccountSummaryRow]:
        return await self._client.list_account_summary(**kwargs)

    async def list_positions(self, **kwargs: Any) -> list[PositionRow]:
        return await self._client.list_positions(**kwargs)

    async def subscribe_pnl_updates(self) -> None:
        return await self._client.subscribe_pnl_updates()

    async def unsubscribe_pnl_updates(self) -> None:
        return await self._client.unsubscribe_pnl_updates()


class HistoryPlant(_PlantBase):
    """History-plant view of :class:`RithmicClient`."""

    def __init__(self, client: RithmicClient) -> None:
        self._client = client

    async def load_time_bars_window(self, *args: Any, **kwargs: Any) -> list[NormalizedBar]:
        return await self._client.load_time_bars_window(*args, **kwargs)

    async def load_time_bars_all(self, *args: Any, **kwargs: Any) -> Any:
        return await self._client.load_time_bars_all(*args, **kwargs)

    async def load_ticks_all(self, *args: Any, **kwargs: Any) -> Any:
        return await self._client.load_ticks_all(*args, **kwargs)


__all__ = [
    "AccountLoginInfo",
    "AccountSummaryRow",
    "EntitlementKind",
    "FillConfirmation",
    "FillOutcome",
    "HistoryPlant",
    "InstrumentInfo",
    "LoginFailure",
    "MarketData",
    "MessageEvent",
    "NormalizedBar",
    "OrderPlant",
    "OrderSide",
    "OrderState",
    "OrderStatus",
    "OrderType",
    "PlantHealth",
    "PlaybackKind",
    "PnlPlant",
    "PositionRow",
    "RithmicClient",
    "RithmicError",
    "RithmicException",
    "SupervisorStats",
    "TickerPlant",
    "TimeBarType",
    "TimeInForce",
    "classify_order_fill",
    "protocol_constants",
    "unix_to_yyyymmdd",
    "validate_instrument_type",
    "yyyymmdd_to_unix",
]
