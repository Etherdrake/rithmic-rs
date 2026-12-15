# rithmic-rs fork specification (v4.0.0 handover)

Status: complete implementation and acceptance checklist for the trading
pipeline fork of `rithmic-rs` **v4.0.0**. Protocol target: **R | Protocol API
0.90.0.0** / **template version 5.55**. The legacy Python library logs in with
template `3.9`; verifying the `5.55` login and template negotiation is a
documented acceptance item (§7).

This document is written to be handed directly to a Rust agent (or upstream
maintainer) without access to the consuming Python repository.

---

## 1. Context and ground rules

The consuming trading stack runs three concurrent Rithmic plants (ticker,
order, PnL) from long-lived Python processes, plus a history plant for
backfills and manual position management. The current Python bridge uses a
different login template version (`3.9`), has no automatic reconnect
supervisor, treats the PnL snapshot acknowledgement as if it were the data,
has no order fill-confirmation helper, and has no typed row/bar objects.

The fork must obey these rules:

1. **Additive and opt-in only.** Existing v4.0.0 constructors, handle methods,
   event messages, and defaults remain unchanged. Reconnect supervision is
   enabled only by `ReconnectPolicy` / `connect_with_supervisor` (and its
   aliases). Existing single-connection users see no behavior change.
2. **Edition 2024 / MSRV 1.85.** No let-chains or APIs newer than Rust 1.85.
   `rust-version = "1.85"` stays in `Cargo.toml`.
3. **`native-tls` only.** The core crate keeps
   `tokio-tungstenite` with the `native-tls` feature. No `rustls` feature is
   added.
4. **No `unsafe`.** The core crate and the PyO3 crate contain no hand-written
   `unsafe`. PyO3's generated glue is confined to the separate
   `rithmic-rs-python` crate.
5. **Tests never hit the live network.** Unit tests and loopback fake-server
   tests bind `127.0.0.1:0`. Examples may connect only when run manually with
   real credentials. Tests must not place real orders or accept agreements.
6. **No credential logging.** Passwords and API keys must never appear in
   `Debug`, `Display`, errors, traces, probe output, callbacks, or Python
   `repr`. `RithmicConfig` redacts its password; the probe prints only
   non-secret endpoint identity.
7. **Serialized access to unkeyed streams.** Rithmic PnL snapshot data and
   order notifications arrive on unordered subscription streams. Helpers that
   collect them must serialize per plant and plant-scoped state must not be
   shared across plants.
8. **No hidden retries for mutating requests.** Reconnect supervision retries
   the session/login/subscriptions; it never resends an in-flight order.
   Callers reconcile with `get_order` / `show_orders` before replacing orders.

The Python binding crate is intentionally outside the core crate:
`rithmic-rs-python/` is a non-workspace PyO3/maturin crate depending on the
core by path/version.

---

## 2. P0 — Reconnection supervisor

### 2.1 Public API

Core module `rithmic_rs::supervisor` (also re-exported as
`rithmic_rs::reconnect`) plus root re-exports:

- `ReconnectPolicy` (alias `SupervisorPolicy`) — builder with:
  - `initial_backoff(Duration)` / `base_delay` — default 500 ms.
  - `max_backoff(Duration)` / `max_delay` — default 60 s.
  - `multiplier(f64)` — default 2.0.
  - `jitter(f64)` — fraction `0.0..=1.0`, default 0.25 (±25%); deterministic
    `backoff_with_sample(attempt, sample)` for tests.
  - `max_attempts(u32)` / `max_retries` / `unlimited_attempts`.
  - `stable_session_threshold(Duration)` — default 30 s; a session lasting at
    least this resets consecutive backoff escalation.
  - `forced_logout_storm_threshold(usize)` / `max_forced_logouts` — default 5;
    `forced_logout_storm_window(Duration)` / `forced_logout_window` — default
    60 s.
  - `login_timeout(Option<Duration>)` — default 30 s.
  - `logout_timeout(Duration)` — default 2 s.
  - `transient_login_code`, `fatal_login_code`, plural setters; fatal codes
    win over transient codes for the same code.
  - `classify_login_error(&RithmicError) -> LoginFailure` (`Fatal` /
    `Transient`). Defaults: connection failures, closed, send failed, heartbeat
    timeout, forced logout, empty response, and timeout are **transient**;
    `RequestRejected` is **fatal** unless its code is listed transient;
    protocol/invalid-argument/no-trade-route/login-conflict/exhausted are
    **fatal**.
- `SupervisorEvent` (`ReconnectEvent`, `ConnectionEvent` aliases):
  - `Connected { plant, attempt }`
  - `Disconnected { plant, error, attempt }`
  - `Reconnecting { plant, attempt, delay }`
  - `Fatal { plant, error }`
- `SupervisorStats` (`ReconnectStats`, `ConnectionStats`): `status`
  (`SupervisorStatus` = Idle/Connected/Reconnecting/Fatal/Stopped),
  `is_connected`, `connects_total`, `reconnects_total`, `disconnect_count`,
  `reconnect_attempts`, `failed_reconnect_attempts`, `login_failures`,
  `forced_logouts`, `fatal_errors`, `consecutive_failures`,
  `last_connected_at`, `last_disconnected_at`, `last_error`; convenience
  `connect_count()`, `reconnect_count()`, `disconnects()`,
  `reconnect_failures()`, `is_reconnecting()`, `is_fatal()`.
- `SupervisorShared` (`ReconnectSupervisor` alias): shared lifecycle state
  with `is_connected()`, `stats()`, `health()`, `subscribe_events()`,
  `record_lag(skipped)`.

Every plant type and handle exposes:

```rust
fn is_connected(&self) -> bool;
fn supervisor_stats(&self) -> SupervisorStats; // alias stats()
fn subscribe_events(&self) -> broadcast::Receiver<SupervisorEvent>;
fn health(&self) -> PlantHealthSnapshot;
fn record_lag(&self, skipped: u64);            // on handles
```

Opt-in constructors on each plant (`RithmicTickerPlant`, `RithmicOrderPlant`,
`RithmicPnlPlant`, `RithmicHistoryPlant`):

```rust
Plant::connect_with_supervisor(&config, ConnectStrategy::Simple, policy).await
```

Aliases: `connect_supervised`, `connect_with_policy`, `connect_with_reconnect`.
`connect` itself keeps v4.0.0 behavior exactly.

### 2.2 Behavior requirements

- **Per-plant isolation.** Each plant actor owns its own reconnect loop,
  policy state, shared counters, subscription registry and event channel. A
  ticker reconnect must never block the order plant or PnL plant.
- **Single-flight reconnect.** Only the plant actor runs reconnects; there is
  never more than one reconnect attempt or login in flight per plant.
- **Log out the old socket before a new login.** On any reconnect, the actor
  sends `RequestLogout` (template 12) and a WebSocket close on the old sink,
  waits boundedly (`logout_timeout`) for `ResponseLogout` or close, and only
  then opens the new socket and sends the new login. This respects the
  provider's **3-session cap** and prevents a half-dead old session from
  colliding with the new one. A dead socket fails fast; a live one gets a
  bounded best-effort logout.
- **Subscription registry + replay.** Successful subscriptions are recorded
  and replayed after the new login is ready. Rejected acknowledgements are not
  recorded; replay rejections are logged, not fatal.
  - Ticker: market-data per `(symbol, exchange)` with combined `MarketData`
    bits (subscribe OR, unsubscribe remove; entry dropped at 0 bits),
    depth-by-order subscriptions, by-underlying subscriptions
    `(underlying, exchange, expiration_date)` with combined bits, and
    front-month update subscriptions (`need_updates = true`).
  - Order: subscribed order-update accounts and bracket-update accounts.
    Login-scoped state (login info/scope, trade-route cache) is cleared on a
    new connection and reloaded by `after_login`; only the subscription
    registries survive. Route cache is rebuilt from the new login.
  - PnL: subscribed accounts; unsubscribe removes the account.
  - History: live bar subscriptions are not replayed by the current registry;
    historical `load_*` calls are request/response and may be retried by the
    caller after reconnect.
- **Fatal vs transient login handling.** Automatic re-login failures are
  classified with `ReconnectPolicy::classify_login_error`. A fatal rejection
  stops supervision, closes the old socket, emits `SupervisorEvent::Fatal`,
  sets status `Fatal`, and returns `RithmicError` to pending callers. A
  transient failure (connection/timeout, or an allow-listed rejection code)
  backs off and retries.
- **`ForcedLogout` storm handling.** Forced logouts are counted in the policy
  window. Reaching the threshold emits `Fatal` with
  `RithmicError::ReconnectExhausted` describing the storm and stops; it does
  not reconnect-loop against the server. A single forced logout still emits
  `Disconnected` and triggers reconnect.
- **`ForcedLogout` event ordering.** Existing subscription-channel
  compatibility is preserved: `ForcedLogout` frame, then `ConnectionError`.
  The supervisor additionally emits `Disconnected` and then reconnects or
  `Fatal`.
- **Clean shutdown.** `disconnect()` / `close` / `abort` set an intentional
  stop reason; the supervisor does not reconnect, status becomes `Stopped`,
  `is_connected` becomes false, and the actor exits. Commands sent while
  backing off are not lost silently: shutdown commands are served during the
  backoff sleep, and non-shutdown requests fail `ConnectionClosed`.
- **Attempt budget.** `max_attempts(N)` allows attempts 1..N; exhaustion emits
  `Fatal` with `RithmicError::ReconnectExhausted("...attempt(s)")`.
- **Stable session reset.** If the previous session was connected for at least
  `stable_session_threshold`, consecutive backoff resets before the next
  disconnect.
- **No live-network tests.** Supervisor acceptance is covered by loopback fake
  WebSocket servers in `src/plants/supervisor_tests.rs`: ticker reconnect +
  replay + old-socket logout ordering, PnL reconnect replay, fatal re-login
  classification, event sequence, counters, health timestamps.

---

## 3. P0 — PnL snapshot helpers

### 3.1 Public API

Module `rithmic_rs::plants::pnl_snapshot`; root re-exports:
`AccountSummaryRow`, `PositionRow`, `SnapshotOptions`.

On `RithmicPnlPlantHandle`:

```rust
async fn list_account_summary(&self) -> Result<Vec<AccountSummaryRow>, RithmicError>;
async fn list_account_summary_with_options(
    &self, options: SnapshotOptions,
) -> Result<Vec<AccountSummaryRow>, RithmicError>;
async fn list_positions(&self) -> Result<Vec<PositionRow>, RithmicError>;
async fn list_positions_with_options(
    &self, options: SnapshotOptions,
) -> Result<Vec<PositionRow>, RithmicError>;
```

`SnapshotOptions` builder: `timeout` (default 10 s), `idle_timeout` (default
250 ms), `accept_unspecified_snapshot` (default false).

### 3.2 Behavior

- Send `RequestPnLPositionSnapshot` (template 402) after subscribing to a fresh
  account-filtered receiver; wait for the `ResponsePnLPositionSnapshot`
  (template 403) acknowledgement under the total timeout.
- Collect only `AccountPnLPositionUpdate` (template 451) and
  `InstrumentPnLPositionUpdate` (template 450) frames with
  `is_snapshot = true` (optionally absent when opted in). Live streaming
  updates are ignored.
- **Account summary** returns as soon as at least one account snapshot row is
  collected. **Positions** collects until `idle_timeout` passes with no new
  snapshot frame (there is no protocol end marker).
- **Empty vs timeout distinct.** A snapshot with an account-summary frame but
  zero position frames returns `Ok(vec![])`. A request that reaches the total
  timeout without any snapshot frame returns `Err(RithmicError::Timeout(...))`.
  A server rejection/connection issue returns that error.
- **Serialized.** A per-plant `tokio::sync::Mutex<()>` shared by all cloned
  handles serializes snapshot helpers, preventing the historical **PnL wedge /
  `ConcurrencyError`** from concurrent snapshot collection interleaving rows.
- **Reconnect-mid-request fails cleanly.** A connection issue,
  `ConnectionError`, `HeartbeatTimeout`, `ForcedLogout` or channel close
  returns immediately (`ConnectionClosed`/connection error) and releases the
  lock; it does not wait out the timeout and does not resume a partial
  snapshot across reconnect.
- **Serialized output.** Rows derive `Serialize`/`Deserialize` under the core
  `serde` feature.
- Strings such as `"10000.50"` are parsed to `Option<f64>`; non-numeric strings
  become `None` rather than panicking.

### 3.3 Exact row fields consumed

`AccountSummaryRow` fields: `is_snapshot`, `account_id`, `fcm_id`, `ib_id`,
`fill_buy_qty`, `fill_sell_qty`, `order_buy_qty`, `order_sell_qty`, `buy_qty`,
`sell_qty`, `open_position_pnl`, `open_position_quantity`,
`closed_position_pnl`, `closed_position_quantity`, `net_quantity`,
`excess_buy_margin`, `margin_balance`, `min_margin_balance`,
`min_account_balance`, `account_balance`, `cash_on_hand`, `option_closed_pnl`,
`percent_maximum_allowable_loss`, `option_open_pnl`, `mtm_account`,
`available_buying_power`, `used_buying_power`, `reserved_buying_power`,
`excess_sell_margin`, `day_open_pnl`, `day_closed_pnl`, `day_pnl`,
`day_open_pnl_offset`, `day_closed_pnl_offset`, `open_long_options_value`,
`open_short_options_value`, `closed_options_value`, `option_cash_reserved`,
`rms_account_commission`, `ssboe`, `usecs`, `proto_srvr_rcvd_ssboe`,
`proto_srvr_rcvd_usecs`.

`PositionRow` fields: `is_snapshot`, `account_id`, `fcm_id`, `ib_id`, `symbol`,
`exchange`, `product_code`, `instrument_type`, `fill_buy_qty`,
`fill_sell_qty`, `order_buy_qty`, `order_sell_qty`, `buy_qty`, `sell_qty`,
`avg_open_fill_price`, `day_open_pnl`, `day_closed_pnl`, `day_pnl`,
`day_open_pnl_offset`, `day_closed_pnl_offset`, `mtm_security`,
`open_position_pnl`, `open_position_quantity`, `closed_position_pnl`,
`closed_position_quantity`, `net_quantity`, `open_long_options_value`,
`open_short_options_value`, `closed_options_value`, `option_cash_reserved`,
`ssboe`, `usecs`, `proto_srvr_rcvd_ssboe`, `proto_srvr_rcvd_usecs`.

Conversion: `From<&AccountPnLPositionUpdate>` and
`From<&InstrumentPnLPositionUpdate>` are public.

---

## 4. P0 — Order routing and fill confirmation

### 4.1 Trade routes

Existing login-time route load/cache and `trade_route_for(exchange)` remain
authoritative. Add alias `resolve_trade_route(exchange)`. The cache is rebuilt
on supervisor reconnect after the new login loads routes. A `TradeRoute`
(template 350) update is applied by the caller via `record_trade_route`
(also done automatically by the Python client watcher). Unroutable exchanges
still fail with `RithmicError::NoTradeRoute` listing cached exchanges and send
nothing.

### 4.2 Order state tracker

Module `rithmic_rs::plants::order_state`; root re-exports: `OrderState`,
`OrderStateTracker`, `FillOutcome`, `FillConfirmation`, `ConfirmOptions`,
`OrderQueryOptions`, `AccountLoginInfo`, `classify_fill`.

`OrderState` fields: `basket_id`, `exchange_order_id`, `original_basket_id`,
`account_id`, `fcm_id`, `ib_id`, `user_tag`, `symbol`, `exchange`,
`trade_route`, `transaction_type`, `side`, `price_type`, `order_type`,
`quantity`, `filled_quantity`, `remaining_quantity`, `cancelled_quantity`,
`avg_fill_price`, `last_fill_price`, `price`, `trigger_price`, `status`
(`OrderStatus`), `raw_status`, `notify_type`, `completion_reason`,
`reject_reason`, `is_snapshot`, `ssboe`, `usecs`, `sequence_number`,
`update_count`, `rithmic_seen`, `exchange_seen`.

`OrderStateTracker` methods:
- `apply_response(&RithmicResponse) -> bool`, `apply_message`,
  `apply_rithmic_notification`, `apply_exchange_notification`.
- Merges partial notifications by `basket_id` / `exchange_order_id` /
  original id / unique registered `user_tag`; preserves fields omitted by a
  later frame; exchange fills use `total_fill_size_64` when present, else add
  `fill_size_64`; Rithmic totals use max; `avg_fill_price` / `last_fill_price`
  merge; rejections from `ExchangeOrderNotification::Reject`, status
  `rejected`, or `LinkOrdersFailed` capture `text`/`report_text`/`remarks`.
- `get_order(&str) -> Option<&OrderState>` resolves basket id, exchange order
  id, or original basket id. `orders()`, `iter()`, `len()`, `is_empty()`,
  `register_order`, `find_by_user_tag`, `set_basket_id`.
- `show_orders` (template 320) replays open orders as notification frames on
  the subscription stream; feed those frames into the tracker or use
  `refresh_order_tracker`.

`RithmicOrderPlantHandle::get_order(order_id)` / `get_order_with_options`
(template/components): creates a fresh account-filtered receiver, optionally
calls `show_orders`, applies notifications until the requested id appears or
the idle/deadline expires; returns `Option<OrderState>`. `refresh_order_tracker`
updates a caller-owned tracker from `show_orders`.

### 4.3 `submit_market_and_confirm`

```rust
async fn submit_market_and_confirm(&self, order: RithmicOrder)
    -> Result<FillConfirmation, RithmicError>;
async fn submit_market_and_confirm_with_options(
    &self, order: RithmicOrder, options: ConfirmOptions,
) -> Result<FillConfirmation, RithmicError>;
async fn submit_market_and_confirm_timeout(
    &self, order: RithmicOrder, timeout: Duration,
) -> Result<FillConfirmation, RithmicError>;
```

`ConfirmOptions` defaults: `timeout` 5 s, `cancel_grace` 2 s,
`cancel_on_timeout` false, `ensure_subscribed` true,
`reconcile_show_orders` true, `reconcile_grace` 500 ms.

Semantics:
1. Force `price_type = Market`, clear `price` and `trigger_price`, validate;
   assign a `user_tag` if empty (used only for correlation, never for
   credentials).
2. Optionally subscribe to order updates (required to observe fills).
3. `place_order`; a response `error` produces
   `FillOutcome::Rejected` with `reject_reason` (not a transport `Err`).
   Transport/argument/route failures return `Err`, before/without pretending an
   order exists.
4. Extract `basket_id` from `ResponseNewOrder`; register initial state; merge
   `RithmicOrderNotification` and `ExchangeOrderNotification` frames.
5. **Outcomes:**
   - `Full`: filled quantity >= requested quantity.
   - `Partial`: non-zero fill below requested, including partial fill then
     terminal/timeout/cancel.
   - `Rejected`: status rejected / reject notification / `reject_reason`.
   - `Cancelled`: cancelled status, `completion_reason = "C"`, or **the
     zero-fill `complete` trap** (status `complete` with 0 filled) — never
     reported as `Full`.
   - `Timeout`: no terminal outcome before deadline (unless cancel was confirmed
     and produced a cancel terminal state). `timed_out` and `cancel_requested`
     fields record details.
6. At deadline, optionally calls `show_orders` and consumes replayed snapshot
   notifications for `reconcile_grace`, then optionally sends
   `cancel_order` for a working `basket_id` and waits `cancel_grace`.
7. A connection issue after submission returns `Err`; the order may still be
   working, so callers reconcile with `get_order`/`show_orders` before
   replacing it.

`FillConfirmation` fields: `outcome`, `order`, `requested_quantity`,
`filled_quantity`, `remaining_quantity`, `avg_fill_price`, `order_id`,
`exchange_order_id`, `reject_reason`, `completion_reason`, `timed_out`,
`cancel_requested`; helpers `is_full`, `is_partial`, `is_rejected`,
`is_cancelled`, `is_timeout`, `timed_out()`, `is_zero_fill`.

### 4.4 Account login-info helper

`RithmicOrderPlantHandle::get_account_login_info()` (aliases
`account_login_info`, `login_info`) calls `get_login_info` (template 300),
converts `ResponseLoginInfo` (template 301) into `AccountLoginInfo`:
`user`, `fcm_id`, `ib_id`, `first_name`, `last_name`, `email_address`,
`user_type`, `user_type_name`, `order_copy_status`, `country_code`,
`state_code`, `tp_max_session_count`, `op_max_session_count`.
Rejections return `Err`.

---

## 5. P0 — History helper

Module `rithmic_rs::plants::history_window`; root re-exports:
`NormalizedBar`, `TimeBarsWindow`, `TimeBarsWindowOptions`,
`check_instrument_type`, `daily_date_window`, `unix_seconds_to_yyyymmdd`,
`unix_to_yyyymmdd`, `yyyymmdd_to_unix`, `is_yyyymmdd`.

On `RithmicHistoryPlantHandle`:

```rust
async fn load_time_bars_window(
    &self, symbol: impl Into<String>, exchange: impl Into<String>,
    bar_type: TimeBarType, bar_type_period: i32, start: i32, end: i32,
) -> Result<Vec<NormalizedBar>, RithmicError>;

async fn load_time_bars_window_with_options(
    &self, symbol: impl Into<String>, exchange: impl Into<String>,
    bar_type: TimeBarType, bar_type_period: i32, start: i32, end: i32,
    options: TimeBarsWindowOptions,
) -> Result<TimeBarsWindow, RithmicError>;
```

`TimeBarsWindowOptions`: `max_pages` (default 64), `idle_timeout` (per page,
default 30 s; alias `page_timeout`), `instrument_type`,
`expected_instrument_type`, `resume_bars` (default true), `allow_partial`
(default false).

Behavior:
- Validate symbol/exchange non-empty, period >= 1, window ordered.
- **Daily-date conversion.** For `DailyBar`/`WeeklyBar`, bounds may be
  `YYYYMMDD` or Unix seconds; Unix bounds are converted to UTC `YYYYMMDD`.
  `unix_to_yyyymmdd` / `yyyymmdd_to_unix` implement the civil-date conversion
  without adding `chrono`.
- **Pagination.** Each page requests `[page_start, end]` with `resume_bars`;
  the newest marker becomes the next page start (overlapping boundary bar is
  deduplicated by marker in a `BTreeMap`). Stop when the next marker would pass
  the window end, when a page adds no new marker, on `idle_timeout`
  (`timed_out = true`), or on `max_pages` (`truncated = true`).
  `load_time_bars_window` maps `timed_out`/`truncated` to
  `RithmicError::Timeout`; `with_options` exposes partial flags.
- **Normalized bars.** `NormalizedBar`: `symbol`, `exchange`, `bar_type`
  (`Option<TimeBarType>`), `period`, `marker` (raw Rithmic int), `timestamp`
  (Unix seconds; daily/weekly markers converted from `YYYYMMDD` at 00:00 UTC),
  `open`, `high`, `low`, `close`, `volume`, `num_trades`, `bid_volume`,
  `ask_volume`, `settlement_price`, `is_daily_date()`. End markers with no
  marker are skipped. Response errors propagate (connection issues included).
- **Instrument-type check.** `check_instrument_type(actual, expected)`
  case-insensitively normalizes separators; supports `|`/`,` lists;
  `"future"` accepts `"Future"`, `"Continuous Future"`, `"Future Spread"` and
  rejects containing `"option"`; `"option"` matches options. In options, if
  `expected_instrument_type` is set the actual `instrument_type` must also be
  set; `validate_instrument_info(&InstrumentInfo)` copies the actual type from
  ticker reference data (`get_instrument_info`).

---

## 6. P0 — Python bindings (`rithmic-rs-python/`)

Separate crate `rithmic-rs-python/` (PyO3 0.23 + maturin) outside the core:

- `Cargo.toml`: `rithmic-rs = { path = ".." }`, `pyo3 = { version = "0.23.4",
  features = ["extension-module"] }`, `tokio` multi-thread runtime.
- `pyproject.toml`: maturin mixed layout, module
  `rithmic_rs._core`, python source `python/`.
- `python/rithmic_rs/__init__.py`: async shim wrapping the blocking extension
  methods with `asyncio.to_thread` so calls never block the event loop;
  binds the running loop and delivers callbacks via
  `loop.call_soon_threadsafe`. Exposes `RithmicClient`, `TickerPlant`,
  `OrderPlant`, `PnlPlant`, `HistoryPlant`, enums, data objects, and
  `RithmicException` (alias `RithmicError`).
- Blocking Rust methods release the GIL with `py.allow_threads` and run on one
  shared Tokio runtime. `repr(client)` redacts the password.
- Watchers run on the Tokio runtime: ticker updates, order updates (also
  applying `TradeRoute` updates and feeding `OrderStateTracker`), PnL updates,
  history updates, and supervisor events per plant. Callback payloads are
  `MessageEvent` objects with top-level `plant`, `message_type`, `request_id`,
  `source`, `is_update`, `has_more`, `multi_response`, `has_error`, `error`,
  `rp_code`, and a `data` dict also accessible through attributes and
  `event["field"]`.
- Callback kinds: `"ticker"`/`"update"`/`"market_data"`, `"order"`/
  `"order_update"`/`"fill"`, `"pnl"`/`"pnl_update"`, `"history"`/`"bar"`,
  `"supervisor"`/`"event"`, and `"all"`. `set_event_loop(loop)` makes delivery
  asyncio-safe.

### 6.1 `RithmicClient` API

Constructor / `from_env(env="demo")`:

`user, password, url, beta_url, app_name, app_version` (required unless loaded
from `RITHMIC_{DEMO,LIVE,TEST}_*` / `RITHMIC_APP_*`), optional `system_name`,
`account_id`, `fcm_id`, `ib_id`, `env="demo"`, `reconnect=true`,
`max_attempts`, `initial_backoff_ms=500.0`, `max_backoff_ms=60000.0`,
`jitter=0.25`, `stable_session_threshold_secs=30.0`,
`forced_logout_storm_threshold`, `login_timeout_secs`, `event_loop`.
Also accepts a `config` object/dict and `account` object/dict.

Sync: `is_connected(plant=None|"ticker"|"order"|"pnl"|"history"|"all")`,
`health(plant="ticker")`, `stats(plant)`, `supervisor_stats(plant)`,
`tracked_order(id)`, `tracked_orders()`, `register_callback(kind, fn)`,
`clear_callbacks(kind=None)`, `set_event_loop(loop)`,
`protocol_constants()` (`{"protocol_version":"0.90.0.0","template_version":"5.55"}`).

Async (via `asyncio.to_thread`): `login`/`connect`/`start` (ticker always; order
and PnL when account fields are non-empty), `login_ticker`, `login_order`,
`login_pnl`, `login_history`, `disconnect`/`shutdown`/`close`.

Ticker methods: `subscribe(symbol, exchange, feeds)`, `unsubscribe`,
`subscribe_depth_by_order_update`, `unsubscribe_depth_by_order_update`,
`get_depth_by_order_snapshot`, `get_system_info`, `get_reference_data`,
`get_instrument_info`, `get_front_month_contract`, `front_month_symbol`,
`search_symbols`, `get_product_codes`, `get_tick_size_type_table`,
`get_volume_at_price`, `get_auxilliary_reference_data`,
`subscribe_by_underlying`, `unsubscribe_by_underlying`. `feeds` accepts
`MarketData` flags, ints, names, comma/pipe strings, or iterables.

Order methods: `subscribe_order_updates`, `subscribe_bracket_updates`,
`place_order(order_or_kwargs)`, `place_bracket_order`,
`place_oco_order`, `modify_order`, `cancel_order(order_id_or_mapping)`,
`cancel_all_orders`, `show_orders`, `get_order(order_id)`,
`tracked_order(s)`, `submit_market_and_confirm(order_or_kwargs,
timeout_secs=5.0, cancel_on_timeout=False, cancel_grace_secs=2.0,
ensure_subscribed=True, reconcile_show_orders=True, reconcile_grace_secs=0.5)`,
`trade_route_for`/`resolve_trade_route`, `get_login_info`,
`get_account_login_info`, `get_account_list`, `get_account_rms_info`,
`get_product_rms_info`, `show_brackets`, `show_bracket_stops`,
`exit_position(symbol=None, exchange=None)`, `link_orders(basket_ids)`,
`get_user_info`, `get_user_entitlements`, `show_fill_history`,
`load_fill_history`, `show_order_history_dates`,
`show_order_history_summary`, `show_order_history_detail`,
`show_order_history`, `modify_order_reference_data`, `replay_executions`.

PnL methods: `list_account_summary(timeout_secs=None, idle_timeout_secs=None)`,
`list_positions(...)`, `get_pnl_position_snapshot`, `subscribe_pnl_updates`,
`unsubscribe_pnl_updates`.

History methods: `load_time_bars_window(symbol, exchange, bar_type, period,
start, end, max_pages=64, idle_timeout_secs=30.0, instrument_type=None,
expected_instrument_type=None, allow_partial=False)` returning normalized bars
(raises on timeout/truncation unless `allow_partial`), `load_time_bars`,
`load_time_bars_all`, `load_ticks_all`.

### 6.2 Data-object field mappings

Python classes mirror the Rust structs 1:1 and implement attributes,
`as_dict()`/`to_dict()`, `__getitem__`, and `keys()`:

- `AccountSummaryRow` — §3.3 fields; `order` absent; numbers parsed to float.
- `PositionRow` — §3.3 fields.
- `OrderState` — §4.2 fields; `side` string (`BUY`/`SELL`), `status` lowercase
  `OrderStatus` string.
- `FillConfirmation` — §4.3 fields; `outcome` one of `full`, `partial`,
  `rejected`, `cancelled`, `timeout`; `is_full`/`is_partial`/`is_rejected`/
  `is_cancelled`/`is_timeout`/`is_zero_fill`.
- `NormalizedBar` — §5 fields + `is_daily_date`.
- `AccountLoginInfo` — §4.4 fields.
- `InstrumentInfo` — `symbol`, `exchange`, `exchange_symbol`, `name`,
  `product_code`, `instrument_type`, `underlying`, `currency`,
  `expiration_date`, `tick_size`, `point_value`, `is_tradable`,
  `price_precision()`.
- `PlantHealth` — timestamps as `*_ms` (Unix ms) + `connected`,
  `messages_received`, `pings_sent`, `pongs_received`, `heartbeats_sent`,
  `heartbeats_received`, `lag_events`, `lagged_messages`, `is_stale(max_age_secs)`.
- `SupervisorStats` — §2.1 fields with `status` lowercase string.
- `MessageEvent` — message fields through attributes/`["field"]`; common
  ticker/order/PnL/bar/trade-route/login-info/reference-data fields are mapped
  by `build_message_fields`, unknown frames expose `debug`.

Python enums (`str, Enum`): `OrderSide`, `OrderType`, `TimeInForce`,
`OrderStatus`, `TimeBarType`, `FillOutcome`, `LoginFailure`,
`EntitlementKind`, `PlaybackKind`; `MarketData(IntFlag)` with protocol bit
values; `RithmicError` alias of `RithmicException`.

---

## 7. P1 — Operational hardening and protocol verification

### 7.1 Read-only protocol probe

`examples/protocol_probe.rs` connects with `ConnectStrategy::Simple`, logs in
to the configured gateway (Demo/Live/Test/Test or Lucid via environment),
prints the `ResponseLogin::template_version`, compares it to
`PROBE_TEMPLATE_VERSION` (default `"5.55"`), calls read-only
`get_system_info` and `get_reference_data`, reports health counters, then
disconnects. It places no orders and accepts no agreements.

**Acceptance item:** verify protocol `0.90.0.0` / template `5.55` against
Lucid. The historical Python bridge logs in with template `3.9`; the probe
must explicitly display both the server-echoed template and the mismatch error
if the echo differs, and exit non-zero on mismatch. `protocol_constants()` in
the Python bindings exposes the expected `0.90.0.0` / `5.55`.

### 7.2 Credential redaction

- `RithmicConfig` `Debug` prints `password: "[REDACTED]"` (tested).
- No trace/log logs config, login requests or passwords.
- `protocol_probe` logs only system name and template/health metadata.
- Python `RithmicClient.__repr__` redacts password; callback/error strings do
  not include credentials.

### 7.3 Plant health timestamps

`PlantHealth` (public in `health` module; snapshot via `handle.health()` /
`plant.health()` on ticker, order, PnL, history, repository) tracks:
`connected`, `last_connected_at`, `last_disconnected_at`, `last_message_at`,
`last_binary_frame_at`, `last_pong_at`, `last_ping_sent_at`,
`last_heartbeat_sent_at`, `last_heartbeat_reply_at`, plus counters
`messages_received`, `pings_sent`, `pongs_received`, `heartbeats_sent`,
`heartbeats_received`, `lag_events`, `lagged_messages`.
`PlantHealthSnapshot::is_stale(max_age)` / `is_stream_wedged` and
`time_since_last_message()` detect a TCP connection whose application stream
has stopped producing frames. Timestamps are updated by the actor on every raw
frame/ping/pong/heartbeat send/reply without changing protocol behavior.

### 7.4 Lag handling

- Existing `broadcast` receivers still surface `RecvError::Lagged(n)`.
- `PlantHealth::record_lag(n)` increments `lag_events` and `lagged_messages`;
  all handles expose `record_lag(n)` and the Python watchers call it when
  their receivers lag. Snapshot collectors also record lag.
- `SupervisorStats` and `PlantHealth` make missed-update pressure visible next
  to connection timestamps. Consumers treat lag as a resync trigger
  (`show_orders`, positions snapshot) rather than silently continuing.
- The supervisor's own lifecycle state is actor-local and not carried on the
  lossy broadcast channel, so a `Lagged` receiver cannot lose `Connected` /
  `Fatal` state transitions; late subscribers can read `stats()`/`health()`.

---

## 8. Tests and quality gates

Core gates (CI matches `.github/workflows/ci.yml`):

```sh
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo clippy --all-targets --all-features -- -D warnings
cargo test
cargo test --all-targets --all-features
cargo doc --no-deps --all-features   # RUSTDOCFLAGS=-D warnings
```

Python crate gate:

```sh
cargo check --manifest-path rithmic-rs-python/Cargo.toml
maturin build --manifest-path rithmic-rs-python/Cargo.toml --release
python -m pytest ...  # consumer side; local checks must not contact Rithmic
```

Local environment note: this workspace has no `pkg-config` binary; OpenSSL
headers/libs are at `/usr/include` and `/usr/lib/x86_64-linux-gnu`, so local
runs use:

```sh
OPENSSL_LIB_DIR=/usr/lib/x86_64-linux-gnu \
OPENSSL_INCLUDE_DIR=/usr/include \
cargo test --offline --all-targets
```

Test assets in this fork:

- Pure unit tests for policy backoff/jitter/login classification, health
  snapshots, PnL row parsing, order tracker merge/classification, date
  conversion, bar normalization, pagination/date/instrument checks, route
  cache, and registry behavior.
- `src/plants/supervisor_tests.rs`: loopback fake WebSocket servers covering:
  - ticker supervised reconnect: old-socket `RequestLogout` (12) before new
    login (10), subscription replay (100), event sequence Connected →
    Disconnected → Reconnecting → Connected, counters, health timestamps;
  - PnL supervised reconnect and subscription replay (400);
  - fatal re-login rejection → `Fatal` event, no reconnect, counters;
  - PnL snapshot normal/empty/timeout/disconnect-mid-request/serialization;
  - `submit_market_and_confirm` full fill, zero-fill `complete` cancel trap,
    and typed account login-info helper.
- No test reaches a live Rithmic endpoint; no test submits an order to a real
  exchange.

---

## 9. Upstream PR process (suggested 3-PR split)

Keep the fork additive and reviewable; split into three PRs against upstream
`main` in this order, rebasing each on the previous:

1. **PR 1 — Supervisor + operational telemetry.**
   `supervisor.rs`, `reconnect.rs`, `health.rs`, actor/core/kind hooks,
   subscription registries and replay for ticker/order/PnL, handle/plant
   lifecycle methods, supervisor fake-server tests, `protocol_probe.rs`,
   credential-redaction and lag-health tests.
2. **PR 2 — Typed trading helpers.**
   `pnl_snapshot.rs` + PnL helpers/lock, `order_state.rs` + order
   lookup/confirmation/login-info helpers, `history_window.rs` +
   `util/date.rs` + history helpers, unit and loopback tests, docs.
3. **PR 3 — Python bindings and handover docs.**
   Separate `rithmic-rs-python/` crate (`Cargo.toml`, `pyproject.toml`,
   `src/lib.rs`, `python/rithmic_rs/__init__.py`, README) and this
   specification. Core crate remains free of PyO3 dependencies.

Before each PR: run fmt, clippy with `-D warnings` (default and all-features),
tests with all-features, docs with `-D warnings`; confirm no public v4.0.0
signatures changed and no new `unsafe`. If shipping fork-only changes in one
branch instead, still make three commits matching this split so upstream can
cherry-pick independently.

---

## 10. Definition of Done checklist

- [x] Additive/opt-in: existing constructors and single-connection behavior
      unchanged; edition 2024, MSRV 1.85, `native-tls`, no core `unsafe`.
- [x] `ReconnectPolicy` (backoff + jitter, max attempts, stable reset,
      fatal/transient login classification, forced-logout storm policy).
- [x] Supervisor per plant: single-flight, logout old socket before new login,
      subscription registry + replay for ticker/order/PnL, `ForcedLogout`
      storm stop, clean shutdown even during backoff.
- [x] Lifecycle events `Connected`/`Disconnected`/`Reconnecting`/`Fatal`,
      `is_connected`, counters/stats, health timestamps and lag counters.
- [x] PnL `AccountSummaryRow`/`PositionRow`, `list_account_summary` /
      `list_positions`, options timeout/idle, empty vs timeout distinct,
      per-plant serialization, reconnect-mid-request fast failure, serde rows.
- [x] Order route resolve/cache preserved and reconnect-reloaded, tracker
      merging Rithmic/Exchange notifications + `show_orders`, `get_order`
      lookup by basket/exchange id, `submit_market_and_confirm` with
      full/partial/reject/timeout/cancel and zero-fill complete trap,
      `AccountLoginInfo` helper.
- [x] History `load_time_bars_window` pagination with `max_pages` /
      `idle_timeout`, daily-date conversion, normalized bars, instrument-type
      check.
- [x] Separate PyO3 `rithmic-rs-python` crate exposing async-safe
      `RithmicClient`/plant/enums/callbacks and data-object mappings.
- [x] Read-only `protocol_probe` example verifies 0.90.0.0/template 5.55
      against Lucid (documented acceptance item; legacy library used 3.9).
- [x] Credential redaction, plant health timestamps, lag handling.
- [x] Loopback tests cover supervisor reconnect/order/logout ordering, fatal
      login, PnL snapshot semantics, order confirmation, history helpers,
      policy/state pure logic; no live network in tests.
- [x] Handover specification + Appendix A call-site mapping.

---

## Appendix A — Call-site mapping for the Python trading stack

The consuming repository's Python modules are mapped to the bindings above.
Each call site uses the `RithmicClient` async shim (`await ...`) or the sync
health/stats/callback methods; objects support both attribute and mapping
access.

### A.1 `pipeline.py`

| Call site | Required API | Fields / semantics |
|---|---|---|
| Client construction/startup | `RithmicClient.from_env(env)` or `RithmicClient(user=..., password=..., url=..., beta_url=..., app_name=..., app_version=..., system_name=..., account_id=..., fcm_id=..., ib_id=..., reconnect=True, ...)` | No secrets in logs/repr; optional reconnect policy knobs (`max_attempts`, `initial_backoff_ms`, `max_backoff_ms`, `jitter`, `forced_logout_storm_threshold`, `login_timeout_secs`). |
| Register stream handlers | `client.register_callback("ticker", fn)`, `("order", fn)`, `("pnl", fn)`, `("supervisor", fn)` | Callback is scheduled on the asyncio loop (`call_soon_threadsafe`); payload is `MessageEvent`/dict with `plant`, `message_type`, `is_update`, `has_error`, `error`, and `data` fields. No credential payloads. |
| Login all plants | `await client.login()` / `connect()` / `start()` (or `login_ticker`/`login_order`/`login_pnl`) | Ticker + order + PnL when account configured; checks `client.is_connected("all")`; supervisor reconnects independently per plant. |
| Ticker subscription | `await client.subscribe(symbol, exchange, MarketData.LAST_TRADE \| MarketData.BBO)` (also `subscribe_depth_by_order_update`, `subscribe_by_underlying`, `get_depth_by_order_snapshot`) | `feeds` accepts IntFlag/int/string/iterable; successful subscriptions replayed after reconnect. |
| Ticker callbacks | `MessageEvent` consumed on ticker callback | `LastTrade`: `symbol`, `exchange`, `trade_price`, `trade_size_64`, `aggressor`, `volume`, `ssboe`, `usecs`, `trade_time`; `BestBidOffer`: `bid_price`, `bid_size_64`, `ask_price`, `ask_size_64`, `ssboe`, `usecs`; `DepthByOrder`: `depth_price`, `depth_size_64`, `transaction_type`, `update_type`, `sequence_number`. |
| Order/PnL subscription | `await client.subscribe_order_updates()`, `await client.subscribe_pnl_updates()` | Replayed by supervisor; order updates also update client `OrderStateTracker`; `TradeRoute` updates auto-recorded into route cache. |
| Periodic/position snapshot | `rows = await client.list_account_summary(timeout_secs=..., idle_timeout_secs=...)`, `positions = await client.list_positions(...)` (through `client.pnl` view too) | Returns `AccountSummaryRow`/`PositionRow` lists, never the ack. Consumes `account_id`, `account_balance`, `open_position_pnl`, `closed_position_pnl`, `day_pnl`, `net_quantity`, `open_position_quantity`, `closed_position_quantity`, `margin_balance`, `available_buying_power`, `excess_buy_margin`, `symbol`, `exchange`, `product_code`, `instrument_type`, `avg_open_fill_price`. Serialized per plant; distinct empty vs timeout; fails fast on reconnect. |
| Health/watchdog check | `client.health("ticker")`, `client.stats("ticker")`, `health.is_stale(max_age_secs)` | `connected`, `*_at_ms`, `messages_received`, `lag_events`, `lagged_messages`, `status`, `connects_total`, `reconnects_total`, `disconnect_count`, `login_failures`, `forced_logouts`, `fatal_errors`. |
| Shutdown | `await client.disconnect()` / `shutdown()` / `close()` | Clean logout/close with timeout then abort fallback; no reconnect; watchers exit. |

### A.2 `live/plant.py`

| Call site | Required API | Fields / semantics |
|---|---|---|
| Live plant construction | `RithmicClient(..., reconnect=True, ...)` with config/account/env | Three-plant runtime constraint: at most one ticker/order/PnL session per client; supervisor logs out old socket before new login for the provider's 3-session cap. |
| Loop binding | `client.set_event_loop(loop)` or automatic `asyncio.get_running_loop()` inside async calls; `register_callback` | Ensures callbacks fire on the live event loop, never another thread's loop. |
| Lifecycle events | supervisor callback payload | `type`: `connected`/`disconnected`/`reconnecting`/`fatal`; `plant`; `attempt`; `error`; `delay_secs`. On `fatal` live/plant stops retries and reports fatal. On `connected` attempt >0 replayed subscriptions are active. |
| Connection checks | `client.is_connected("ticker"|"order"|"pnl"|"history"|"all")`, `client.supervisor_stats(plant)` | `is_connected`, `status`, `reconnects_total`, `consecutive_failures`, `last_error`. |
| Ticker feed | `await client.subscribe(symbol, exchange, feeds)`, `await client.unsubscribe(...)` | Rejected subscription raises `RithmicException`; replay happens internally on reconnect. |
| Order feed / route | `await client.subscribe_order_updates()`, `await client.subscribe_bracket_updates()`, `await client.trade_route_for(exchange)` / `resolve_trade_route(exchange)` | Order callback fields include `basket_id`, `exchange_order_id`, `status`, `notify_type`, `total_fill_size_64`, `avg_fill_price`, `completion_reason`, `text`; `TradeRoute` fields `exchange`, `trade_route`, `is_default`, `status`. |
| PnL feed | `await client.subscribe_pnl_updates()`, `await client.unsubscribe_pnl_updates()` | Callback `AccountPnLPositionUpdate`/`InstrumentPnLPositionUpdate` fields mapped (`account_balance`, `open_position_pnl`, `day_pnl`, `net_quantity`, `symbol`, `avg_open_fill_price`, ...). Snapshot helpers are not called concurrently from the live loop (client lock serializes anyway). |
| Wedged-stream detection | `health = client.health(plant)`; `health.last_message_at_ms`, `last_binary_frame_at_ms`, `last_pong_at_ms`, `last_heartbeat_reply_at_ms`, `is_stale(...)` | A stale connected socket is detectable before ping timeout; `stats().forced_logouts`/`fatal_errors` expose reconnect health. |

### A.3 `web_panel.py`

| Call site | Required API | Fields / semantics |
|---|---|---|
| Status panel | `client.is_connected(plant)`, `client.stats(plant)` | `status`, `is_connected`, `connects_total`, `reconnects_total`, `disconnect_count`, `reconnect_attempts`, `failed_reconnect_attempts`, `login_failures`, `forced_logouts`, `fatal_errors`, `consecutive_failures`, `last_connected_at_ms`, `last_disconnected_at_ms`, `last_error`. |
| Health panel | `client.health(plant)` | `connected`, `last_connected_at_ms`, `last_disconnected_at_ms`, `last_message_at_ms`, `last_binary_frame_at_ms`, `last_pong_at_ms`, `last_ping_sent_at_ms`, `last_heartbeat_sent_at_ms`, `last_heartbeat_reply_at_ms`, `messages_received`, `pings_sent`, `pongs_received`, `heartbeats_sent`, `heartbeats_received`, `lag_events`, `lagged_messages`, `is_stale(secs)`. |
| Account/position panel | `await client.list_account_summary(...)`, `await client.list_positions(...)` | Full §3.3 fields; `as_dict()` for JSON responses; `None` represented as Python `None`. |
| Orders panel | `await client.show_orders()`, `await client.get_order(id)`, `client.tracked_orders()`, `client.tracked_order(id)` | `OrderState` fields: `basket_id`, `exchange_order_id`, `user_tag`, `symbol`, `exchange`, `quantity`, `filled_quantity`, `remaining_quantity`, `avg_fill_price`, `status`, `raw_status`, `completion_reason`, `reject_reason`, `is_snapshot`, `ssboe`, `usecs`. `get_order` refreshes via `show_orders`; `tracked_orders` is the live merged map. |
| Login/account identity | `await client.get_account_login_info()` | `user`, `fcm_id`, `ib_id`, `first_name`, `last_name`, `email_address`, `user_type`, `user_type_name`, `order_copy_status`, `tp_max_session_count`, `op_max_session_count`. |
| Protocol/version badge | `client.protocol_constants()`, `_core.protocol_constants()` | `protocol_version = "0.90.0.0"`, `template_version = "5.55"`. |
| Manual refresh actions | `await client.show_brackets()`, `show_bracket_stops()`, `get_account_rms_info()`, `get_product_rms_info()`, `show_fill_history(...)`, `load_fill_history(...)` | Returned `MessageEvent` list with `has_error`/`error`/`rp_code` and mapped fields; panel must surface `has_error` rather than treating `Ok` as success. |

### A.4 `ingestion/backfill.py`

| Call site | Required API | Fields / semantics |
|---|---|---|
| Instrument validation | `info = await client.get_instrument_info(symbol, exchange)`; or `validate_instrument_type(actual, expected)` | `symbol`, `exchange`, `product_code`, `instrument_type`, `available`, `is_tradable`, `tick_size`, `point_value`, `price_precision()`. Reject options for futures-only backfill (`check_instrument_type`: `"Future"` rejects `"Option"`/`"Future Option"`). |
| Window load | `bars = await client.load_time_bars_window(symbol, exchange, TimeBarType.MinuteBar, period, start, end, max_pages=..., idle_timeout_secs=..., instrument_type=info.instrument_type, expected_instrument_type="Future", allow_partial=False)` | Returns `NormalizedBar` list; pagination deduplicates overlap; raises `RithmicException` (core `Timeout`) on page idle timeout/max pages unless partial allowed. Daily/weekly bounds accept Unix seconds or `YYYYMMDD` and convert to UTC date. |
| Normalized bar storage | `NormalizedBar` fields | `symbol`, `exchange`, `bar_type`, `period`, `marker`, `timestamp` (Unix seconds; daily date -> 00:00 UTC), `open`, `high`, `low`, `close`, `volume`, `num_trades`, `bid_volume`, `ask_volume`, `settlement_price`, `is_daily_date`. |
| Raw/large loads | `await client.load_time_bars_all(...)`, `await client.load_ticks_all(...)` | Returns `MessageEvent` list when raw frames are needed; check `has_error`/`error` on every event and verify last bar reaches window end (early server stop is not an exception on raw loaders). |
| Reconnect resilience | Supervisor on history plant; error handling | A mid-page connection loss returns `RithmicException`/`ConnectionClosed`; backfill retries the page/window after reconnect. No partial window is silently returned by `load_time_bars_window` unless `allow_partial=True`. |

### A.5 `manual/carry.py`

| Call site | Required API | Fields / semantics |
|---|---|---|
| Position inspection | `positions = await client.list_positions(timeout_secs=..., idle_timeout_secs=...)`, `await client.list_account_summary(...)` | `PositionRow` (`symbol`, `exchange`, `net_quantity`, `open_position_quantity`, `closed_position_quantity`, `day_pnl`, `open_position_pnl`, `avg_open_fill_price`, `instrument_type`) and `AccountSummaryRow` (`account_balance`, `margin_balance`, `available_buying_power`, `excess_buy_margin`, `net_quantity`, `day_pnl`). |
| Manual close/market order | `confirmation = await client.submit_market_and_confirm(symbol=..., exchange=..., quantity=..., side=..., user_tag=..., timeout_secs=..., cancel_on_timeout=True)` or pass an order mapping/object | Forces market order, confirms via order notifications + optional `show_orders` reconciliation + optional cancel; returns `FillConfirmation`. |
| Confirm semantics | `confirmation.outcome` / `is_full()`, `is_partial()`, `is_rejected()`, `is_cancelled()`, `is_timeout()`, `is_zero_fill()` | `outcome` ∈ `full`, `partial`, `rejected`, `cancelled`, `timeout`; `filled_quantity`, `requested_quantity`, `remaining_quantity`, `avg_fill_price`, `order_id`, `exchange_order_id`, `reject_reason`, `completion_reason`, `timed_out`, `cancel_requested`. A raw order status `complete` with zero fill is `cancelled`, never `full`. |
| Cancel/cleanup | `await client.cancel_order(order_id)` / `await client.cancel_all_orders()`, `await client.exit_position(symbol, exchange)` | Uses `basket_id` from `FillConfirmation.order_id` / `OrderState.basket_id`; rejection raises `RithmicException`. |
| Lookup/reconcile | `state = await client.get_order(order_id)`, `client.tracked_order(order_id)`, `await client.show_orders()` | `OrderState` fields; lookup accepts either `basket_id` or `exchange_order_id`; call after a timeout/connection error before resending any order. |
| Route check | `await client.trade_route_for(exchange)` / `resolve_trade_route(exchange)` | Raises if no cached route; orders with no route fail `NoTradeRoute` and send nothing. |
| Login identity | `await client.get_account_login_info()` | Confirms `fcm_id`/`ib_id`/`user_type` before account-scoped manual actions. |
| Shutdown | `await client.disconnect()` | Clean logout/close; supervisor does not reconnect after intentional shutdown. |

### A.6 Runtime constraints and historical incident notes

- **Three concurrent plants (ticker + order + PnL).** Each has its own
  connection, actor, supervisor state and event stream; reconnect is isolated
  per plant. History is an additional plant used for backfills; it must not
  share tokens/subscription receivers with the trading plants.
- **Provider session cap = 3.** A reconnect must never leave the old session
  open while a new login races it. The supervisor sends logout/close on the old
  socket and waits boundedly before connecting/logging in again. The Python
  client also disconnects with timeout + abort fallback on shutdown.
- **PNL wedge / `ConcurrencyError` history.** Earlier Python concurrent
  snapshot calls (and unsynchronized PnL request streams) wedged the PnL task
  or raised `ConcurrencyError`. The fork serializes snapshot helpers per plant
  across cloned handles, uses explicit total + idle timeouts, characterizes
  empty (`Ok(vec![])` with account row) vs timeout (`Err(Timeout)`), and aborts
  on reconnect-mid-request instead of hanging. Python callers should still
  avoid overlapping unrelated mutating operations with snapshot collection.
- **Login template mismatch (legacy 3.9 vs 0.90.0.0 / 5.55).** The Rust core
  sends `template_version = "5.55"` on every login and parses 0.90.0.0
  templates. The read-only `protocol_probe` example is the acceptance check
  against Lucid; it prints the echoed `template_version`, exits non-zero on
  mismatch, and never mutates the account.
