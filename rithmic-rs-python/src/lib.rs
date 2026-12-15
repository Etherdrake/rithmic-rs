//! PyO3 bindings for `rithmic-rs`.
//!
//! Blocking Rust methods release the GIL and run on one shared Tokio
//! multi-thread runtime. The Python shim wraps the public client with
//! `asyncio.to_thread` and dispatches callbacks on the bound event loop.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use pyo3::{
    create_exception,
    exceptions::{PyAttributeError, PyKeyError, PyRuntimeError, PyValueError},
    prelude::*,
    types::{PyAny, PyDict, PyModule},
};

use rithmic_rs::{
    AccountLoginInfo, AccountSummaryRow, ConfirmOptions, ConnectStrategy, FillConfirmation,
    FillOutcome, InstrumentInfo, MarketData, NormalizedBar, OrderSide, OrderState,
    OrderStateTracker, OrderStatus, OrderType, PlantHealthSnapshot, PositionRow, ReconnectPolicy,
    RithmicAccount, RithmicBracketOrder, RithmicCancelAllOrders, RithmicCancelOrder, RithmicConfig,
    RithmicConfigBuilder, RithmicEnv, RithmicError, RithmicHistoryPlant, RithmicHistoryPlantHandle,
    RithmicModifyOrder, RithmicOcoOrder, RithmicOcoOrderLeg, RithmicOrder, RithmicOrderPlant,
    RithmicOrderPlantHandle, RithmicPnlPlant, RithmicPnlPlantHandle, RithmicResponse,
    RithmicTickerPlant, RithmicTickerPlantHandle, SnapshotOptions, SupervisorEvent,
    SupervisorStats, TimeBarType, TimeBarsWindowOptions, TimeInForce, check_instrument_type,
    classify_fill, rti::messages::RithmicMessage,
};

create_exception!(_core, RithmicException, PyRuntimeError);

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("rithmic-rs-python")
            .build()
            .expect("failed to build tokio runtime")
    })
}

fn py_error(error: RithmicError) -> PyErr {
    RithmicException::new_err(error.to_string())
}

fn response_error(response: &RithmicResponse) -> Option<&RithmicError> {
    response.error.as_ref()
}

fn ensure_ok(response: &RithmicResponse) -> PyResult<()> {
    if let Some(error) = response_error(response) {
        Err(py_error(error.clone()))
    } else {
        Ok(())
    }
}

fn ensure_responses_ok(responses: &[RithmicResponse]) -> PyResult<()> {
    if let Some(error) = responses
        .iter()
        .find_map(|response| response.error.as_ref())
    {
        Err(py_error(error.clone()))
    } else {
        Ok(())
    }
}

fn parse_order_side(value: &str) -> PyResult<OrderSide> {
    value
        .parse::<OrderSide>()
        .map_err(|e: rithmic_rs::ParseOrderSideError| PyValueError::new_err(e.to_string()))
}

fn parse_order_type(value: &str) -> PyResult<OrderType> {
    value
        .parse::<OrderType>()
        .map_err(|e: rithmic_rs::ParseOrderTypeError| PyValueError::new_err(e.to_string()))
}

fn parse_tif(value: &str) -> PyResult<TimeInForce> {
    value
        .parse::<TimeInForce>()
        .map_err(|e: rithmic_rs::ParseTimeInForceError| PyValueError::new_err(e.to_string()))
}

fn parse_time_bar_type(value: &str) -> PyResult<TimeBarType> {
    match value
        .to_ascii_lowercase()
        .replace(['_', '-', ' '], "")
        .as_str()
    {
        "secondbar" | "second" | "seconds" => Ok(TimeBarType::SecondBar),
        "minutebar" | "minute" | "minutes" => Ok(TimeBarType::MinuteBar),
        "dailybar" | "day" | "daily" => Ok(TimeBarType::DailyBar),
        "weeklybar" | "week" | "weekly" => Ok(TimeBarType::WeeklyBar),
        _ => Err(PyValueError::new_err(format!(
            "unknown time bar type: {value}"
        ))),
    }
}

fn py_any_get<'py>(obj: &Bound<'py, PyAny>, name: &str) -> Option<Bound<'py, PyAny>> {
    if let Ok(dict) = obj.downcast::<PyDict>() {
        return dict.get_item(name).ok().flatten();
    }

    obj.getattr(name).ok()
}

fn obj_get_str(obj: &Bound<'_, PyAny>, name: &str) -> Option<String> {
    py_any_get(obj, name)
        .and_then(|value| value.extract::<String>().ok())
        .filter(|value| !value.is_empty())
}

fn obj_get_f64(obj: &Bound<'_, PyAny>, name: &str) -> Option<f64> {
    py_any_get(obj, name).and_then(|value| value.extract::<f64>().ok())
}

fn obj_get_u64(obj: &Bound<'_, PyAny>, name: &str) -> Option<u64> {
    py_any_get(obj, name).and_then(|value| value.extract::<u64>().ok())
}

fn obj_get_bool(obj: &Bound<'_, PyAny>, name: &str) -> Option<bool> {
    py_any_get(obj, name).and_then(|value| value.extract::<bool>().ok())
}

// ---------------------------------------------------------------------------
// Data objects
// ---------------------------------------------------------------------------

macro_rules! dict_methods {
    ($ty:ty, [$($field:ident),* $(,)?]) => {
        #[pymethods]
        impl $ty {
            /// Field mapping as a plain Python dict.
            fn as_dict(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
                let dict = PyDict::new(py);
                $(dict.set_item(stringify!($field), self.$field.clone())?;)*
                Ok(dict.into_any().unbind())
            }

            /// Alias for `as_dict`.
            fn to_dict(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
                self.as_dict(py)
            }

            fn __getitem__(&self, py: Python<'_>, key: &str) -> PyResult<Py<PyAny>> {
                let dict = self.as_dict(py)?;
                let dict = dict.bind(py).downcast::<PyDict>()?;
                dict.get_item(key)?
                    .map(Bound::unbind)
                    .ok_or_else(|| PyKeyError::new_err(key.to_string()))
            }

            fn keys(&self) -> Vec<&'static str> {
                vec![$(stringify!($field)),*]
            }

            fn __repr__(&self) -> String {
                format!("{}({})", stringify!($ty), stringify!($($field),*))
            }
        }
    };
}

#[pyclass(name = "AccountSummaryRow")]
#[derive(Clone)]
struct PyAccountSummaryRow {
    #[pyo3(get)]
    is_snapshot: bool,
    #[pyo3(get)]
    account_id: Option<String>,
    #[pyo3(get)]
    fcm_id: Option<String>,
    #[pyo3(get)]
    ib_id: Option<String>,
    #[pyo3(get)]
    fill_buy_qty: Option<i32>,
    #[pyo3(get)]
    fill_sell_qty: Option<i32>,
    #[pyo3(get)]
    order_buy_qty: Option<i32>,
    #[pyo3(get)]
    order_sell_qty: Option<i32>,
    #[pyo3(get)]
    buy_qty: Option<i32>,
    #[pyo3(get)]
    sell_qty: Option<i32>,
    #[pyo3(get)]
    open_position_pnl: Option<f64>,
    #[pyo3(get)]
    open_position_quantity: Option<i32>,
    #[pyo3(get)]
    closed_position_pnl: Option<f64>,
    #[pyo3(get)]
    closed_position_quantity: Option<i32>,
    #[pyo3(get)]
    net_quantity: Option<i32>,
    #[pyo3(get)]
    excess_buy_margin: Option<f64>,
    #[pyo3(get)]
    margin_balance: Option<f64>,
    #[pyo3(get)]
    min_margin_balance: Option<f64>,
    #[pyo3(get)]
    min_account_balance: Option<f64>,
    #[pyo3(get)]
    account_balance: Option<f64>,
    #[pyo3(get)]
    cash_on_hand: Option<f64>,
    #[pyo3(get)]
    option_closed_pnl: Option<f64>,
    #[pyo3(get)]
    percent_maximum_allowable_loss: Option<f64>,
    #[pyo3(get)]
    option_open_pnl: Option<f64>,
    #[pyo3(get)]
    mtm_account: Option<String>,
    #[pyo3(get)]
    available_buying_power: Option<f64>,
    #[pyo3(get)]
    used_buying_power: Option<f64>,
    #[pyo3(get)]
    reserved_buying_power: Option<f64>,
    #[pyo3(get)]
    excess_sell_margin: Option<f64>,
    #[pyo3(get)]
    day_open_pnl: Option<f64>,
    #[pyo3(get)]
    day_closed_pnl: Option<f64>,
    #[pyo3(get)]
    day_pnl: Option<f64>,
    #[pyo3(get)]
    day_open_pnl_offset: Option<f64>,
    #[pyo3(get)]
    day_closed_pnl_offset: Option<f64>,
    #[pyo3(get)]
    open_long_options_value: Option<f64>,
    #[pyo3(get)]
    open_short_options_value: Option<f64>,
    #[pyo3(get)]
    closed_options_value: Option<f64>,
    #[pyo3(get)]
    option_cash_reserved: Option<f64>,
    #[pyo3(get)]
    rms_account_commission: Option<f64>,
    #[pyo3(get)]
    ssboe: Option<i32>,
    #[pyo3(get)]
    usecs: Option<i32>,
    #[pyo3(get)]
    proto_srvr_rcvd_ssboe: Option<i32>,
    #[pyo3(get)]
    proto_srvr_rcvd_usecs: Option<i32>,
}

dict_methods!(
    PyAccountSummaryRow,
    [
        is_snapshot,
        account_id,
        fcm_id,
        ib_id,
        fill_buy_qty,
        fill_sell_qty,
        order_buy_qty,
        order_sell_qty,
        buy_qty,
        sell_qty,
        open_position_pnl,
        open_position_quantity,
        closed_position_pnl,
        closed_position_quantity,
        net_quantity,
        excess_buy_margin,
        margin_balance,
        min_margin_balance,
        min_account_balance,
        account_balance,
        cash_on_hand,
        option_closed_pnl,
        percent_maximum_allowable_loss,
        option_open_pnl,
        mtm_account,
        available_buying_power,
        used_buying_power,
        reserved_buying_power,
        excess_sell_margin,
        day_open_pnl,
        day_closed_pnl,
        day_pnl,
        day_open_pnl_offset,
        day_closed_pnl_offset,
        open_long_options_value,
        open_short_options_value,
        closed_options_value,
        option_cash_reserved,
        rms_account_commission,
        ssboe,
        usecs,
        proto_srvr_rcvd_ssboe,
        proto_srvr_rcvd_usecs,
    ]
);

impl From<&AccountSummaryRow> for PyAccountSummaryRow {
    fn from(row: &AccountSummaryRow) -> Self {
        Self {
            is_snapshot: row.is_snapshot,
            account_id: row.account_id.clone(),
            fcm_id: row.fcm_id.clone(),
            ib_id: row.ib_id.clone(),
            fill_buy_qty: row.fill_buy_qty,
            fill_sell_qty: row.fill_sell_qty,
            order_buy_qty: row.order_buy_qty,
            order_sell_qty: row.order_sell_qty,
            buy_qty: row.buy_qty,
            sell_qty: row.sell_qty,
            open_position_pnl: row.open_position_pnl,
            open_position_quantity: row.open_position_quantity,
            closed_position_pnl: row.closed_position_pnl,
            closed_position_quantity: row.closed_position_quantity,
            net_quantity: row.net_quantity,
            excess_buy_margin: row.excess_buy_margin,
            margin_balance: row.margin_balance,
            min_margin_balance: row.min_margin_balance,
            min_account_balance: row.min_account_balance,
            account_balance: row.account_balance,
            cash_on_hand: row.cash_on_hand,
            option_closed_pnl: row.option_closed_pnl,
            percent_maximum_allowable_loss: row.percent_maximum_allowable_loss,
            option_open_pnl: row.option_open_pnl,
            mtm_account: row.mtm_account.clone(),
            available_buying_power: row.available_buying_power,
            used_buying_power: row.used_buying_power,
            reserved_buying_power: row.reserved_buying_power,
            excess_sell_margin: row.excess_sell_margin,
            day_open_pnl: row.day_open_pnl,
            day_closed_pnl: row.day_closed_pnl,
            day_pnl: row.day_pnl,
            day_open_pnl_offset: row.day_open_pnl_offset,
            day_closed_pnl_offset: row.day_closed_pnl_offset,
            open_long_options_value: row.open_long_options_value,
            open_short_options_value: row.open_short_options_value,
            closed_options_value: row.closed_options_value,
            option_cash_reserved: row.option_cash_reserved,
            rms_account_commission: row.rms_account_commission,
            ssboe: row.ssboe,
            usecs: row.usecs,
            proto_srvr_rcvd_ssboe: row.proto_srvr_rcvd_ssboe,
            proto_srvr_rcvd_usecs: row.proto_srvr_rcvd_usecs,
        }
    }
}

#[pyclass(name = "PositionRow")]
#[derive(Clone)]
struct PyPositionRow {
    #[pyo3(get)]
    is_snapshot: bool,
    #[pyo3(get)]
    account_id: Option<String>,
    #[pyo3(get)]
    fcm_id: Option<String>,
    #[pyo3(get)]
    ib_id: Option<String>,
    #[pyo3(get)]
    symbol: Option<String>,
    #[pyo3(get)]
    exchange: Option<String>,
    #[pyo3(get)]
    product_code: Option<String>,
    #[pyo3(get)]
    instrument_type: Option<String>,
    #[pyo3(get)]
    fill_buy_qty: Option<i32>,
    #[pyo3(get)]
    fill_sell_qty: Option<i32>,
    #[pyo3(get)]
    order_buy_qty: Option<i32>,
    #[pyo3(get)]
    order_sell_qty: Option<i32>,
    #[pyo3(get)]
    buy_qty: Option<i32>,
    #[pyo3(get)]
    sell_qty: Option<i32>,
    #[pyo3(get)]
    avg_open_fill_price: Option<f64>,
    #[pyo3(get)]
    day_open_pnl: Option<f64>,
    #[pyo3(get)]
    day_closed_pnl: Option<f64>,
    #[pyo3(get)]
    day_pnl: Option<f64>,
    #[pyo3(get)]
    day_open_pnl_offset: Option<f64>,
    #[pyo3(get)]
    day_closed_pnl_offset: Option<f64>,
    #[pyo3(get)]
    mtm_security: Option<String>,
    #[pyo3(get)]
    open_position_pnl: Option<f64>,
    #[pyo3(get)]
    open_position_quantity: Option<i32>,
    #[pyo3(get)]
    closed_position_pnl: Option<f64>,
    #[pyo3(get)]
    closed_position_quantity: Option<i32>,
    #[pyo3(get)]
    net_quantity: Option<i32>,
    #[pyo3(get)]
    open_long_options_value: Option<f64>,
    #[pyo3(get)]
    open_short_options_value: Option<f64>,
    #[pyo3(get)]
    closed_options_value: Option<f64>,
    #[pyo3(get)]
    option_cash_reserved: Option<f64>,
    #[pyo3(get)]
    ssboe: Option<i32>,
    #[pyo3(get)]
    usecs: Option<i32>,
    #[pyo3(get)]
    proto_srvr_rcvd_ssboe: Option<i32>,
    #[pyo3(get)]
    proto_srvr_rcvd_usecs: Option<i32>,
}

impl From<&PositionRow> for PyPositionRow {
    fn from(row: &PositionRow) -> Self {
        Self {
            is_snapshot: row.is_snapshot,
            account_id: row.account_id.clone(),
            fcm_id: row.fcm_id.clone(),
            ib_id: row.ib_id.clone(),
            symbol: row.symbol.clone(),
            exchange: row.exchange.clone(),
            product_code: row.product_code.clone(),
            instrument_type: row.instrument_type.clone(),
            fill_buy_qty: row.fill_buy_qty,
            fill_sell_qty: row.fill_sell_qty,
            order_buy_qty: row.order_buy_qty,
            order_sell_qty: row.order_sell_qty,
            buy_qty: row.buy_qty,
            sell_qty: row.sell_qty,
            avg_open_fill_price: row.avg_open_fill_price,
            day_open_pnl: row.day_open_pnl,
            day_closed_pnl: row.day_closed_pnl,
            day_pnl: row.day_pnl,
            day_open_pnl_offset: row.day_open_pnl_offset,
            day_closed_pnl_offset: row.day_closed_pnl_offset,
            mtm_security: row.mtm_security.clone(),
            open_position_pnl: row.open_position_pnl,
            open_position_quantity: row.open_position_quantity,
            closed_position_pnl: row.closed_position_pnl,
            closed_position_quantity: row.closed_position_quantity,
            net_quantity: row.net_quantity,
            open_long_options_value: row.open_long_options_value,
            open_short_options_value: row.open_short_options_value,
            closed_options_value: row.closed_options_value,
            option_cash_reserved: row.option_cash_reserved,
            ssboe: row.ssboe,
            usecs: row.usecs,
            proto_srvr_rcvd_ssboe: row.proto_srvr_rcvd_ssboe,
            proto_srvr_rcvd_usecs: row.proto_srvr_rcvd_usecs,
        }
    }
}

dict_methods!(
    PyPositionRow,
    [
        is_snapshot,
        account_id,
        fcm_id,
        ib_id,
        symbol,
        exchange,
        product_code,
        instrument_type,
        fill_buy_qty,
        fill_sell_qty,
        order_buy_qty,
        order_sell_qty,
        buy_qty,
        sell_qty,
        avg_open_fill_price,
        day_open_pnl,
        day_closed_pnl,
        day_pnl,
        day_open_pnl_offset,
        day_closed_pnl_offset,
        mtm_security,
        open_position_pnl,
        open_position_quantity,
        closed_position_pnl,
        closed_position_quantity,
        net_quantity,
        open_long_options_value,
        open_short_options_value,
        closed_options_value,
        option_cash_reserved,
        ssboe,
        usecs,
        proto_srvr_rcvd_ssboe,
        proto_srvr_rcvd_usecs,
    ]
);

#[pyclass(name = "OrderState")]
#[derive(Clone)]
struct PyOrderState {
    #[pyo3(get)]
    basket_id: Option<String>,
    #[pyo3(get)]
    exchange_order_id: Option<String>,
    #[pyo3(get)]
    original_basket_id: Option<String>,
    #[pyo3(get)]
    account_id: Option<String>,
    #[pyo3(get)]
    fcm_id: Option<String>,
    #[pyo3(get)]
    ib_id: Option<String>,
    #[pyo3(get)]
    user_tag: Option<String>,
    #[pyo3(get)]
    symbol: Option<String>,
    #[pyo3(get)]
    exchange: Option<String>,
    #[pyo3(get)]
    trade_route: Option<String>,
    #[pyo3(get)]
    transaction_type: Option<i32>,
    #[pyo3(get)]
    side: Option<String>,
    #[pyo3(get)]
    quantity: u64,
    #[pyo3(get)]
    filled_quantity: u64,
    #[pyo3(get)]
    remaining_quantity: u64,
    #[pyo3(get)]
    cancelled_quantity: u64,
    #[pyo3(get)]
    avg_fill_price: Option<f64>,
    #[pyo3(get)]
    last_fill_price: Option<f64>,
    #[pyo3(get)]
    price: Option<f64>,
    #[pyo3(get)]
    trigger_price: Option<f64>,
    #[pyo3(get)]
    status: String,
    #[pyo3(get)]
    raw_status: Option<String>,
    #[pyo3(get)]
    notify_type: Option<i32>,
    #[pyo3(get)]
    completion_reason: Option<String>,
    #[pyo3(get)]
    reject_reason: Option<String>,
    #[pyo3(get)]
    is_snapshot: bool,
    #[pyo3(get)]
    ssboe: Option<i32>,
    #[pyo3(get)]
    usecs: Option<i32>,
    #[pyo3(get)]
    sequence_number: Option<String>,
    #[pyo3(get)]
    update_count: u64,
    #[pyo3(get)]
    rithmic_seen: bool,
    #[pyo3(get)]
    exchange_seen: bool,
}

impl From<&OrderState> for PyOrderState {
    fn from(state: &OrderState) -> Self {
        Self {
            basket_id: state.basket_id.clone(),
            exchange_order_id: state.exchange_order_id.clone(),
            original_basket_id: state.original_basket_id.clone(),
            account_id: state.account_id.clone(),
            fcm_id: state.fcm_id.clone(),
            ib_id: state.ib_id.clone(),
            user_tag: state.user_tag.clone(),
            symbol: state.symbol.clone(),
            exchange: state.exchange.clone(),
            trade_route: state.trade_route.clone(),
            transaction_type: state.transaction_type,
            side: state.side.map(|side| side.to_string()),
            quantity: state.quantity,
            filled_quantity: state.filled_quantity,
            remaining_quantity: state.remaining_quantity,
            cancelled_quantity: state.cancelled_quantity,
            avg_fill_price: state.avg_fill_price,
            last_fill_price: state.last_fill_price,
            price: state.price,
            trigger_price: state.trigger_price,
            status: state.status.to_string(),
            raw_status: state.raw_status.clone(),
            notify_type: state.notify_type,
            completion_reason: state.completion_reason.clone(),
            reject_reason: state.reject_reason.clone(),
            is_snapshot: state.is_snapshot,
            ssboe: state.ssboe,
            usecs: state.usecs,
            sequence_number: state.sequence_number.clone(),
            update_count: state.update_count,
            rithmic_seen: state.rithmic_seen,
            exchange_seen: state.exchange_seen,
        }
    }
}

dict_methods!(
    PyOrderState,
    [
        basket_id,
        exchange_order_id,
        original_basket_id,
        account_id,
        fcm_id,
        ib_id,
        user_tag,
        symbol,
        exchange,
        trade_route,
        transaction_type,
        side,
        quantity,
        filled_quantity,
        remaining_quantity,
        cancelled_quantity,
        avg_fill_price,
        last_fill_price,
        price,
        trigger_price,
        status,
        raw_status,
        notify_type,
        completion_reason,
        reject_reason,
        is_snapshot,
        ssboe,
        usecs,
        sequence_number,
        update_count,
        rithmic_seen,
        exchange_seen,
    ]
);

#[pyclass(name = "FillConfirmation")]
#[derive(Clone)]
struct PyFillConfirmation {
    #[pyo3(get)]
    outcome: String,
    #[pyo3(get)]
    order: PyOrderState,
    #[pyo3(get)]
    requested_quantity: u64,
    #[pyo3(get)]
    filled_quantity: u64,
    #[pyo3(get)]
    remaining_quantity: u64,
    #[pyo3(get)]
    avg_fill_price: Option<f64>,
    #[pyo3(get)]
    order_id: Option<String>,
    #[pyo3(get)]
    exchange_order_id: Option<String>,
    #[pyo3(get)]
    reject_reason: Option<String>,
    #[pyo3(get)]
    completion_reason: Option<String>,
    #[pyo3(get)]
    timed_out: bool,
    #[pyo3(get)]
    cancel_requested: bool,
}

fn outcome_str(outcome: FillOutcome) -> &'static str {
    match outcome {
        FillOutcome::Full => "full",
        FillOutcome::Partial => "partial",
        FillOutcome::Rejected => "rejected",
        FillOutcome::Cancelled => "cancelled",
        FillOutcome::Timeout => "timeout",
        _ => "unknown",
    }
}

impl From<&FillConfirmation> for PyFillConfirmation {
    fn from(confirmation: &FillConfirmation) -> Self {
        Self {
            outcome: outcome_str(confirmation.outcome).to_string(),
            order: PyOrderState::from(&confirmation.order),
            requested_quantity: confirmation.requested_quantity,
            filled_quantity: confirmation.filled_quantity,
            remaining_quantity: confirmation.remaining_quantity,
            avg_fill_price: confirmation.avg_fill_price,
            order_id: confirmation.order_id.clone(),
            exchange_order_id: confirmation.exchange_order_id.clone(),
            reject_reason: confirmation.reject_reason.clone(),
            completion_reason: confirmation.completion_reason.clone(),
            timed_out: confirmation.timed_out,
            cancel_requested: confirmation.cancel_requested,
        }
    }
}

#[pymethods]
impl PyFillConfirmation {
    fn as_dict(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let dict = PyDict::new(py);
        dict.set_item("outcome", &self.outcome)?;
        dict.set_item("order", self.order.clone())?;
        dict.set_item("requested_quantity", self.requested_quantity)?;
        dict.set_item("filled_quantity", self.filled_quantity)?;
        dict.set_item("remaining_quantity", self.remaining_quantity)?;
        dict.set_item("avg_fill_price", self.avg_fill_price)?;
        dict.set_item("order_id", &self.order_id)?;
        dict.set_item("exchange_order_id", &self.exchange_order_id)?;
        dict.set_item("reject_reason", &self.reject_reason)?;
        dict.set_item("completion_reason", &self.completion_reason)?;
        dict.set_item("timed_out", self.timed_out)?;
        dict.set_item("cancel_requested", self.cancel_requested)?;
        Ok(dict.into_any().unbind())
    }

    fn to_dict(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.as_dict(py)
    }

    fn __getitem__(&self, py: Python<'_>, key: &str) -> PyResult<Py<PyAny>> {
        let dict = self.as_dict(py)?;
        let dict = dict.bind(py).downcast::<PyDict>()?;
        dict.get_item(key)?
            .map(Bound::unbind)
            .ok_or_else(|| PyKeyError::new_err(key.to_string()))
    }

    fn is_full(&self) -> bool {
        self.outcome == "full"
    }

    fn is_partial(&self) -> bool {
        self.outcome == "partial"
    }

    fn is_rejected(&self) -> bool {
        self.outcome == "rejected"
    }

    fn is_cancelled(&self) -> bool {
        self.outcome == "cancelled"
    }

    fn is_timeout(&self) -> bool {
        self.outcome == "timeout"
    }

    fn is_zero_fill(&self) -> bool {
        self.filled_quantity == 0
    }
}

#[pyclass(name = "NormalizedBar")]
#[derive(Clone)]
struct PyNormalizedBar {
    #[pyo3(get)]
    symbol: String,
    #[pyo3(get)]
    exchange: String,
    #[pyo3(get)]
    bar_type: Option<String>,
    #[pyo3(get)]
    period: i32,
    #[pyo3(get)]
    marker: i32,
    #[pyo3(get)]
    timestamp: Option<i64>,
    #[pyo3(get)]
    open: f64,
    #[pyo3(get)]
    high: f64,
    #[pyo3(get)]
    low: f64,
    #[pyo3(get)]
    close: f64,
    #[pyo3(get)]
    volume: u64,
    #[pyo3(get)]
    num_trades: u64,
    #[pyo3(get)]
    bid_volume: u64,
    #[pyo3(get)]
    ask_volume: u64,
    #[pyo3(get)]
    settlement_price: Option<f64>,
    #[pyo3(get)]
    is_daily_date: bool,
}

impl From<&NormalizedBar> for PyNormalizedBar {
    fn from(bar: &NormalizedBar) -> Self {
        Self {
            symbol: bar.symbol.clone(),
            exchange: bar.exchange.clone(),
            bar_type: bar.bar_type.map(|kind| match kind {
                TimeBarType::SecondBar => "second".to_string(),
                TimeBarType::MinuteBar => "minute".to_string(),
                TimeBarType::DailyBar => "daily".to_string(),
                TimeBarType::WeeklyBar => "weekly".to_string(),
                _ => "unknown".to_string(),
            }),
            period: bar.period,
            marker: bar.marker,
            timestamp: bar.timestamp,
            open: bar.open,
            high: bar.high,
            low: bar.low,
            close: bar.close,
            volume: bar.volume,
            num_trades: bar.num_trades,
            bid_volume: bar.bid_volume,
            ask_volume: bar.ask_volume,
            settlement_price: bar.settlement_price,
            is_daily_date: bar.is_daily_date(),
        }
    }
}

dict_methods!(
    PyNormalizedBar,
    [
        symbol,
        exchange,
        bar_type,
        period,
        marker,
        timestamp,
        open,
        high,
        low,
        close,
        volume,
        num_trades,
        bid_volume,
        ask_volume,
        settlement_price,
        is_daily_date,
    ]
);

#[pyclass(name = "AccountLoginInfo")]
#[derive(Clone)]
struct PyAccountLoginInfo {
    #[pyo3(get)]
    user: Option<String>,
    #[pyo3(get)]
    fcm_id: Option<String>,
    #[pyo3(get)]
    ib_id: Option<String>,
    #[pyo3(get)]
    first_name: Option<String>,
    #[pyo3(get)]
    last_name: Option<String>,
    #[pyo3(get)]
    email_address: Option<String>,
    #[pyo3(get)]
    user_type: Option<i32>,
    #[pyo3(get)]
    user_type_name: Option<String>,
    #[pyo3(get)]
    order_copy_status: Option<String>,
    #[pyo3(get)]
    country_code: Option<String>,
    #[pyo3(get)]
    state_code: Option<String>,
    #[pyo3(get)]
    tp_max_session_count: Option<i32>,
    #[pyo3(get)]
    op_max_session_count: Option<i32>,
}

impl From<&AccountLoginInfo> for PyAccountLoginInfo {
    fn from(info: &AccountLoginInfo) -> Self {
        Self {
            user: info.user.clone(),
            fcm_id: info.fcm_id.clone(),
            ib_id: info.ib_id.clone(),
            first_name: info.first_name.clone(),
            last_name: info.last_name.clone(),
            email_address: info.email_address.clone(),
            user_type: info.user_type,
            user_type_name: info.user_type_name.clone(),
            order_copy_status: info.order_copy_status.clone(),
            country_code: info.country_code.clone(),
            state_code: info.state_code.clone(),
            tp_max_session_count: info.tp_max_session_count,
            op_max_session_count: info.op_max_session_count,
        }
    }
}

dict_methods!(
    PyAccountLoginInfo,
    [
        user,
        fcm_id,
        ib_id,
        first_name,
        last_name,
        email_address,
        user_type,
        user_type_name,
        order_copy_status,
        country_code,
        state_code,
        tp_max_session_count,
        op_max_session_count,
    ]
);

#[pyclass(name = "InstrumentInfo")]
#[derive(Clone)]
struct PyInstrumentInfo {
    #[pyo3(get)]
    symbol: String,
    #[pyo3(get)]
    exchange: String,
    #[pyo3(get)]
    exchange_symbol: Option<String>,
    #[pyo3(get)]
    name: Option<String>,
    #[pyo3(get)]
    product_code: Option<String>,
    #[pyo3(get)]
    instrument_type: Option<String>,
    #[pyo3(get)]
    underlying: Option<String>,
    #[pyo3(get)]
    currency: Option<String>,
    #[pyo3(get)]
    expiration_date: Option<String>,
    #[pyo3(get)]
    tick_size: Option<f64>,
    #[pyo3(get)]
    point_value: Option<f64>,
    #[pyo3(get)]
    is_tradable: bool,
}

impl From<&InstrumentInfo> for PyInstrumentInfo {
    fn from(info: &InstrumentInfo) -> Self {
        Self {
            symbol: info.symbol.clone(),
            exchange: info.exchange.clone(),
            exchange_symbol: info.exchange_symbol.clone(),
            name: info.name.clone(),
            product_code: info.product_code.clone(),
            instrument_type: info.instrument_type.clone(),
            underlying: info.underlying.clone(),
            currency: info.currency.clone(),
            expiration_date: info.expiration_date.clone(),
            tick_size: info.tick_size,
            point_value: info.point_value,
            is_tradable: info.is_tradable,
        }
    }
}

#[pymethods]
impl PyInstrumentInfo {
    fn price_precision(&self) -> u8 {
        let mut info = InstrumentInfo::default();
        info.tick_size = self.tick_size;
        info.price_precision()
    }

    fn as_dict(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let dict = PyDict::new(py);
        dict.set_item("symbol", &self.symbol)?;
        dict.set_item("exchange", &self.exchange)?;
        dict.set_item("exchange_symbol", &self.exchange_symbol)?;
        dict.set_item("name", &self.name)?;
        dict.set_item("product_code", &self.product_code)?;
        dict.set_item("instrument_type", &self.instrument_type)?;
        dict.set_item("underlying", &self.underlying)?;
        dict.set_item("currency", &self.currency)?;
        dict.set_item("expiration_date", &self.expiration_date)?;
        dict.set_item("tick_size", self.tick_size)?;
        dict.set_item("point_value", self.point_value)?;
        dict.set_item("is_tradable", self.is_tradable)?;
        Ok(dict.into_any().unbind())
    }

    fn to_dict(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.as_dict(py)
    }
}

#[pyclass(name = "PlantHealth")]
#[derive(Clone)]
struct PyPlantHealth {
    #[pyo3(get)]
    connected: bool,
    #[pyo3(get)]
    last_connected_at_ms: Option<u64>,
    #[pyo3(get)]
    last_disconnected_at_ms: Option<u64>,
    #[pyo3(get)]
    last_message_at_ms: Option<u64>,
    #[pyo3(get)]
    last_binary_frame_at_ms: Option<u64>,
    #[pyo3(get)]
    last_pong_at_ms: Option<u64>,
    #[pyo3(get)]
    last_ping_sent_at_ms: Option<u64>,
    #[pyo3(get)]
    last_heartbeat_sent_at_ms: Option<u64>,
    #[pyo3(get)]
    last_heartbeat_reply_at_ms: Option<u64>,
    #[pyo3(get)]
    messages_received: u64,
    #[pyo3(get)]
    pings_sent: u64,
    #[pyo3(get)]
    pongs_received: u64,
    #[pyo3(get)]
    heartbeats_sent: u64,
    #[pyo3(get)]
    heartbeats_received: u64,
    #[pyo3(get)]
    lag_events: u64,
    #[pyo3(get)]
    lagged_messages: u64,
}

fn time_ms(time: Option<std::time::SystemTime>) -> Option<u64> {
    time.and_then(|t| {
        t.duration_since(std::time::UNIX_EPOCH)
            .ok()
            .map(|d| d.as_millis() as u64)
    })
}

impl From<PlantHealthSnapshot> for PyPlantHealth {
    fn from(health: PlantHealthSnapshot) -> Self {
        Self {
            connected: health.connected,
            last_connected_at_ms: time_ms(health.last_connected_at),
            last_disconnected_at_ms: time_ms(health.last_disconnected_at),
            last_message_at_ms: time_ms(health.last_message_at),
            last_binary_frame_at_ms: time_ms(health.last_binary_frame_at),
            last_pong_at_ms: time_ms(health.last_pong_at),
            last_ping_sent_at_ms: time_ms(health.last_ping_sent_at),
            last_heartbeat_sent_at_ms: time_ms(health.last_heartbeat_sent_at),
            last_heartbeat_reply_at_ms: time_ms(health.last_heartbeat_reply_at),
            messages_received: health.messages_received,
            pings_sent: health.pings_sent,
            pongs_received: health.pongs_received,
            heartbeats_sent: health.heartbeats_sent,
            heartbeats_received: health.heartbeats_received,
            lag_events: health.lag_events,
            lagged_messages: health.lagged_messages,
        }
    }
}

#[pymethods]
impl PyPlantHealth {
    fn is_stale(&self, max_age_secs: f64) -> bool {
        if !self.connected {
            return true;
        }
        let Some(last) = self.last_message_at_ms else {
            return self.last_connected_at_ms.is_some();
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        now.saturating_sub(last) > (max_age_secs.max(0.0) * 1000.0) as u64
    }

    fn as_dict(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let dict = PyDict::new(py);
        dict.set_item("connected", self.connected)?;
        dict.set_item("last_connected_at_ms", self.last_connected_at_ms)?;
        dict.set_item("last_disconnected_at_ms", self.last_disconnected_at_ms)?;
        dict.set_item("last_message_at_ms", self.last_message_at_ms)?;
        dict.set_item("last_binary_frame_at_ms", self.last_binary_frame_at_ms)?;
        dict.set_item("last_pong_at_ms", self.last_pong_at_ms)?;
        dict.set_item("last_heartbeat_sent_at_ms", self.last_heartbeat_sent_at_ms)?;
        dict.set_item(
            "last_heartbeat_reply_at_ms",
            self.last_heartbeat_reply_at_ms,
        )?;
        dict.set_item("messages_received", self.messages_received)?;
        dict.set_item("pings_sent", self.pings_sent)?;
        dict.set_item("pongs_received", self.pongs_received)?;
        dict.set_item("heartbeats_sent", self.heartbeats_sent)?;
        dict.set_item("heartbeats_received", self.heartbeats_received)?;
        dict.set_item("lag_events", self.lag_events)?;
        dict.set_item("lagged_messages", self.lagged_messages)?;
        Ok(dict.into_any().unbind())
    }

    fn to_dict(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.as_dict(py)
    }
}

#[pyclass(name = "SupervisorStats")]
#[derive(Clone)]
struct PySupervisorStats {
    #[pyo3(get)]
    status: String,
    #[pyo3(get)]
    is_connected: bool,
    #[pyo3(get)]
    connects_total: u64,
    #[pyo3(get)]
    reconnects_total: u64,
    #[pyo3(get)]
    disconnect_count: u64,
    #[pyo3(get)]
    reconnect_attempts: u64,
    #[pyo3(get)]
    failed_reconnect_attempts: u64,
    #[pyo3(get)]
    login_failures: u64,
    #[pyo3(get)]
    forced_logouts: u64,
    #[pyo3(get)]
    fatal_errors: u64,
    #[pyo3(get)]
    consecutive_failures: u64,
    #[pyo3(get)]
    last_connected_at_ms: Option<u64>,
    #[pyo3(get)]
    last_disconnected_at_ms: Option<u64>,
    #[pyo3(get)]
    last_error: Option<String>,
}

impl From<SupervisorStats> for PySupervisorStats {
    fn from(stats: SupervisorStats) -> Self {
        Self {
            status: format!("{:?}", stats.status).to_ascii_lowercase(),
            is_connected: stats.is_connected,
            connects_total: stats.connects_total,
            reconnects_total: stats.reconnects_total,
            disconnect_count: stats.disconnect_count,
            reconnect_attempts: stats.reconnect_attempts,
            failed_reconnect_attempts: stats.failed_reconnect_attempts,
            login_failures: stats.login_failures,
            forced_logouts: stats.forced_logouts,
            fatal_errors: stats.fatal_errors,
            consecutive_failures: stats.consecutive_failures,
            last_connected_at_ms: time_ms(stats.last_connected_at),
            last_disconnected_at_ms: time_ms(stats.last_disconnected_at),
            last_error: stats.last_error.clone(),
        }
    }
}

#[pymethods]
impl PySupervisorStats {
    fn as_dict(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let dict = PyDict::new(py);
        dict.set_item("status", &self.status)?;
        dict.set_item("is_connected", self.is_connected)?;
        dict.set_item("connects_total", self.connects_total)?;
        dict.set_item("reconnects_total", self.reconnects_total)?;
        dict.set_item("disconnect_count", self.disconnect_count)?;
        dict.set_item("reconnect_attempts", self.reconnect_attempts)?;
        dict.set_item("failed_reconnect_attempts", self.failed_reconnect_attempts)?;
        dict.set_item("login_failures", self.login_failures)?;
        dict.set_item("forced_logouts", self.forced_logouts)?;
        dict.set_item("fatal_errors", self.fatal_errors)?;
        dict.set_item("consecutive_failures", self.consecutive_failures)?;
        dict.set_item("last_connected_at_ms", self.last_connected_at_ms)?;
        dict.set_item("last_disconnected_at_ms", self.last_disconnected_at_ms)?;
        dict.set_item("last_error", &self.last_error)?;
        Ok(dict.into_any().unbind())
    }

    fn to_dict(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.as_dict(py)
    }
}

#[pyclass(name = "MessageEvent")]
struct PyMessageEvent {
    #[pyo3(get)]
    plant: String,
    #[pyo3(get)]
    message_type: String,
    #[pyo3(get)]
    request_id: String,
    #[pyo3(get)]
    source: String,
    #[pyo3(get)]
    is_update: bool,
    #[pyo3(get)]
    has_more: bool,
    #[pyo3(get)]
    multi_response: bool,
    #[pyo3(get)]
    has_error: bool,
    #[pyo3(get)]
    error: Option<String>,
    #[pyo3(get)]
    rp_code: Vec<String>,
    #[pyo3(get)]
    data: Py<PyAny>,
}

#[pymethods]
impl PyMessageEvent {
    fn __getattr__(&self, py: Python<'_>, name: &str) -> PyResult<Py<PyAny>> {
        let data = self.data.bind(py).downcast::<PyDict>()?;
        if let Some(value) = data.get_item(name)? {
            return Ok(value.unbind());
        }
        Err(PyAttributeError::new_err(format!(
            "MessageEvent has no field '{name}'"
        )))
    }

    fn __getitem__(&self, py: Python<'_>, key: &str) -> PyResult<Py<PyAny>> {
        let data = self.data.bind(py).downcast::<PyDict>()?;
        data.get_item(key)?
            .map(Bound::unbind)
            .ok_or_else(|| PyKeyError::new_err(key.to_string()))
    }

    fn keys(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        let data = self.data.bind(py).downcast::<PyDict>()?;
        let mut keys = Vec::new();
        for (key, _) in data.iter() {
            keys.push(key.extract::<String>()?);
        }
        Ok(keys)
    }

    fn as_dict(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let dict = PyDict::new(py);
        dict.set_item("plant", &self.plant)?;
        dict.set_item("message_type", &self.message_type)?;
        dict.set_item("request_id", &self.request_id)?;
        dict.set_item("source", &self.source)?;
        dict.set_item("is_update", self.is_update)?;
        dict.set_item("has_more", self.has_more)?;
        dict.set_item("multi_response", self.multi_response)?;
        dict.set_item("has_error", self.has_error)?;
        dict.set_item("error", &self.error)?;
        dict.set_item("rp_code", &self.rp_code)?;
        dict.set_item("data", &self.data)?;
        Ok(dict.into_any().unbind())
    }
}

fn set_opt<T: for<'py> IntoPyObject<'py>>(
    dict: &Bound<'_, PyDict>,
    key: &str,
    value: Option<T>,
) -> PyResult<()> {
    match value {
        Some(value) => dict.set_item(key, value),
        None => dict.set_item(key, dict.py().None()),
    }
}

fn message_type_name(message: &RithmicMessage) -> String {
    let debug = format!("{message:?}");
    debug
        .split_once('(')
        .map(|(name, _)| name)
        .unwrap_or(&debug)
        .to_string()
}

fn build_message_fields(py: Python<'_>, message: &RithmicMessage) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    match message {
        RithmicMessage::LastTrade(t) => {
            set_opt(&dict, "symbol", t.symbol.clone())?;
            set_opt(&dict, "exchange", t.exchange.clone())?;
            set_opt(&dict, "trade_price", t.trade_price)?;
            set_opt(&dict, "trade_size_64", t.trade_size_64)?;
            set_opt(&dict, "aggressor", t.aggressor)?;
            set_opt(&dict, "volume", t.volume)?;
            set_opt(&dict, "trade_time", t.trade_time.clone())?;
            set_opt(&dict, "ssboe", t.ssboe)?;
            set_opt(&dict, "usecs", t.usecs)?;
            set_opt(&dict, "exchange_order_id", t.exchange_order_id.clone())?;
            set_opt(&dict, "is_snapshot", t.is_snapshot)?;
        }
        RithmicMessage::BestBidOffer(q) => {
            set_opt(&dict, "symbol", q.symbol.clone())?;
            set_opt(&dict, "exchange", q.exchange.clone())?;
            set_opt(&dict, "bid_price", q.bid_price)?;
            set_opt(&dict, "bid_size_64", q.bid_size_64)?;
            set_opt(&dict, "ask_price", q.ask_price)?;
            set_opt(&dict, "ask_size_64", q.ask_size_64)?;
            set_opt(&dict, "bid_orders", q.bid_orders)?;
            set_opt(&dict, "ask_orders", q.ask_orders)?;
            set_opt(&dict, "ssboe", q.ssboe)?;
            set_opt(&dict, "usecs", q.usecs)?;
            set_opt(&dict, "is_snapshot", q.is_snapshot)?;
        }
        RithmicMessage::OrderBook(book) => {
            set_opt(&dict, "symbol", book.symbol.clone())?;
            set_opt(&dict, "exchange", book.exchange.clone())?;
            dict.set_item("bid_price", &book.bid_price)?;
            dict.set_item("bid_size_64", &book.bid_size_64)?;
            dict.set_item("ask_price", &book.ask_price)?;
            dict.set_item("ask_size_64", &book.ask_size_64)?;
            set_opt(&dict, "update_type", book.update_type)?;
            set_opt(&dict, "ssboe", book.ssboe)?;
            set_opt(&dict, "usecs", book.usecs)?;
        }
        RithmicMessage::DepthByOrder(d) => {
            set_opt(&dict, "symbol", d.symbol.clone())?;
            set_opt(&dict, "exchange", d.exchange.clone())?;
            set_opt(&dict, "sequence_number", d.sequence_number)?;
            dict.set_item("update_type", &d.update_type)?;
            dict.set_item("transaction_type", &d.transaction_type)?;
            dict.set_item("depth_price", &d.depth_price)?;
            dict.set_item("depth_size_64", &d.depth_size_64)?;
            dict.set_item("depth_order_priority", &d.depth_order_priority)?;
            dict.set_item("exchange_order_id", &d.exchange_order_id)?;
            set_opt(&dict, "ssboe", d.ssboe)?;
            set_opt(&dict, "usecs", d.usecs)?;
        }
        RithmicMessage::RithmicOrderNotification(n) => {
            set_opt(&dict, "basket_id", n.basket_id.clone())?;
            set_opt(&dict, "exchange_order_id", n.exchange_order_id.clone())?;
            set_opt(&dict, "original_basket_id", n.original_basket_id.clone())?;
            set_opt(&dict, "user_tag", n.user_tag.clone())?;
            set_opt(&dict, "account_id", n.account_id.clone())?;
            set_opt(&dict, "fcm_id", n.fcm_id.clone())?;
            set_opt(&dict, "ib_id", n.ib_id.clone())?;
            set_opt(&dict, "symbol", n.symbol.clone())?;
            set_opt(&dict, "exchange", n.exchange.clone())?;
            set_opt(&dict, "status", n.status.clone())?;
            set_opt(&dict, "notify_type", n.notify_type)?;
            set_opt(&dict, "is_snapshot", n.is_snapshot)?;
            set_opt(&dict, "quantity", n.quantity_64)?;
            set_opt(&dict, "price", n.price)?;
            set_opt(&dict, "trigger_price", n.trigger_price)?;
            set_opt(&dict, "transaction_type", n.transaction_type)?;
            set_opt(&dict, "avg_fill_price", n.avg_fill_price)?;
            set_opt(&dict, "total_fill_size_64", n.total_fill_size_64)?;
            set_opt(&dict, "total_unfilled_size_64", n.total_unfilled_size_64)?;
            set_opt(&dict, "completion_reason", n.completion_reason.clone())?;
            set_opt(&dict, "text", n.text.clone())?;
            set_opt(&dict, "report_text", n.report_text.clone())?;
            set_opt(&dict, "ssboe", n.ssboe)?;
            set_opt(&dict, "usecs", n.usecs)?;
        }
        RithmicMessage::ExchangeOrderNotification(n) => {
            set_opt(&dict, "basket_id", n.basket_id.clone())?;
            set_opt(&dict, "exchange_order_id", n.exchange_order_id.clone())?;
            set_opt(&dict, "original_basket_id", n.original_basket_id.clone())?;
            set_opt(&dict, "user_tag", n.user_tag.clone())?;
            set_opt(&dict, "account_id", n.account_id.clone())?;
            set_opt(&dict, "fcm_id", n.fcm_id.clone())?;
            set_opt(&dict, "ib_id", n.ib_id.clone())?;
            set_opt(&dict, "symbol", n.symbol.clone())?;
            set_opt(&dict, "exchange", n.exchange.clone())?;
            set_opt(&dict, "status", n.status.clone())?;
            set_opt(&dict, "notify_type", n.notify_type)?;
            set_opt(&dict, "is_snapshot", n.is_snapshot)?;
            set_opt(&dict, "quantity", n.quantity_64)?;
            set_opt(&dict, "price", n.price)?;
            set_opt(&dict, "trigger_price", n.trigger_price)?;
            set_opt(&dict, "transaction_type", n.transaction_type)?;
            set_opt(&dict, "avg_fill_price", n.avg_fill_price)?;
            set_opt(&dict, "fill_price", n.fill_price)?;
            set_opt(&dict, "fill_size_64", n.fill_size_64)?;
            set_opt(&dict, "total_fill_size_64", n.total_fill_size_64)?;
            set_opt(&dict, "total_unfilled_size_64", n.total_unfilled_size_64)?;
            set_opt(&dict, "cancelled_size_64", n.cancelled_size_64)?;
            set_opt(&dict, "text", n.text.clone())?;
            set_opt(&dict, "report_text", n.report_text.clone())?;
            set_opt(&dict, "ssboe", n.ssboe)?;
            set_opt(&dict, "usecs", n.usecs)?;
        }
        RithmicMessage::AccountPnLPositionUpdate(p) => {
            set_opt(&dict, "is_snapshot", p.is_snapshot)?;
            set_opt(&dict, "account_id", p.account_id.clone())?;
            set_opt(&dict, "fcm_id", p.fcm_id.clone())?;
            set_opt(&dict, "ib_id", p.ib_id.clone())?;
            set_opt(&dict, "account_balance", p.account_balance.clone())?;
            set_opt(&dict, "open_position_pnl", p.open_position_pnl.clone())?;
            set_opt(&dict, "closed_position_pnl", p.closed_position_pnl.clone())?;
            set_opt(&dict, "day_pnl", p.day_pnl.clone())?;
            set_opt(&dict, "net_quantity", p.net_quantity)?;
            set_opt(&dict, "open_position_quantity", p.open_position_quantity)?;
            set_opt(
                &dict,
                "closed_position_quantity",
                p.closed_position_quantity,
            )?;
            set_opt(&dict, "margin_balance", p.margin_balance.clone())?;
            set_opt(
                &dict,
                "available_buying_power",
                p.available_buying_power.clone(),
            )?;
            set_opt(&dict, "ssboe", p.ssboe)?;
            set_opt(&dict, "usecs", p.usecs)?;
        }
        RithmicMessage::InstrumentPnLPositionUpdate(p) => {
            set_opt(&dict, "is_snapshot", p.is_snapshot)?;
            set_opt(&dict, "account_id", p.account_id.clone())?;
            set_opt(&dict, "symbol", p.symbol.clone())?;
            set_opt(&dict, "exchange", p.exchange.clone())?;
            set_opt(&dict, "product_code", p.product_code.clone())?;
            set_opt(&dict, "instrument_type", p.instrument_type.clone())?;
            set_opt(&dict, "net_quantity", p.net_quantity)?;
            set_opt(&dict, "open_position_quantity", p.open_position_quantity)?;
            set_opt(
                &dict,
                "closed_position_quantity",
                p.closed_position_quantity,
            )?;
            set_opt(&dict, "avg_open_fill_price", p.avg_open_fill_price)?;
            set_opt(&dict, "day_pnl", p.day_pnl)?;
            set_opt(&dict, "open_position_pnl", p.open_position_pnl.clone())?;
            set_opt(&dict, "closed_position_pnl", p.closed_position_pnl.clone())?;
            set_opt(&dict, "ssboe", p.ssboe)?;
            set_opt(&dict, "usecs", p.usecs)?;
        }
        RithmicMessage::TimeBar(bar) => {
            set_opt(&dict, "symbol", bar.symbol.clone())?;
            set_opt(&dict, "exchange", bar.exchange.clone())?;
            set_opt(&dict, "bar_type", bar.r#type)?;
            set_opt(&dict, "period", bar.period.clone())?;
            set_opt(&dict, "marker", bar.marker)?;
            set_opt(&dict, "open", bar.open_price)?;
            set_opt(&dict, "high", bar.high_price)?;
            set_opt(&dict, "low", bar.low_price)?;
            set_opt(&dict, "close", bar.close_price)?;
            set_opt(&dict, "volume", bar.volume)?;
            set_opt(&dict, "num_trades", bar.num_trades)?;
            set_opt(&dict, "bid_volume", bar.bid_volume)?;
            set_opt(&dict, "ask_volume", bar.ask_volume)?;
            set_opt(&dict, "settlement_price", bar.settlement_price)?;
        }
        RithmicMessage::TickBar(bar) => {
            set_opt(&dict, "symbol", bar.symbol.clone())?;
            set_opt(&dict, "exchange", bar.exchange.clone())?;
            set_opt(&dict, "bar_type", bar.r#type)?;
            set_opt(&dict, "type_specifier", bar.type_specifier.clone())?;
            set_opt(&dict, "open", bar.open_price)?;
            set_opt(&dict, "high", bar.high_price)?;
            set_opt(&dict, "low", bar.low_price)?;
            set_opt(&dict, "close", bar.close_price)?;
            set_opt(&dict, "volume", bar.volume)?;
            set_opt(&dict, "num_trades", bar.num_trades)?;
            dict.set_item("data_bar_ssboe", &bar.data_bar_ssboe)?;
            dict.set_item("data_bar_usecs", &bar.data_bar_usecs)?;
        }
        RithmicMessage::TradeRoute(route) => {
            set_opt(&dict, "exchange", route.exchange.clone())?;
            set_opt(&dict, "trade_route", route.trade_route.clone())?;
            set_opt(&dict, "is_default", route.is_default)?;
            set_opt(&dict, "status", route.status.clone())?;
            set_opt(&dict, "fcm_id", route.fcm_id.clone())?;
            set_opt(&dict, "ib_id", route.ib_id.clone())?;
        }
        RithmicMessage::BracketUpdates(b) => {
            set_opt(&dict, "account_id", b.account_id.clone())?;
            set_opt(&dict, "basket_id", b.basket_id.clone())?;
            set_opt(&dict, "stop_ticks", b.stop_ticks)?;
            set_opt(&dict, "stop_quantity", b.stop_quantity)?;
            set_opt(&dict, "target_ticks", b.target_ticks)?;
            set_opt(&dict, "target_quantity", b.target_quantity)?;
        }
        RithmicMessage::AccountRmsUpdates(r) => {
            set_opt(&dict, "account_id", r.account_id.clone())?;
            set_opt(
                &dict,
                "auto_liq_threshold_current_value",
                r.auto_liq_threshold_current_value.clone(),
            )?;
        }
        RithmicMessage::ResponseLogin(login) => {
            set_opt(&dict, "template_version", login.template_version.clone())?;
            set_opt(&dict, "unique_user_id", login.unique_user_id.clone())?;
            set_opt(&dict, "heartbeat_interval", login.heartbeat_interval)?;
            set_opt(&dict, "fcm_id", login.fcm_id.clone())?;
            set_opt(&dict, "ib_id", login.ib_id.clone())?;
        }
        RithmicMessage::ResponseLoginInfo(info) => {
            set_opt(&dict, "user", info.user.clone())?;
            set_opt(&dict, "fcm_id", info.fcm_id.clone())?;
            set_opt(&dict, "ib_id", info.ib_id.clone())?;
            set_opt(&dict, "first_name", info.first_name.clone())?;
            set_opt(&dict, "last_name", info.last_name.clone())?;
            set_opt(&dict, "email_address", info.email_address.clone())?;
            set_opt(&dict, "user_type", info.user_type)?;
        }
        RithmicMessage::ResponseReferenceData(data) => {
            set_opt(&dict, "symbol", data.symbol.clone())?;
            set_opt(&dict, "exchange", data.exchange.clone())?;
            set_opt(&dict, "product_code", data.product_code.clone())?;
            set_opt(&dict, "instrument_type", data.instrument_type.clone())?;
            set_opt(&dict, "underlying_symbol", data.underlying_symbol.clone())?;
            set_opt(&dict, "expiration_date", data.expiration_date.clone())?;
            set_opt(&dict, "tick_size", data.min_qprice_change)?;
            set_opt(&dict, "point_value", data.single_point_value)?;
            set_opt(&dict, "is_tradable", data.is_tradable.clone())?;
        }
        RithmicMessage::ResponseFrontMonthContract(data) => {
            set_opt(&dict, "symbol", data.symbol.clone())?;
            set_opt(&dict, "exchange", data.exchange.clone())?;
            set_opt(&dict, "trading_symbol", data.trading_symbol.clone())?;
            set_opt(&dict, "trading_exchange", data.trading_exchange.clone())?;
            set_opt(&dict, "symbol_name", data.symbol_name.clone())?;
        }
        RithmicMessage::ResponseRithmicSystemInfo(info) => {
            dict.set_item("system_name", &info.system_name)?;
            dict.set_item("has_aggregated_quotes", &info.has_aggregated_quotes)?;
        }
        RithmicMessage::ResponseNewOrder(order) => {
            set_opt(&dict, "basket_id", order.basket_id.clone())?;
            set_opt(&dict, "user_tag", order.user_tag.clone())?;
        }
        RithmicMessage::ResponseBracketOrder(order) => {
            set_opt(&dict, "basket_id", order.basket_id.clone())?;
            set_opt(&dict, "user_tag", order.user_tag.clone())?;
        }
        RithmicMessage::ResponseCancelOrder(order) => {
            set_opt(&dict, "basket_id", order.basket_id.clone())?;
        }
        RithmicMessage::ResponseSearchSymbols(symbol) => {
            set_opt(&dict, "symbol", symbol.symbol.clone())?;
            set_opt(&dict, "exchange", symbol.exchange.clone())?;
            set_opt(&dict, "symbol_name", symbol.symbol_name.clone())?;
            set_opt(&dict, "instrument_type", symbol.instrument_type.clone())?;
            set_opt(&dict, "product_code", symbol.product_code.clone())?;
        }
        RithmicMessage::ResponseTradeRoutes(route) => {
            set_opt(&dict, "exchange", route.exchange.clone())?;
            set_opt(&dict, "trade_route", route.trade_route.clone())?;
            set_opt(&dict, "is_default", route.is_default)?;
        }
        RithmicMessage::ResponseGetVolumeAtPrice(volume) => {
            set_opt(&dict, "symbol", volume.symbol.clone())?;
            set_opt(&dict, "exchange", volume.exchange.clone())?;
            dict.set_item("trade_price", &volume.trade_price)?;
            dict.set_item("volume_at_price_64", &volume.volume_at_price_64)?;
        }
        RithmicMessage::Reject(reject) => {
            dict.set_item("rp_code", &reject.rp_code)?;
        }
        RithmicMessage::ForcedLogout(_)
        | RithmicMessage::ConnectionError
        | RithmicMessage::HeartbeatTimeout => {}
        _ => {
            // Keep an inspectable fallback for less common frames.
            dict.set_item("debug", format!("{message:?}"))?;
        }
    }
    Ok(dict.into_any().unbind())
}

fn response_message_event(
    py: Python<'_>,
    response: &RithmicResponse,
    plant: &str,
) -> PyResult<Py<PyMessageEvent>> {
    let fields = build_message_fields(py, &response.message)?;
    let event = PyMessageEvent {
        plant: plant.to_string(),
        message_type: message_type_name(&response.message),
        request_id: response.request_id.clone(),
        source: response.source.clone(),
        is_update: response.is_update,
        has_more: response.has_more,
        multi_response: response.multi_response,
        has_error: response.error.is_some(),
        error: response.error.as_ref().map(ToString::to_string),
        rp_code: response
            .rp_code()
            .map(|codes| codes.to_vec())
            .unwrap_or_default(),
        data: fields,
    };
    Py::new(py, event)
}

fn response_events(
    py: Python<'_>,
    responses: &[RithmicResponse],
    plant: &str,
) -> PyResult<Vec<Py<PyMessageEvent>>> {
    responses
        .iter()
        .map(|response| response_message_event(py, response, plant))
        .collect()
}

// ---------------------------------------------------------------------------
// Order construction from Python mappings / objects
// ---------------------------------------------------------------------------

fn parse_order(obj: &Bound<'_, PyAny>) -> PyResult<RithmicOrder> {
    let symbol = obj_get_str(obj, "symbol")
        .ok_or_else(|| PyValueError::new_err("order requires a non-empty symbol"))?;
    let exchange = obj_get_str(obj, "exchange")
        .ok_or_else(|| PyValueError::new_err("order requires a non-empty exchange"))?;
    let quantity = obj_get_u64(obj, "quantity").unwrap_or(1);
    let side_raw = obj_get_str(obj, "side")
        .or_else(|| obj_get_str(obj, "transaction_type"))
        .or_else(|| obj_get_str(obj, "action"))
        .unwrap_or_else(|| "BUY".to_string());
    let side = parse_order_side(&side_raw)?;

    let type_raw = obj_get_str(obj, "price_type")
        .or_else(|| obj_get_str(obj, "order_type"))
        .unwrap_or_else(|| {
            if obj_get_f64(obj, "price").is_some() {
                "LIMIT".to_string()
            } else {
                "MARKET".to_string()
            }
        });
    let price_type = parse_order_type(&type_raw)?;

    let duration_raw = obj_get_str(obj, "duration")
        .or_else(|| obj_get_str(obj, "time_in_force"))
        .or_else(|| obj_get_str(obj, "tif"))
        .unwrap_or_else(|| "DAY".to_string());
    let duration = parse_tif(&duration_raw)?;

    let mut order = RithmicOrder::new()
        .symbol(symbol)
        .exchange(exchange)
        .quantity(quantity)
        .transaction_type(side)
        .price_type(price_type)
        .duration(duration);

    if let Some(price) = obj_get_f64(obj, "price") {
        order = order.price(price);
    }
    if let Some(trigger) = obj_get_f64(obj, "trigger_price") {
        order = order.trigger_price(trigger);
    }
    if let Some(tag) = obj_get_str(obj, "user_tag").or_else(|| obj_get_str(obj, "localid")) {
        order = order.user_tag(tag);
    }
    if let Some(route) = obj_get_str(obj, "trade_route") {
        order = order.trade_route(route);
    }
    if let Some(window) = obj_get_str(obj, "window_name") {
        order = order.window_name(window);
    }
    if let Some(ssboe) = obj_get_u64(obj, "cancel_at_ssboe") {
        order = order.cancel_at_ssboe(ssboe as i32);
    }
    if let Some(secs) = obj_get_u64(obj, "cancel_after_secs") {
        order = order.cancel_after_secs(secs as i32);
    }
    if let Some(ssboe) = obj_get_u64(obj, "release_at_ssboe") {
        order = order.release_at_ssboe(ssboe as i32);
    }
    if let Some(manual) = obj_get_str(obj, "manual_or_auto") {
        if manual.eq_ignore_ascii_case("manual") {
            order = order.manual_or_auto(rithmic_rs::ManualOrAutoEntry::Manual);
        } else {
            order = order.manual_or_auto(rithmic_rs::ManualOrAutoEntry::Auto);
        }
    }

    order.validate().map_err(py_error)?;
    Ok(order)
}

fn parse_bracket_order(obj: &Bound<'_, PyAny>) -> PyResult<RithmicBracketOrder> {
    let symbol = obj_get_str(obj, "symbol")
        .ok_or_else(|| PyValueError::new_err("bracket order requires symbol"))?;
    let exchange = obj_get_str(obj, "exchange")
        .ok_or_else(|| PyValueError::new_err("bracket order requires exchange"))?;
    let quantity = obj_get_u64(obj, "quantity").unwrap_or(1);
    let action = parse_order_side(
        &obj_get_str(obj, "action")
            .or_else(|| obj_get_str(obj, "side"))
            .unwrap_or_else(|| "BUY".into()),
    )?;
    let price_type = parse_order_type(
        &obj_get_str(obj, "price_type")
            .or_else(|| obj_get_str(obj, "order_type"))
            .unwrap_or_else(|| "LIMIT".into()),
    )?;
    let duration = parse_tif(
        &obj_get_str(obj, "duration")
            .or_else(|| obj_get_str(obj, "time_in_force"))
            .unwrap_or_else(|| "DAY".into()),
    )?;

    let mut bracket = RithmicBracketOrder::new()
        .symbol(symbol)
        .exchange(exchange)
        .quantity(quantity)
        .action(action)
        .price_type(price_type)
        .duration(duration);

    if let Some(price) = obj_get_f64(obj, "price") {
        bracket = bracket.price(price);
    }
    if let Some(trigger) = obj_get_f64(obj, "trigger_price") {
        bracket = bracket.trigger_price(trigger);
    }
    if let Some(localid) = obj_get_str(obj, "localid").or_else(|| obj_get_str(obj, "user_tag")) {
        bracket = bracket.localid(localid);
    }
    if let Some(route) = obj_get_str(obj, "trade_route") {
        bracket = bracket.trade_route(route);
    }
    if let Some(window) = obj_get_str(obj, "window_name") {
        bracket = bracket.window_name(window);
    }

    if let Some(targets) = py_any_get(obj, "targets") {
        let pairs = targets.extract::<Vec<(u64, i32)>>().map_err(|_| {
            PyValueError::new_err("targets must be a list of (quantity, ticks) pairs")
        })?;
        bracket = bracket.targets(pairs);
    } else if let Some(target_ticks) = py_any_get(obj, "target_ticks") {
        let ticks = target_ticks
            .extract::<i32>()
            .or_else(|_| {
                target_ticks
                    .extract::<Vec<i32>>()
                    .map(|v| v.first().copied().unwrap_or(0))
            })
            .map_err(|_| PyValueError::new_err("target_ticks must be int or list[int]"))?;
        bracket = bracket.target(ticks);
    } else if let Some(target) = obj_get_u64(obj, "target") {
        bracket = bracket.target(target as i32);
    }

    if let Some(stops) = py_any_get(obj, "stops") {
        let pairs = stops.extract::<Vec<(u64, i32)>>().map_err(|_| {
            PyValueError::new_err("stops must be a list of (quantity, ticks) pairs")
        })?;
        bracket = bracket.stops(pairs);
    } else if let Some(stop_ticks) = py_any_get(obj, "stop_ticks") {
        let ticks = stop_ticks
            .extract::<i32>()
            .or_else(|_| {
                stop_ticks
                    .extract::<Vec<i32>>()
                    .map(|v| v.first().copied().unwrap_or(0))
            })
            .map_err(|_| PyValueError::new_err("stop_ticks must be int or list[int]"))?;
        bracket = bracket.stop(ticks);
    } else if let Some(stop) = obj_get_u64(obj, "stop") {
        bracket = bracket.stop(stop as i32);
    }

    bracket.build().map_err(py_error)
}

fn parse_oco_order(obj: &Bound<'_, PyAny>) -> PyResult<RithmicOcoOrder> {
    let legs_obj =
        py_any_get(obj, "legs").ok_or_else(|| PyValueError::new_err("OCO order requires legs"))?;
    let legs = legs_obj
        .extract::<Vec<Bound<'_, PyAny>>>()
        .map_err(|_| PyValueError::new_err("legs must be a sequence of order mappings"))?;
    let mut legs_built = Vec::new();
    for leg in legs {
        let symbol = obj_get_str(&leg, "symbol")
            .ok_or_else(|| PyValueError::new_err("OCO leg requires symbol"))?;
        let exchange = obj_get_str(&leg, "exchange")
            .ok_or_else(|| PyValueError::new_err("OCO leg requires exchange"))?;
        let side = parse_order_side(
            &obj_get_str(&leg, "side")
                .or_else(|| obj_get_str(&leg, "transaction_type"))
                .unwrap_or_else(|| "BUY".into()),
        )?;
        let price_type =
            parse_order_type(&obj_get_str(&leg, "price_type").unwrap_or_else(|| "LIMIT".into()))?;
        let duration = parse_tif(&obj_get_str(&leg, "duration").unwrap_or_else(|| "DAY".into()))?;
        let mut leg_builder = RithmicOcoOrderLeg::new()
            .symbol(symbol)
            .exchange(exchange)
            .quantity(obj_get_u64(&leg, "quantity").unwrap_or(1))
            .transaction_type(side)
            .price_type(price_type)
            .duration(duration);
        if let Some(price) = obj_get_f64(&leg, "price") {
            leg_builder = leg_builder.price(price);
        }
        if let Some(trigger) = obj_get_f64(&leg, "trigger_price") {
            leg_builder = leg_builder.trigger_price(trigger);
        }
        if let Some(tag) = obj_get_str(&leg, "user_tag") {
            leg_builder = leg_builder.user_tag(tag);
        }
        if let Some(route) = obj_get_str(&leg, "trade_route") {
            leg_builder = leg_builder.trade_route(route);
        }
        legs_built.push(leg_builder.build().map_err(py_error)?);
    }

    RithmicOcoOrder::new()
        .legs(legs_built)
        .build()
        .map_err(py_error)
}

fn parse_modify_order(obj: &Bound<'_, PyAny>) -> PyResult<RithmicModifyOrder> {
    let id = obj_get_str(obj, "id")
        .or_else(|| obj_get_str(obj, "basket_id"))
        .ok_or_else(|| PyValueError::new_err("modify_order requires id/basket_id"))?;
    let symbol = obj_get_str(obj, "symbol")
        .ok_or_else(|| PyValueError::new_err("modify_order requires symbol"))?;
    let exchange = obj_get_str(obj, "exchange")
        .ok_or_else(|| PyValueError::new_err("modify_order requires exchange"))?;
    let quantity = obj_get_u64(obj, "quantity").unwrap_or(1);
    let price_type = parse_order_type(
        &obj_get_str(obj, "price_type")
            .or_else(|| obj_get_str(obj, "order_type"))
            .unwrap_or_else(|| "LIMIT".into()),
    )?;
    let mut modify = RithmicModifyOrder::new()
        .id(id)
        .symbol(symbol)
        .exchange(exchange)
        .quantity(quantity)
        .price_type(price_type);
    if let Some(price) = obj_get_f64(obj, "price") {
        modify = modify.price(price);
    }
    if let Some(trigger) = obj_get_f64(obj, "trigger_price") {
        modify = modify.trigger_price(trigger);
    }
    modify.validate().map_err(py_error)?;
    Ok(modify)
}

// ---------------------------------------------------------------------------
// Client, callbacks and watchers
// ---------------------------------------------------------------------------

#[derive(Default)]
struct CallbackRegistry {
    callbacks: HashMap<String, Vec<Py<PyAny>>>,
}

struct ClientInner {
    config: RithmicConfig,
    account: RithmicAccount,
    policy: Option<ReconnectPolicy>,
    ticker: Mutex<Option<RithmicTickerPlantHandle>>,
    order: Mutex<Option<RithmicOrderPlantHandle>>,
    pnl: Mutex<Option<RithmicPnlPlantHandle>>,
    history: Mutex<Option<RithmicHistoryPlantHandle>>,
    order_tracker: Mutex<OrderStateTracker>,
    callbacks: Mutex<CallbackRegistry>,
    event_loop: Mutex<Option<Py<PyAny>>>,
}

fn callback_keys(plant: &str) -> Vec<String> {
    match plant {
        "ticker" => vec![
            "ticker".into(),
            "update".into(),
            "market_data".into(),
            "all".into(),
        ],
        "order" => vec![
            "order".into(),
            "order_update".into(),
            "fill".into(),
            "all".into(),
        ],
        "pnl" => vec!["pnl".into(), "pnl_update".into(), "all".into()],
        "history" => vec!["history".into(), "bar".into(), "all".into()],
        "supervisor" => vec!["supervisor".into(), "event".into(), "all".into()],
        _ => vec![plant.into(), "all".into()],
    }
}

fn collect_callbacks(inner: &ClientInner, keys: &[String], py: Python<'_>) -> Vec<Py<PyAny>> {
    let registry = match inner.callbacks.lock() {
        Ok(registry) => registry,
        Err(poisoned) => poisoned.into_inner(),
    };
    let mut result = Vec::new();
    for key in keys {
        if let Some(list) = registry.callbacks.get(key) {
            for callback in list {
                result.push(callback.clone_ref(py));
            }
        }
    }
    result
}

fn dispatch_update(inner: &Arc<ClientInner>, plant: &str, response: &RithmicResponse) {
    Python::with_gil(|py| {
        let keys = callback_keys(plant);
        let has_callbacks = {
            let registry = match inner.callbacks.lock() {
                Ok(registry) => registry,
                Err(poisoned) => poisoned.into_inner(),
            };
            keys.iter().any(|key| registry.callbacks.contains_key(key))
        };
        if !has_callbacks {
            return;
        }
        if let Ok(event) = response_message_event(py, response, plant) {
            let payload: Py<PyAny> = event.into_any();
            let callbacks = collect_callbacks(inner, &keys, py);
            let event_loop = inner
                .event_loop
                .lock()
                .ok()
                .and_then(|slot| slot.as_ref().map(|obj| obj.clone_ref(py)));
            for callback in callbacks {
                if let Some(loop_obj) = &event_loop {
                    if let Ok(scheduler) = loop_obj.bind(py).getattr("call_soon_threadsafe") {
                        let _ = scheduler.call1((callback.clone_ref(py), payload.clone_ref(py)));
                        continue;
                    }
                }
                let _ = callback.bind(py).call1((payload.clone_ref(py),));
            }
        }
    });
}

fn supervisor_event_payload(
    py: Python<'_>,
    plant: &str,
    event: &SupervisorEvent,
) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("plant", plant)?;
    match event {
        SupervisorEvent::Connected { plant, attempt } => {
            dict.set_item("type", "connected")?;
            dict.set_item("plant", plant)?;
            dict.set_item("attempt", *attempt)?;
        }
        SupervisorEvent::Disconnected {
            plant,
            error,
            attempt,
        } => {
            dict.set_item("type", "disconnected")?;
            dict.set_item("plant", plant)?;
            dict.set_item("error", error.to_string())?;
            dict.set_item("attempt", *attempt)?;
        }
        SupervisorEvent::Reconnecting {
            plant,
            attempt,
            delay,
        } => {
            dict.set_item("type", "reconnecting")?;
            dict.set_item("plant", plant)?;
            dict.set_item("attempt", *attempt)?;
            dict.set_item("delay_secs", delay.as_secs_f64())?;
        }
        SupervisorEvent::Fatal { plant, error } => {
            dict.set_item("type", "fatal")?;
            dict.set_item("plant", plant)?;
            dict.set_item("error", error.to_string())?;
        }
        _ => {
            dict.set_item("type", "unknown")?;
        }
    }
    Ok(dict.into_any().unbind())
}

fn dispatch_supervisor(inner: &Arc<ClientInner>, plant: &str, event: &SupervisorEvent) {
    Python::with_gil(|py| {
        let keys = callback_keys("supervisor");
        let callbacks = collect_callbacks(inner, &keys, py);
        if callbacks.is_empty() {
            return;
        }
        let payload = match supervisor_event_payload(py, plant, event) {
            Ok(payload) => payload,
            Err(_) => return,
        };
        let event_loop = inner
            .event_loop
            .lock()
            .ok()
            .and_then(|slot| slot.as_ref().map(|obj| obj.clone_ref(py)));
        for callback in callbacks {
            if let Some(loop_obj) = &event_loop {
                if let Ok(scheduler) = loop_obj.bind(py).getattr("call_soon_threadsafe") {
                    let _ = scheduler.call1((callback.clone_ref(py), payload.clone_ref(py)));
                    continue;
                }
            }
            let _ = callback.bind(py).call1((payload.clone_ref(py),));
        }
    });
}

fn spawn_ticker_watchers(inner: &Arc<ClientInner>, handle: &RithmicTickerPlantHandle) {
    let inner_updates = Arc::clone(inner);
    let mut update_handle = handle.clone();
    runtime().spawn(async move {
        loop {
            match update_handle.subscription_receiver.recv().await {
                Ok(response) => dispatch_update(&inner_updates, "ticker", &response),
                Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                    update_handle.record_lag(skipped);
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    let inner_events = Arc::clone(inner);
    let mut events = handle.subscribe_events();
    runtime().spawn(async move {
        while let Ok(event) = events.recv().await {
            dispatch_supervisor(&inner_events, "ticker", &event);
        }
    });
}

fn spawn_order_watchers(inner: &Arc<ClientInner>, handle: &RithmicOrderPlantHandle) {
    let inner_updates = Arc::clone(inner);
    let mut update_handle = handle.clone();
    runtime().spawn(async move {
        loop {
            match update_handle.subscription_receiver.recv().await {
                Ok(response) => {
                    if let RithmicMessage::TradeRoute(route) = &response.message {
                        let route = route.clone();
                        let _ = update_handle.record_trade_route(&route).await;
                    }
                    if let Ok(mut tracker) = inner_updates.order_tracker.lock() {
                        tracker.apply_response(&response);
                    }
                    dispatch_update(&inner_updates, "order", &response);
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                    update_handle.record_lag(skipped);
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    let inner_events = Arc::clone(inner);
    let mut events = handle.subscribe_events();
    runtime().spawn(async move {
        while let Ok(event) = events.recv().await {
            dispatch_supervisor(&inner_events, "order", &event);
        }
    });
}

fn spawn_pnl_watchers(inner: &Arc<ClientInner>, handle: &RithmicPnlPlantHandle) {
    let inner_updates = Arc::clone(inner);
    let mut update_handle = handle.clone();
    runtime().spawn(async move {
        loop {
            match update_handle.subscription_receiver.recv().await {
                Ok(response) => dispatch_update(&inner_updates, "pnl", &response),
                Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                    update_handle.record_lag(skipped);
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    let inner_events = Arc::clone(inner);
    let mut events = handle.subscribe_events();
    runtime().spawn(async move {
        while let Ok(event) = events.recv().await {
            dispatch_supervisor(&inner_events, "pnl", &event);
        }
    });
}

fn spawn_history_watchers(inner: &Arc<ClientInner>, handle: &RithmicHistoryPlantHandle) {
    let inner_updates = Arc::clone(inner);
    let mut update_handle = handle.clone();
    runtime().spawn(async move {
        loop {
            match update_handle.subscription_receiver.recv().await {
                Ok(response) => dispatch_update(&inner_updates, "history", &response),
                Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                    update_handle.record_lag(skipped);
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    });
}

impl ClientInner {
    fn connect_ticker(self: &Arc<Self>, py: Python<'_>) -> PyResult<RithmicTickerPlantHandle> {
        let mut slot = self
            .ticker
            .lock()
            .map_err(|_| PyRuntimeError::new_err("lock poisoned"))?;
        if let Some(handle) = slot.as_ref() {
            return Ok(handle.clone());
        }

        let config = self.config.clone();
        let policy = self.policy.clone();
        let handle = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    let plant = match &policy {
                        Some(policy) => {
                            RithmicTickerPlant::connect_with_supervisor(
                                &config,
                                ConnectStrategy::Simple,
                                policy.clone(),
                            )
                            .await?
                        }
                        None => {
                            RithmicTickerPlant::connect(&config, ConnectStrategy::Simple).await?
                        }
                    };
                    Ok::<_, RithmicError>(plant.get_handle())
                })
            })
            .map_err(py_error)?;

        // Start watchers before login so initial connection events and
        // subscription acknowledgements are observable by callbacks.
        spawn_ticker_watchers(self, &handle);

        let login_handle = handle.clone();
        if let Err(error) = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    match login_handle.login().await {
                        Ok(response) if response.error.is_none() => Ok(()),
                        Ok(response) => Err(response.error.unwrap_or(RithmicError::EmptyResponse)),
                        Err(error) => Err(error),
                    }
                })
            })
            .map_err(py_error)
        {
            handle.abort();
            return Err(error);
        }

        *slot = Some(handle.clone());
        Ok(handle)
    }

    fn connect_order(self: &Arc<Self>, py: Python<'_>) -> PyResult<RithmicOrderPlantHandle> {
        let mut slot = self
            .order
            .lock()
            .map_err(|_| PyRuntimeError::new_err("lock poisoned"))?;
        if let Some(handle) = slot.as_ref() {
            return Ok(handle.clone());
        }
        if self.account.account_id.is_empty() {
            return Err(PyValueError::new_err(
                "order methods require account_id/fcm_id/ib_id",
            ));
        }

        let config = self.config.clone();
        let policy = self.policy.clone();
        let account = self.account.clone();
        let handle = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    let plant = match &policy {
                        Some(policy) => {
                            RithmicOrderPlant::connect_with_supervisor(
                                &config,
                                ConnectStrategy::Simple,
                                policy.clone(),
                            )
                            .await?
                        }
                        None => {
                            RithmicOrderPlant::connect(&config, ConnectStrategy::Simple).await?
                        }
                    };
                    Ok::<_, RithmicError>(plant.get_handle(&account))
                })
            })
            .map_err(py_error)?;

        spawn_order_watchers(self, &handle);

        let login_handle = handle.clone();
        if let Err(error) = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    match login_handle.login().await {
                        Ok(response) if response.error.is_none() => Ok(()),
                        Ok(response) => Err(response.error.unwrap_or(RithmicError::EmptyResponse)),
                        Err(error) => Err(error),
                    }
                })
            })
            .map_err(py_error)
        {
            handle.abort();
            return Err(error);
        }

        *slot = Some(handle.clone());
        Ok(handle)
    }

    fn connect_pnl(self: &Arc<Self>, py: Python<'_>) -> PyResult<RithmicPnlPlantHandle> {
        let mut slot = self
            .pnl
            .lock()
            .map_err(|_| PyRuntimeError::new_err("lock poisoned"))?;
        if let Some(handle) = slot.as_ref() {
            return Ok(handle.clone());
        }
        if self.account.account_id.is_empty() {
            return Err(PyValueError::new_err(
                "PnL methods require account_id/fcm_id/ib_id",
            ));
        }

        let config = self.config.clone();
        let policy = self.policy.clone();
        let account = self.account.clone();
        let handle = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    let plant = match &policy {
                        Some(policy) => {
                            RithmicPnlPlant::connect_with_supervisor(
                                &config,
                                ConnectStrategy::Simple,
                                policy.clone(),
                            )
                            .await?
                        }
                        None => RithmicPnlPlant::connect(&config, ConnectStrategy::Simple).await?,
                    };
                    Ok::<_, RithmicError>(plant.get_handle(&account))
                })
            })
            .map_err(py_error)?;

        spawn_pnl_watchers(self, &handle);

        let login_handle = handle.clone();
        if let Err(error) = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    match login_handle.login().await {
                        Ok(response) if response.error.is_none() => Ok(()),
                        Ok(response) => Err(response.error.unwrap_or(RithmicError::EmptyResponse)),
                        Err(error) => Err(error),
                    }
                })
            })
            .map_err(py_error)
        {
            handle.abort();
            return Err(error);
        }

        *slot = Some(handle.clone());
        Ok(handle)
    }

    fn connect_history(self: &Arc<Self>, py: Python<'_>) -> PyResult<RithmicHistoryPlantHandle> {
        let mut slot = self
            .history
            .lock()
            .map_err(|_| PyRuntimeError::new_err("lock poisoned"))?;
        if let Some(handle) = slot.as_ref() {
            return Ok(handle.clone());
        }

        let config = self.config.clone();
        let policy = self.policy.clone();
        let handle = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    let plant = match &policy {
                        Some(policy) => {
                            RithmicHistoryPlant::connect_with_supervisor(
                                &config,
                                ConnectStrategy::Simple,
                                policy.clone(),
                            )
                            .await?
                        }
                        None => {
                            RithmicHistoryPlant::connect(&config, ConnectStrategy::Simple).await?
                        }
                    };
                    Ok::<_, RithmicError>(plant.get_handle())
                })
            })
            .map_err(py_error)?;

        spawn_history_watchers(self, &handle);

        let login_handle = handle.clone();
        if let Err(error) = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    match login_handle.login().await {
                        Ok(response) if response.error.is_none() => Ok(()),
                        Ok(response) => Err(response.error.unwrap_or(RithmicError::EmptyResponse)),
                        Err(error) => Err(error),
                    }
                })
            })
            .map_err(py_error)
        {
            handle.abort();
            return Err(error);
        }

        *slot = Some(handle.clone());
        Ok(handle)
    }

    fn ticker_handle(&self) -> Option<RithmicTickerPlantHandle> {
        self.ticker.lock().ok().and_then(|slot| slot.clone())
    }

    fn order_handle(&self) -> Option<RithmicOrderPlantHandle> {
        self.order.lock().ok().and_then(|slot| slot.clone())
    }

    fn pnl_handle(&self) -> Option<RithmicPnlPlantHandle> {
        self.pnl.lock().ok().and_then(|slot| slot.clone())
    }

    fn history_handle(&self) -> Option<RithmicHistoryPlantHandle> {
        self.history.lock().ok().and_then(|slot| slot.clone())
    }
}

fn parse_feeds(obj: &Bound<'_, PyAny>) -> PyResult<u32> {
    if let Ok(bits) = obj.extract::<u32>() {
        return Ok(bits);
    }
    if let Ok(value) = obj.extract::<String>() {
        let mut bits = 0u32;
        for part in value.split([',', '|', '+', ' ']) {
            let normalized = part.trim().to_ascii_uppercase().replace(['-', ' '], "_");
            let bit = match normalized.as_str() {
                "" => continue,
                "LAST_TRADE" | "TRADES" | "TRADE" => 1,
                "BBO" | "QUOTE" | "QUOTES" => 2,
                "ORDER_BOOK" | "BOOK" => 4,
                "OPEN" => 8,
                "OPENING_INDICATOR" => 16,
                "HIGH_LOW" => 32,
                "HIGH_BID_LOW_ASK" => 64,
                "CLOSE" => 128,
                "CLOSING_INDICATOR" => 256,
                "SETTLEMENT" => 512,
                "MARKET_MODE" => 1024,
                "OPEN_INTEREST" => 2048,
                "MARGIN_RATE" => 4096,
                "HIGH_PRICE_LIMIT" => 8192,
                "LOW_PRICE_LIMIT" => 16384,
                "PROJECTED_SETTLEMENT" => 32768,
                "ADJUSTED_CLOSE" => 65536,
                other => {
                    return Err(PyValueError::new_err(format!(
                        "unknown market data feed: {other}"
                    )));
                }
            };
            bits |= bit;
        }
        return Ok(bits);
    }
    if let Ok(items) = obj.extract::<Vec<Bound<'_, PyAny>>>() {
        let mut bits = 0u32;
        for item in items {
            bits |= parse_feeds(&item)?;
        }
        return Ok(bits);
    }
    Err(PyValueError::new_err(
        "feeds must be an int, a comma/pipe-separated string, or an iterable of feeds",
    ))
}

fn parse_order_id(obj: &Bound<'_, PyAny>) -> PyResult<String> {
    if let Ok(value) = obj.extract::<String>() {
        if value.is_empty() {
            return Err(PyValueError::new_err("order_id must not be empty"));
        }
        return Ok(value);
    }
    let value = obj_get_str(obj, "id")
        .or_else(|| obj_get_str(obj, "basket_id"))
        .ok_or_else(|| PyValueError::new_err("expected an order_id string or mapping with id"))?;
    Ok(value)
}

fn parse_snapshot_times(
    timeout_secs: Option<f64>,
    idle_timeout_secs: Option<f64>,
) -> SnapshotOptions {
    let mut options = SnapshotOptions::default();
    if let Some(timeout) = timeout_secs {
        options = options.timeout(Duration::from_secs_f64(timeout.max(0.001)));
    }
    if let Some(idle) = idle_timeout_secs {
        options = options.idle_timeout(Duration::from_secs_f64(idle.max(0.0)));
    }
    options
}

#[pyclass(name = "RithmicClient")]
struct PyRithmicClient {
    inner: Arc<ClientInner>,
}

#[pymethods]
impl PyRithmicClient {
    #[new]
    #[pyo3(signature = (user, password, url, beta_url, app_name, app_version, system_name=None, account_id=None, fcm_id=None, ib_id=None, env="demo", reconnect=true, max_attempts=None, initial_backoff_ms=500.0, max_backoff_ms=60000.0, jitter=0.25, stable_session_threshold_secs=30.0, forced_logout_storm_threshold=None, login_timeout_secs=None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        user: String,
        password: String,
        url: String,
        beta_url: String,
        app_name: String,
        app_version: String,
        system_name: Option<String>,
        account_id: Option<String>,
        fcm_id: Option<String>,
        ib_id: Option<String>,
        env: &str,
        reconnect: bool,
        max_attempts: Option<u32>,
        initial_backoff_ms: f64,
        max_backoff_ms: f64,
        jitter: f64,
        stable_session_threshold_secs: f64,
        forced_logout_storm_threshold: Option<usize>,
        login_timeout_secs: Option<f64>,
    ) -> PyResult<Self> {
        let environment = match env.to_ascii_lowercase().as_str() {
            "demo" | "development" => RithmicEnv::Demo,
            "live" | "production" => RithmicEnv::Live,
            "test" => RithmicEnv::Test,
            other => return Err(PyValueError::new_err(format!("unknown env: {other}"))),
        };

        let mut builder: RithmicConfigBuilder = RithmicConfig::builder(environment)
            .url(url)
            .beta_url(beta_url)
            .user(user)
            .password(password)
            .app_name(app_name)
            .app_version(app_version);
        if let Some(system_name) = system_name {
            builder = builder.system_name(system_name);
        }
        let config = builder
            .build()
            .map_err(|e| PyValueError::new_err(e.to_string()))?;

        let account = RithmicAccount::new(
            fcm_id.unwrap_or_default(),
            ib_id.unwrap_or_default(),
            account_id.unwrap_or_default(),
        );

        let policy = if reconnect {
            let mut policy = ReconnectPolicy::new()
                .initial_backoff(Duration::from_secs_f64(
                    (initial_backoff_ms / 1000.0).max(0.001),
                ))
                .max_backoff(Duration::from_secs_f64(
                    (max_backoff_ms / 1000.0).max(0.001),
                ))
                .jitter(jitter)
                .stable_session_threshold(Duration::from_secs_f64(
                    stable_session_threshold_secs.max(0.0),
                ));
            if let Some(max_attempts) = max_attempts {
                policy = policy.max_attempts(max_attempts);
            }
            if let Some(threshold) = forced_logout_storm_threshold {
                policy = policy.forced_logout_storm_threshold(threshold);
            }
            if let Some(timeout) = login_timeout_secs {
                policy =
                    policy.login_timeout((timeout > 0.0).then(|| Duration::from_secs_f64(timeout)));
            }
            Some(policy)
        } else {
            None
        };

        Ok(Self {
            inner: Arc::new(ClientInner {
                config,
                account,
                policy,
                ticker: Mutex::new(None),
                order: Mutex::new(None),
                pnl: Mutex::new(None),
                history: Mutex::new(None),
                order_tracker: Mutex::new(OrderStateTracker::new()),
                callbacks: Mutex::new(CallbackRegistry::default()),
                event_loop: Mutex::new(None),
            }),
        })
    }

    fn __repr__(&self) -> String {
        format!(
            "RithmicClient(system_name={:?}, user={:?}, password=[REDACTED], account_id={:?})",
            self.inner.config.system_name, self.inner.config.user, self.inner.account.account_id
        )
    }

    // ------------------------------------------------------------------
    // Lifecycle and callbacks
    // ------------------------------------------------------------------

    fn set_event_loop(&self, event_loop: Py<PyAny>) {
        if let Ok(mut slot) = self.inner.event_loop.lock() {
            *slot = Some(event_loop);
        }
    }

    fn clear_event_loop(&self) {
        if let Ok(mut slot) = self.inner.event_loop.lock() {
            *slot = None;
        }
    }

    fn register_callback(&self, py: Python<'_>, kind: &str, callback: Py<PyAny>) {
        let kind = kind.to_ascii_lowercase();
        if let Ok(mut registry) = self.inner.callbacks.lock() {
            for key in callback_keys(&kind) {
                if key == "all" && kind != "all" {
                    continue;
                }
                registry
                    .callbacks
                    .entry(key)
                    .or_default()
                    .push(callback.clone_ref(py));
            }
            if kind != "all" {
                registry
                    .callbacks
                    .entry("all".into())
                    .or_default()
                    .push(callback);
            }
        }
    }

    #[pyo3(signature = (kind=None))]
    fn clear_callbacks(&self, kind: Option<&str>) {
        if let Ok(mut registry) = self.inner.callbacks.lock() {
            match kind {
                Some(kind) => {
                    registry.callbacks.remove(&kind.to_ascii_lowercase());
                }
                None => registry.callbacks.clear(),
            }
        }
    }

    fn login(&self, py: Python<'_>) -> PyResult<()> {
        self.inner.connect_ticker(py)?;
        if !self.inner.account.account_id.is_empty()
            && !self.inner.account.fcm_id.is_empty()
            && !self.inner.account.ib_id.is_empty()
        {
            self.inner.connect_order(py)?;
            self.inner.connect_pnl(py)?;
        }
        Ok(())
    }

    fn connect(&self, py: Python<'_>) -> PyResult<()> {
        self.login(py)
    }

    fn start(&self, py: Python<'_>) -> PyResult<()> {
        self.login(py)
    }

    fn login_ticker(&self, py: Python<'_>) -> PyResult<()> {
        self.inner.connect_ticker(py).map(|_| ())
    }

    fn login_order(&self, py: Python<'_>) -> PyResult<()> {
        self.inner.connect_order(py).map(|_| ())
    }

    fn login_pnl(&self, py: Python<'_>) -> PyResult<()> {
        self.inner.connect_pnl(py).map(|_| ())
    }

    fn login_history(&self, py: Python<'_>) -> PyResult<()> {
        self.inner.connect_history(py).map(|_| ())
    }

    fn disconnect(&self, py: Python<'_>) -> PyResult<()> {
        let ticker = self.inner.ticker.lock().ok().and_then(|mut s| s.take());
        let order = self.inner.order.lock().ok().and_then(|mut s| s.take());
        let pnl = self.inner.pnl.lock().ok().and_then(|mut s| s.take());
        let history = self.inner.history.lock().ok().and_then(|mut s| s.take());

        py.allow_threads(move || {
            runtime().block_on(async move {
                if let Some(handle) = ticker {
                    let _ = tokio::time::timeout(Duration::from_secs(5), handle.disconnect()).await;
                    handle.abort();
                }
                if let Some(handle) = order {
                    let _ = tokio::time::timeout(Duration::from_secs(5), handle.disconnect()).await;
                    handle.abort();
                }
                if let Some(handle) = pnl {
                    let _ = tokio::time::timeout(Duration::from_secs(5), handle.disconnect()).await;
                    handle.abort();
                }
                if let Some(handle) = history {
                    let _ = tokio::time::timeout(Duration::from_secs(5), handle.disconnect()).await;
                    handle.abort();
                }
            });
        });
        Ok(())
    }

    fn shutdown(&self, py: Python<'_>) -> PyResult<()> {
        self.disconnect(py)
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.disconnect(py)
    }

    #[pyo3(signature = (plant=None))]
    fn is_connected(&self, plant: Option<&str>) -> bool {
        match plant.unwrap_or("all") {
            "ticker" => self.inner.ticker_handle().is_some_and(|h| h.is_connected()),
            "order" => self.inner.order_handle().is_some_and(|h| h.is_connected()),
            "pnl" => self.inner.pnl_handle().is_some_and(|h| h.is_connected()),
            "history" => self
                .inner
                .history_handle()
                .is_some_and(|h| h.is_connected()),
            "all" => {
                let mut any = false;
                if let Some(h) = self.inner.ticker_handle() {
                    any = true;
                    if !h.is_connected() {
                        return false;
                    }
                }
                if let Some(h) = self.inner.order_handle() {
                    any = true;
                    if !h.is_connected() {
                        return false;
                    }
                }
                if let Some(h) = self.inner.pnl_handle() {
                    any = true;
                    if !h.is_connected() {
                        return false;
                    }
                }
                any
            }
            _ => false,
        }
    }

    fn health(&self, py: Python<'_>, plant: &str) -> PyResult<Py<PyPlantHealth>> {
        let snapshot = match plant {
            "ticker" => self.inner.connect_ticker(py)?.health(),
            "order" => self.inner.connect_order(py)?.health(),
            "pnl" => self.inner.connect_pnl(py)?.health(),
            "history" => self.inner.connect_history(py)?.health(),
            other => return Err(PyValueError::new_err(format!("unknown plant: {other}"))),
        };
        Py::new(py, PyPlantHealth::from(snapshot))
    }

    fn stats(&self, py: Python<'_>, plant: &str) -> PyResult<PySupervisorStats> {
        let stats = match plant {
            "ticker" => self.inner.connect_ticker(py)?.supervisor_stats(),
            "order" => self.inner.connect_order(py)?.supervisor_stats(),
            "pnl" => self.inner.connect_pnl(py)?.supervisor_stats(),
            "history" => self.inner.connect_history(py)?.supervisor_stats(),
            other => return Err(PyValueError::new_err(format!("unknown plant: {other}"))),
        };
        Ok(PySupervisorStats::from(stats))
    }

    fn supervisor_stats(&self, py: Python<'_>, plant: &str) -> PyResult<PySupervisorStats> {
        self.stats(py, plant)
    }

    // ------------------------------------------------------------------
    // Ticker plant
    // ------------------------------------------------------------------

    fn subscribe(
        &self,
        py: Python<'_>,
        symbol: &str,
        exchange: &str,
        feeds: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let bits = parse_feeds(feeds)?;
        let handle = self.inner.connect_ticker(py)?;
        let symbol = symbol.to_string();
        let exchange = exchange.to_string();
        py.allow_threads(move || {
            runtime().block_on(async move {
                let response = handle
                    .subscribe(&symbol, &exchange, MarketData::from_bits(bits))
                    .await
                    .map_err(py_error)?;
                ensure_ok(&response)
            })
        })
    }

    fn unsubscribe(
        &self,
        py: Python<'_>,
        symbol: &str,
        exchange: &str,
        feeds: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let bits = parse_feeds(feeds)?;
        let handle = self.inner.connect_ticker(py)?;
        let symbol = symbol.to_string();
        let exchange = exchange.to_string();
        py.allow_threads(move || {
            runtime().block_on(async move {
                let response = handle
                    .unsubscribe(&symbol, &exchange, MarketData::from_bits(bits))
                    .await
                    .map_err(py_error)?;
                ensure_ok(&response)
            })
        })
    }

    fn subscribe_depth_by_order_update(
        &self,
        py: Python<'_>,
        symbol: &str,
        exchange: &str,
    ) -> PyResult<()> {
        let handle = self.inner.connect_ticker(py)?;
        let symbol = symbol.to_string();
        let exchange = exchange.to_string();
        py.allow_threads(move || {
            runtime().block_on(async move {
                let response = handle
                    .subscribe_depth_by_order_update(&symbol, &exchange)
                    .await
                    .map_err(py_error)?;
                ensure_ok(&response)
            })
        })
    }

    fn unsubscribe_depth_by_order_update(
        &self,
        py: Python<'_>,
        symbol: &str,
        exchange: &str,
    ) -> PyResult<()> {
        let handle = self.inner.connect_ticker(py)?;
        let symbol = symbol.to_string();
        let exchange = exchange.to_string();
        py.allow_threads(move || {
            runtime().block_on(async move {
                let response = handle
                    .unsubscribe_depth_by_order_update(&symbol, &exchange)
                    .await
                    .map_err(py_error)?;
                ensure_ok(&response)
            })
        })
    }

    fn get_depth_by_order_snapshot(
        &self,
        py: Python<'_>,
        symbol: &str,
        exchange: &str,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let handle = self.inner.connect_ticker(py)?;
        let symbol = symbol.to_string();
        let exchange = exchange.to_string();
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    handle.get_depth_by_order_snapshot(&symbol, &exchange).await
                })
            })
            .map_err(py_error)?;
        response_events(py, &responses, "ticker")
    }

    fn get_system_info(&self, py: Python<'_>) -> PyResult<Py<PyMessageEvent>> {
        let handle = self.inner.connect_ticker(py)?;
        let response = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.get_system_info().await })
            })
            .map_err(py_error)?;
        ensure_ok(&response)?;
        response_message_event(py, &response, "ticker")
    }

    fn get_system_info_all(&self, py: Python<'_>) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let handle = self.inner.connect_ticker(py)?;
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.get_system_info().await })
            })
            .map_err(py_error)?;
        response_events(py, &[responses], "ticker")
    }

    fn get_reference_data(
        &self,
        py: Python<'_>,
        symbol: &str,
        exchange: &str,
    ) -> PyResult<Py<PyMessageEvent>> {
        let handle = self.inner.connect_ticker(py)?;
        let symbol = symbol.to_string();
        let exchange = exchange.to_string();
        let response = py
            .allow_threads(move || {
                runtime()
                    .block_on(async move { handle.get_reference_data(&symbol, &exchange).await })
            })
            .map_err(py_error)?;
        ensure_ok(&response)?;
        response_message_event(py, &response, "ticker")
    }

    fn get_instrument_info(
        &self,
        py: Python<'_>,
        symbol: &str,
        exchange: &str,
    ) -> PyResult<PyInstrumentInfo> {
        let handle = self.inner.connect_ticker(py)?;
        let symbol = symbol.to_string();
        let exchange = exchange.to_string();
        let info = py
            .allow_threads(move || {
                runtime()
                    .block_on(async move { handle.get_instrument_info(&symbol, &exchange).await })
            })
            .map_err(py_error)?;
        Ok(PyInstrumentInfo::from(&info))
    }

    fn get_front_month_contract(
        &self,
        py: Python<'_>,
        symbol: &str,
        exchange: &str,
    ) -> PyResult<Py<PyMessageEvent>> {
        let handle = self.inner.connect_ticker(py)?;
        let symbol = symbol.to_string();
        let exchange = exchange.to_string();
        let response = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    handle.get_front_month_contract(&symbol, &exchange).await
                })
            })
            .map_err(py_error)?;
        ensure_ok(&response)?;
        response_message_event(py, &response, "ticker")
    }

    fn front_month_symbol(
        &self,
        py: Python<'_>,
        symbol: &str,
        exchange: &str,
    ) -> PyResult<Option<String>> {
        let event = self.get_front_month_contract(py, symbol, exchange)?;
        let event = event.bind(py);
        let trade = event
            .getattr("trading_symbol")
            .ok()
            .and_then(|v| v.extract::<String>().ok());
        if trade.is_some() {
            return Ok(trade);
        }
        let sym = event
            .getattr("symbol")
            .ok()
            .and_then(|v| v.extract::<String>().ok());
        Ok(sym)
    }

    #[pyo3(signature = (search_text, exchange=None, product_code=None, instrument_type=None, pattern=None))]
    fn search_symbols(
        &self,
        py: Python<'_>,
        search_text: &str,
        exchange: Option<&str>,
        product_code: Option<&str>,
        instrument_type: Option<&str>,
        pattern: Option<&str>,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let handle = self.inner.connect_ticker(py)?;
        let search_text = search_text.to_string();
        let exchange = exchange.map(str::to_string);
        let product_code = product_code.map(str::to_string);
        let instrument_type = match instrument_type {
            Some(value) => Some(
                rithmic_rs::rti::request_search_symbols::InstrumentType::from_str_name(
                    &value.to_ascii_uppercase().replace('-', "_"),
                )
                .or_else(|| match value.to_ascii_lowercase().as_str() {
                    "future" | "futures" => {
                        Some(rithmic_rs::rti::request_search_symbols::InstrumentType::Future)
                    }
                    "option" | "options" => {
                        Some(rithmic_rs::rti::request_search_symbols::InstrumentType::FutureOption)
                    }
                    _ => None,
                })
                .ok_or_else(|| {
                    PyValueError::new_err(format!("unknown instrument_type: {value}"))
                })?,
            ),
            None => None,
        };
        let pattern = match pattern {
            Some(value) => Some(match value.to_ascii_lowercase().as_str() {
                "equals" | "equal" => rithmic_rs::rti::request_search_symbols::Pattern::Equals,
                "contains" => rithmic_rs::rti::request_search_symbols::Pattern::Contains,
                _ => return Err(PyValueError::new_err(format!("unknown pattern: {value}"))),
            }),
            None => None,
        };
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    handle
                        .search_symbols(
                            &search_text,
                            exchange.as_deref(),
                            product_code.as_deref(),
                            instrument_type,
                            pattern,
                        )
                        .await
                })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "ticker")
    }

    #[pyo3(signature = (exchange=None, give_toi_products_only=None))]
    fn get_product_codes(
        &self,
        py: Python<'_>,
        exchange: Option<&str>,
        give_toi_products_only: Option<bool>,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let handle = self.inner.connect_ticker(py)?;
        let exchange = exchange.map(str::to_string);
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    handle
                        .get_product_codes(exchange.as_deref(), give_toi_products_only)
                        .await
                })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "ticker")
    }

    fn get_tick_size_type_table(
        &self,
        py: Python<'_>,
        tick_size_type: &str,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let handle = self.inner.connect_ticker(py)?;
        let tick_size_type = tick_size_type.to_string();
        let responses = py
            .allow_threads(move || {
                runtime()
                    .block_on(async move { handle.get_tick_size_type_table(&tick_size_type).await })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "ticker")
    }

    fn get_volume_at_price(
        &self,
        py: Python<'_>,
        symbol: &str,
        exchange: &str,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let handle = self.inner.connect_ticker(py)?;
        let symbol = symbol.to_string();
        let exchange = exchange.to_string();
        let responses = py
            .allow_threads(move || {
                runtime()
                    .block_on(async move { handle.get_volume_at_price(&symbol, &exchange).await })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "ticker")
    }

    fn get_auxilliary_reference_data(
        &self,
        py: Python<'_>,
        symbol: &str,
        exchange: &str,
    ) -> PyResult<Py<PyMessageEvent>> {
        let handle = self.inner.connect_ticker(py)?;
        let symbol = symbol.to_string();
        let exchange = exchange.to_string();
        let response = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    handle
                        .get_auxilliary_reference_data(&symbol, &exchange)
                        .await
                })
            })
            .map_err(py_error)?;
        ensure_ok(&response)?;
        response_message_event(py, &response, "ticker")
    }

    #[pyo3(signature = (underlying_symbol, exchange, expiration_date=None, feeds=None))]
    fn subscribe_by_underlying(
        &self,
        py: Python<'_>,
        underlying_symbol: &str,
        exchange: &str,
        expiration_date: Option<&str>,
        feeds: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        let bits = match feeds {
            Some(feeds) => parse_feeds(feeds)?,
            None => 2,
        };
        let handle = self.inner.connect_ticker(py)?;
        let underlying_symbol = underlying_symbol.to_string();
        let exchange = exchange.to_string();
        let expiration_date = expiration_date.map(str::to_string);
        py.allow_threads(move || {
            runtime().block_on(async move {
                let response = handle
                    .subscribe_by_underlying(
                        &underlying_symbol,
                        &exchange,
                        expiration_date.as_deref(),
                        MarketData::from_bits(bits),
                    )
                    .await
                    .map_err(py_error)?;
                ensure_ok(&response)
            })
        })
    }

    #[pyo3(signature = (underlying_symbol, exchange, expiration_date=None, feeds=None))]
    fn unsubscribe_by_underlying(
        &self,
        py: Python<'_>,
        underlying_symbol: &str,
        exchange: &str,
        expiration_date: Option<&str>,
        feeds: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        let bits = match feeds {
            Some(feeds) => parse_feeds(feeds)?,
            None => 2,
        };
        let handle = self.inner.connect_ticker(py)?;
        let underlying_symbol = underlying_symbol.to_string();
        let exchange = exchange.to_string();
        let expiration_date = expiration_date.map(str::to_string);
        py.allow_threads(move || {
            runtime().block_on(async move {
                let response = handle
                    .unsubscribe_by_underlying(
                        &underlying_symbol,
                        &exchange,
                        expiration_date.as_deref(),
                        MarketData::from_bits(bits),
                    )
                    .await
                    .map_err(py_error)?;
                ensure_ok(&response)
            })
        })
    }

    // ------------------------------------------------------------------
    // Order plant
    // ------------------------------------------------------------------

    fn subscribe_order_updates(&self, py: Python<'_>) -> PyResult<()> {
        let handle = self.inner.connect_order(py)?;
        py.allow_threads(move || {
            runtime().block_on(async move {
                let response = handle.subscribe_order_updates().await.map_err(py_error)?;
                ensure_ok(&response)
            })
        })
    }

    fn subscribe_bracket_updates(&self, py: Python<'_>) -> PyResult<()> {
        let handle = self.inner.connect_order(py)?;
        py.allow_threads(move || {
            runtime().block_on(async move {
                let response = handle.subscribe_bracket_updates().await.map_err(py_error)?;
                ensure_ok(&response)
            })
        })
    }

    fn place_order(
        &self,
        py: Python<'_>,
        order: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let order = parse_order(order)?;
        let handle = self.inner.connect_order(py)?;
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.place_order(order).await })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "order")
    }

    fn place_bracket_order(
        &self,
        py: Python<'_>,
        order: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let order = parse_bracket_order(order)?;
        let handle = self.inner.connect_order(py)?;
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.place_bracket_order(order).await })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "order")
    }

    fn place_oco_order(
        &self,
        py: Python<'_>,
        order: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let order = parse_oco_order(order)?;
        let handle = self.inner.connect_order(py)?;
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.place_oco_order(order).await })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "order")
    }

    fn modify_order(
        &self,
        py: Python<'_>,
        order: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let order = parse_modify_order(order)?;
        let handle = self.inner.connect_order(py)?;
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.modify_order(order).await })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "order")
    }

    fn cancel_order(
        &self,
        py: Python<'_>,
        order_id: &Bound<'_, PyAny>,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let id = parse_order_id(order_id)?;
        let cancel = RithmicCancelOrder::new().id(id).build().map_err(py_error)?;
        let handle = self.inner.connect_order(py)?;
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.cancel_order(cancel).await })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "order")
    }

    fn cancel_all_orders(&self, py: Python<'_>) -> PyResult<Py<PyMessageEvent>> {
        let cancel = RithmicCancelAllOrders::new().build().map_err(py_error)?;
        let handle = self.inner.connect_order(py)?;
        let response = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.cancel_all_orders(cancel).await })
            })
            .map_err(py_error)?;
        ensure_ok(&response)?;
        response_message_event(py, &response, "order")
    }

    fn show_orders(&self, py: Python<'_>) -> PyResult<Py<PyMessageEvent>> {
        let handle = self.inner.connect_order(py)?;
        let response = py
            .allow_threads(move || runtime().block_on(async move { handle.show_orders().await }))
            .map_err(py_error)?;
        ensure_ok(&response)?;
        response_message_event(py, &response, "order")
    }

    fn get_order(&self, py: Python<'_>, order_id: &str) -> PyResult<Option<PyOrderState>> {
        let handle = self.inner.connect_order(py)?;
        let order_id = order_id.to_string();
        let state = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.get_order(&order_id).await })
            })
            .map_err(py_error)?;
        Ok(state.as_ref().map(PyOrderState::from))
    }

    fn tracked_order(&self, order_id: &str) -> Option<PyOrderState> {
        let tracker = self.inner.order_tracker.lock().ok()?;
        tracker.get_order(order_id).map(PyOrderState::from)
    }

    fn tracked_orders(&self) -> Vec<PyOrderState> {
        match self.inner.order_tracker.lock() {
            Ok(tracker) => tracker.orders().iter().map(PyOrderState::from).collect(),
            Err(_) => Vec::new(),
        }
    }

    #[pyo3(signature = (order, timeout_secs=5.0, cancel_on_timeout=false, cancel_grace_secs=2.0, ensure_subscribed=true, reconcile_show_orders=true, reconcile_grace_secs=0.5))]
    #[allow(clippy::too_many_arguments)]
    fn submit_market_and_confirm(
        &self,
        py: Python<'_>,
        order: &Bound<'_, PyAny>,
        timeout_secs: f64,
        cancel_on_timeout: bool,
        cancel_grace_secs: f64,
        ensure_subscribed: bool,
        reconcile_show_orders: bool,
        reconcile_grace_secs: f64,
    ) -> PyResult<PyFillConfirmation> {
        let order = parse_order(order)?;
        let options = ConfirmOptions::default()
            .timeout(Duration::from_secs_f64(timeout_secs.max(0.001)))
            .cancel_on_timeout(cancel_on_timeout)
            .cancel_grace(Duration::from_secs_f64(cancel_grace_secs.max(0.0)))
            .ensure_subscribed(ensure_subscribed)
            .reconcile_show_orders(reconcile_show_orders)
            .reconcile_grace(Duration::from_secs_f64(reconcile_grace_secs.max(0.0)));
        let handle = self.inner.connect_order(py)?;
        let confirmation = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    handle
                        .submit_market_and_confirm_with_options(order, options)
                        .await
                })
            })
            .map_err(py_error)?;
        Ok(PyFillConfirmation::from(&confirmation))
    }

    fn trade_route_for(&self, py: Python<'_>, exchange: &str) -> PyResult<String> {
        let handle = self.inner.connect_order(py)?;
        let exchange = exchange.to_string();
        py.allow_threads(move || {
            runtime().block_on(async move { handle.trade_route_for(&exchange).await })
        })
        .map_err(py_error)
    }

    fn resolve_trade_route(&self, py: Python<'_>, exchange: &str) -> PyResult<String> {
        self.trade_route_for(py, exchange)
    }

    fn get_login_info(&self, py: Python<'_>) -> PyResult<Py<PyMessageEvent>> {
        let handle = self.inner.connect_order(py)?;
        let response = py
            .allow_threads(move || runtime().block_on(async move { handle.get_login_info().await }))
            .map_err(py_error)?;
        ensure_ok(&response)?;
        response_message_event(py, &response, "order")
    }

    fn get_account_login_info(&self, py: Python<'_>) -> PyResult<PyAccountLoginInfo> {
        let handle = self.inner.connect_order(py)?;
        let info = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.get_account_login_info().await })
            })
            .map_err(py_error)?;
        Ok(PyAccountLoginInfo::from(&info))
    }

    fn get_account_list(&self, py: Python<'_>) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let handle = self.inner.connect_order(py)?;
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.get_account_list().await })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "order")
    }

    fn get_account_rms_info(&self, py: Python<'_>) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let handle = self.inner.connect_order(py)?;
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.get_account_rms_info().await })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "order")
    }

    fn get_product_rms_info(&self, py: Python<'_>) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let handle = self.inner.connect_order(py)?;
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.get_product_rms_info().await })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "order")
    }

    fn show_brackets(&self, py: Python<'_>) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let handle = self.inner.connect_order(py)?;
        let responses = py
            .allow_threads(move || runtime().block_on(async move { handle.show_brackets().await }))
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "order")
    }

    fn show_bracket_stops(&self, py: Python<'_>) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let handle = self.inner.connect_order(py)?;
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.show_bracket_stops().await })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "order")
    }

    #[pyo3(signature = (symbol=None, exchange=None))]
    fn exit_position(
        &self,
        py: Python<'_>,
        symbol: Option<&str>,
        exchange: Option<&str>,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let mut command = rithmic_rs::RithmicExitPosition::new();
        if let Some(symbol) = symbol {
            command = command.symbol(symbol);
        }
        if let Some(exchange) = exchange {
            command = command.exchange(exchange);
        }
        let command = command.build().map_err(py_error)?;
        let handle = self.inner.connect_order(py)?;
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.exit_position(command).await })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "order")
    }

    fn link_orders(&self, py: Python<'_>, basket_ids: Vec<String>) -> PyResult<Py<PyMessageEvent>> {
        let command = rithmic_rs::RithmicLinkOrders::new()
            .basket_ids(basket_ids)
            .build()
            .map_err(py_error)?;
        let handle = self.inner.connect_order(py)?;
        let response = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.link_orders(command).await })
            })
            .map_err(py_error)?;
        ensure_ok(&response)?;
        response_message_event(py, &response, "order")
    }

    #[pyo3(signature = (user=None))]
    fn get_user_info(
        &self,
        py: Python<'_>,
        user: Option<&str>,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let handle = self.inner.connect_order(py)?;
        let user = user.map(str::to_string);
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.get_user_info(user.as_deref()).await })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "order")
    }

    #[pyo3(signature = (user=None, kind="exchange"))]
    fn get_user_entitlements(
        &self,
        py: Python<'_>,
        user: Option<&str>,
        kind: &str,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let kind = match kind.to_ascii_lowercase().as_str() {
            "exchange" => rithmic_rs::EntitlementKind::Exchange,
            "application" => rithmic_rs::EntitlementKind::Application,
            "all" => rithmic_rs::EntitlementKind::All,
            other => {
                return Err(PyValueError::new_err(format!(
                    "unknown entitlement kind: {other}"
                )));
            }
        };
        let handle = self.inner.connect_order(py)?;
        let user = user.map(str::to_string);
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    handle.get_user_entitlements(user.as_deref(), kind).await
                })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "order")
    }

    #[pyo3(signature = (start, finish, trade_dates=false, max_record_count=None))]
    fn show_fill_history(
        &self,
        py: Python<'_>,
        start: i32,
        finish: i32,
        trade_dates: bool,
        max_record_count: Option<i32>,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let range = if trade_dates {
            rithmic_rs::FillHistoryRange::trade_date(start, finish)
        } else {
            rithmic_rs::FillHistoryRange::ssboe(start, finish)
        };
        let handle = self.inner.connect_order(py)?;
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    handle.show_fill_history(range, max_record_count).await
                })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "order")
    }

    #[pyo3(signature = (start, finish, trade_dates=false))]
    fn load_fill_history(
        &self,
        py: Python<'_>,
        start: i32,
        finish: i32,
        trade_dates: bool,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let range = if trade_dates {
            rithmic_rs::FillHistoryRange::trade_date(start, finish)
        } else {
            rithmic_rs::FillHistoryRange::ssboe(start, finish)
        };
        let handle = self.inner.connect_order(py)?;
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.load_fill_history(range).await })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "order")
    }

    fn show_order_history_dates(&self, py: Python<'_>) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let handle = self.inner.connect_order(py)?;
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.show_order_history_dates().await })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "order")
    }

    fn show_order_history_summary(
        &self,
        py: Python<'_>,
        date: &str,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let handle = self.inner.connect_order(py)?;
        let date = date.to_string();
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.show_order_history_summary(&date).await })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "order")
    }

    fn show_order_history_detail(
        &self,
        py: Python<'_>,
        basket_id: &str,
        date: &str,
    ) -> PyResult<Py<PyMessageEvent>> {
        let handle = self.inner.connect_order(py)?;
        let basket_id = basket_id.to_string();
        let date = date.to_string();
        let response = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    handle.show_order_history_detail(&basket_id, &date).await
                })
            })
            .map_err(py_error)?;
        ensure_ok(&response)?;
        response_message_event(py, &response, "order")
    }

    #[pyo3(signature = (basket_id=None))]
    fn show_order_history(
        &self,
        py: Python<'_>,
        basket_id: Option<&str>,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let handle = self.inner.connect_order(py)?;
        let basket_id = basket_id.map(str::to_string);
        let responses = py
            .allow_threads(move || {
                runtime()
                    .block_on(async move { handle.show_order_history(basket_id.as_deref()).await })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "order")
    }

    fn modify_order_reference_data(
        &self,
        py: Python<'_>,
        basket_id: &str,
        user_tag: &str,
    ) -> PyResult<Py<PyMessageEvent>> {
        let command = rithmic_rs::RithmicModifyOrderReferenceData::new()
            .basket_id(basket_id)
            .user_tag(user_tag)
            .build()
            .map_err(py_error)?;
        let handle = self.inner.connect_order(py)?;
        let response = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.modify_order_reference_data(command).await })
            })
            .map_err(py_error)?;
        ensure_ok(&response)?;
        response_message_event(py, &response, "order")
    }

    fn replay_executions(
        &self,
        py: Python<'_>,
        start_index_sec: i32,
        finish_index_sec: i32,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let handle = self.inner.connect_order(py)?;
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    handle
                        .replay_executions(start_index_sec, finish_index_sec)
                        .await
                })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "order")
    }

    // ------------------------------------------------------------------
    // PnL plant
    // ------------------------------------------------------------------

    #[pyo3(signature = (timeout_secs=None, idle_timeout_secs=None))]
    fn list_account_summary(
        &self,
        py: Python<'_>,
        timeout_secs: Option<f64>,
        idle_timeout_secs: Option<f64>,
    ) -> PyResult<Vec<PyAccountSummaryRow>> {
        let options = parse_snapshot_times(timeout_secs, idle_timeout_secs);
        let handle = self.inner.connect_pnl(py)?;
        let rows = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    handle.list_account_summary_with_options(options).await
                })
            })
            .map_err(py_error)?;
        Ok(rows.iter().map(PyAccountSummaryRow::from).collect())
    }

    #[pyo3(signature = (timeout_secs=None, idle_timeout_secs=None))]
    fn list_positions(
        &self,
        py: Python<'_>,
        timeout_secs: Option<f64>,
        idle_timeout_secs: Option<f64>,
    ) -> PyResult<Vec<PyPositionRow>> {
        let options = parse_snapshot_times(timeout_secs, idle_timeout_secs);
        let handle = self.inner.connect_pnl(py)?;
        let rows = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.list_positions_with_options(options).await })
            })
            .map_err(py_error)?;
        Ok(rows.iter().map(PyPositionRow::from).collect())
    }

    fn get_pnl_position_snapshot(&self, py: Python<'_>) -> PyResult<Py<PyMessageEvent>> {
        let handle = self.inner.connect_pnl(py)?;
        let response = py
            .allow_threads(move || {
                runtime().block_on(async move { handle.get_pnl_position_snapshot().await })
            })
            .map_err(py_error)?;
        ensure_ok(&response)?;
        response_message_event(py, &response, "pnl")
    }

    fn subscribe_pnl_updates(&self, py: Python<'_>) -> PyResult<()> {
        let handle = self.inner.connect_pnl(py)?;
        py.allow_threads(move || {
            runtime().block_on(async move {
                let response = handle.subscribe_pnl_updates().await.map_err(py_error)?;
                ensure_ok(&response)
            })
        })
    }

    fn unsubscribe_pnl_updates(&self, py: Python<'_>) -> PyResult<()> {
        let handle = self.inner.connect_pnl(py)?;
        py.allow_threads(move || {
            runtime().block_on(async move {
                let response = handle.unsubscribe_pnl_updates().await.map_err(py_error)?;
                ensure_ok(&response)
            })
        })
    }

    // ------------------------------------------------------------------
    // History plant
    // ------------------------------------------------------------------

    #[pyo3(signature = (symbol, exchange, bar_type, period, start, end, max_pages=64, idle_timeout_secs=30.0, instrument_type=None, expected_instrument_type=None, allow_partial=false))]
    #[allow(clippy::too_many_arguments)]
    fn load_time_bars_window(
        &self,
        py: Python<'_>,
        symbol: &str,
        exchange: &str,
        bar_type: &str,
        period: i32,
        start: i32,
        end: i32,
        max_pages: usize,
        idle_timeout_secs: f64,
        instrument_type: Option<&str>,
        expected_instrument_type: Option<&str>,
        allow_partial: bool,
    ) -> PyResult<Vec<PyNormalizedBar>> {
        let bar_type = parse_time_bar_type(bar_type)?;
        let mut options = TimeBarsWindowOptions::default()
            .max_pages(max_pages)
            .idle_timeout(Duration::from_secs_f64(idle_timeout_secs.max(0.001)))
            .allow_partial(allow_partial);
        if let Some(actual) = instrument_type {
            options = options.instrument_type(actual);
        }
        if let Some(expected) = expected_instrument_type {
            options = options.expected_instrument_type(expected);
        }
        let handle = self.inner.connect_history(py)?;
        let symbol = symbol.to_string();
        let exchange = exchange.to_string();
        let result = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    handle
                        .load_time_bars_window_with_options(
                            symbol, exchange, bar_type, period, start, end, options,
                        )
                        .await
                })
            })
            .map_err(py_error)?;
        if (result.timed_out || result.truncated) && !allow_partial {
            return Err(py_error(RithmicError::Timeout(if result.timed_out {
                "time bar window timed out".to_string()
            } else {
                "time bar window exceeded max_pages".to_string()
            })));
        }
        Ok(result.bars.iter().map(PyNormalizedBar::from).collect())
    }

    #[allow(clippy::too_many_arguments)]
    fn load_time_bars(
        &self,
        py: Python<'_>,
        symbol: &str,
        exchange: &str,
        bar_type: &str,
        period: i32,
        start: i32,
        end: i32,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let bar_type = parse_time_bar_type(bar_type)?;
        let handle = self.inner.connect_history(py)?;
        let symbol = symbol.to_string();
        let exchange = exchange.to_string();
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    handle
                        .load_time_bars(symbol, exchange, bar_type, period, start, end)
                        .await
                })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "history")
    }

    #[allow(clippy::too_many_arguments)]
    fn load_time_bars_all(
        &self,
        py: Python<'_>,
        symbol: &str,
        exchange: &str,
        bar_type: &str,
        period: i32,
        start: i32,
        end: i32,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let bar_type = parse_time_bar_type(bar_type)?;
        let handle = self.inner.connect_history(py)?;
        let symbol = symbol.to_string();
        let exchange = exchange.to_string();
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    handle
                        .load_time_bars_all(symbol, exchange, bar_type, period, start, end)
                        .await
                })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "history")
    }

    fn load_ticks_all(
        &self,
        py: Python<'_>,
        symbol: &str,
        exchange: &str,
        start: i32,
        end: i32,
    ) -> PyResult<Vec<Py<PyMessageEvent>>> {
        let handle = self.inner.connect_history(py)?;
        let symbol = symbol.to_string();
        let exchange = exchange.to_string();
        let responses = py
            .allow_threads(move || {
                runtime().block_on(async move {
                    handle.load_ticks_all(symbol, exchange, start, end).await
                })
            })
            .map_err(py_error)?;
        ensure_responses_ok(&responses)?;
        response_events(py, &responses, "history")
    }
}

/// Validate a pair or list of instrument types from Python.
#[pyfunction]
fn validate_instrument_type(actual: &str, expected: &str) -> PyResult<()> {
    check_instrument_type(actual, expected).map_err(py_error)
}

/// Classify an order mapping using the same zero-fill-safe logic as the handle.
#[pyfunction]
fn classify_order_fill(
    order: &Bound<'_, PyAny>,
    requested_quantity: u64,
    timed_out: bool,
) -> PyResult<String> {
    let mut state = OrderState::default();
    state.quantity = obj_get_u64(order, "quantity").unwrap_or(requested_quantity);
    state.filled_quantity = obj_get_u64(order, "filled_quantity")
        .or_else(|| obj_get_u64(order, "filled"))
        .unwrap_or(0);
    state.status = obj_get_str(order, "status")
        .unwrap_or_else(|| "unknown".into())
        .parse::<OrderStatus>()
        .unwrap_or_default();
    state.completion_reason = obj_get_str(order, "completion_reason");
    state.reject_reason = obj_get_str(order, "reject_reason");
    let cancelled = obj_get_bool(order, "cancel_requested").unwrap_or(false);
    let outcome = classify_fill(&state, requested_quantity, timed_out, cancelled);
    Ok(outcome_str(outcome).to_string())
}

#[pyfunction]
fn protocol_constants(py: Python<'_>) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("protocol_version", "0.90.0.0")?;
    dict.set_item("template_version", "5.55")?;
    Ok(dict.into_any().unbind())
}

#[pyfunction]
fn unix_to_yyyymmdd(seconds: i32) -> i32 {
    rithmic_rs::unix_to_yyyymmdd(seconds)
}

#[pyfunction]
fn yyyymmdd_to_unix(date: i32) -> PyResult<i32> {
    rithmic_rs::yyyymmdd_to_unix(date).map_err(py_error)
}

#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("RithmicException", m.py().get_type::<RithmicException>())?;
    m.add_class::<PyRithmicClient>()?;
    m.add_class::<PyAccountSummaryRow>()?;
    m.add_class::<PyPositionRow>()?;
    m.add_class::<PyOrderState>()?;
    m.add_class::<PyFillConfirmation>()?;
    m.add_class::<PyNormalizedBar>()?;
    m.add_class::<PyAccountLoginInfo>()?;
    m.add_class::<PyInstrumentInfo>()?;
    m.add_class::<PyPlantHealth>()?;
    m.add_class::<PySupervisorStats>()?;
    m.add_class::<PyMessageEvent>()?;
    m.add_function(wrap_pyfunction!(validate_instrument_type, m)?)?;
    m.add_function(wrap_pyfunction!(classify_order_fill, m)?)?;
    m.add_function(wrap_pyfunction!(protocol_constants, m)?)?;
    m.add_function(wrap_pyfunction!(unix_to_yyyymmdd, m)?)?;
    m.add_function(wrap_pyfunction!(yyyymmdd_to_unix, m)?)?;
    Ok(())
}
