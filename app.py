from __future__ import annotations

from datetime import datetime, time, timedelta
from pathlib import Path
from queue import Queue
from typing import Any
import hashlib
import fcntl
from contextlib import contextmanager
import uuid
import json
import math
import os
import tempfile
import threading
import time as sleep_time

import pytz
import requests
from flask import Flask, jsonify, request


app = Flask(__name__)

# =========================================================
# CONFIGURATION
# =========================================================

VERSION = "7.0-stop-safe"

TZ_NAME = os.getenv("BOT_TIMEZONE", "America/Chicago")
TZ = pytz.timezone(TZ_NAME)

SESSION_START = time(7, 00)
SESSION_END = time(14, 59)

TRADING_MODE = os.getenv("TRADING_MODE", "SIM").upper().strip()
if TRADING_MODE not in {"SIM", "LIVE"}:
    raise RuntimeError("TRADING_MODE must be explicitly SIM or LIVE")
BASE_URL = (
    "https://api.tradestation.com/v3"
    if TRADING_MODE == "LIVE"
    else "https://sim-api.tradestation.com/v3"
)
TOKEN_URL = "https://signin.tradestation.com/oauth/token"

CLIENT_ID = os.getenv("TS_CLIENT_ID", "").strip()
CLIENT_SECRET = os.getenv("TS_CLIENT_SECRET", "").strip()
REFRESH_TOKEN = os.getenv("TS_REFRESH_TOKEN", "").strip()
ACCOUNT_1 = os.getenv("TS_ACCOUNT_1", "").strip()
ACCOUNT_2 = os.getenv("TS_ACCOUNT_2", "").strip()
ACCOUNT_3 = os.getenv("TS_ACCOUNT_3", "").strip()
SIM_ACCOUNT = os.getenv("TS_SIM_ACCOUNT", "").strip()

STRATEGY_ACCOUNT_MAP = {
    # Account 1
    "ABSORPTION MNQ 30S": ACCOUNT_1,
    "RCI MES GREEN 30S": ACCOUNT_1,
    "RCI MNQ GREEN 30S": ACCOUNT_1,
    "RCI MNQ RED 45S": ACCOUNT_1,
    
    
    
    # Account 2
    "MNQ 15M ATR": ACCOUNT_2,
    "ALGOPRO V1.7 30S": ACCOUNT_2,
    "MGC AGPRO 1.7": ACCOUNT_2,
    
    


    # Account 3    
    
    "RCI 5M MNQ GREEN": ACCOUNT_3,
    "RCI MNQ BLUE 30S": ACCOUNT_3,
}

MNQ_SYMBOL = os.getenv("MNQ_SYMBOL", "MNQZ26").upper().strip()
MGC_SYMBOL = os.getenv("MGC_SYMBOL", "MGCV26").upper().strip()
MES_SYMBOL = os.getenv("MES_SYMBOL", "MESU26").upper().strip()
SIL_SYMBOL = os.getenv("SIL_SYMBOL", "SILQ26").upper().strip()

ENABLE_SESSION_FILTER = (
    os.getenv("ENABLE_SESSION_FILTER", "true").lower().strip() == "true"
)
BROKER_STOP_ENABLED = (
    os.getenv("BROKER_STOP_ENABLED", "true").lower().strip() == "true"
)
AUTO_RECONCILE_ENABLED = (
    os.getenv("AUTO_RECONCILE_ENABLED", "true").lower().strip() == "true"
)
AUTO_RECONCILE_ON_START = True  # Audit working orders on the first monitor pass.
# Optional: account slots dedicated exclusively to this bot. SIM uses slot 1.
# Never configure slots also used for discretionary/manual trading.
AUTOMATION_ONLY_SLOTS = {
    x.strip() for x in os.getenv("AUTOMATION_ONLY_ACCOUNTS", "").split(",")
    if x.strip()
}
AUTO_FLATTEN_UNEXPECTED = (
    os.getenv("AUTO_FLATTEN_UNEXPECTED", "false").strip().lower() == "true"
)
STOP_CANCEL_CONFIRM_SECONDS = max(1.0, float(os.getenv("STOP_CANCEL_CONFIRM_SECONDS", "8")))


DEFAULT_BROKER_STOP_DOLLARS = float(
    os.getenv("BROKER_STOP_MAX_LOSS_DOLLARS", "350")
)
MAX_CONTRACTS_PER_STRATEGY = int(
    os.getenv("MAX_CONTRACTS_PER_STRATEGY", "10")
)
MAX_NET_CONTRACTS = int(
    os.getenv("MAX_NET_CONTRACTS", "20")
)
REQUEST_TIMEOUT_SECONDS = int(
    os.getenv("REQUEST_TIMEOUT_SECONDS", "15")
)
POSITION_SETTLE_SECONDS = float(
    os.getenv("POSITION_SETTLE_SECONDS", "8")
)
RECONCILE_INTERVAL_SECONDS = int(
    os.getenv("RECONCILE_INTERVAL_SECONDS", "30")
)
HEARTBEAT_INTERVAL_SECONDS = int(
    os.getenv("HEARTBEAT_INTERVAL_SECONDS", "600")
)
ORDER_COOLDOWN_SECONDS = int(
    os.getenv("ORDER_COOLDOWN_SECONDS", "15")
)
STALE_EVENT_TOLERANCE_MS = int(
    os.getenv("STALE_EVENT_TOLERANCE_MS", "2000")
)

WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "").strip()

# Keep the existing STATE_FILE environment variable as the LIVE file.
# Derive an isolated, persistent SIM filename in the same directory automatically.
LIVE_STATE_FILE = Path(os.getenv("STATE_FILE", "/var/data/strategy_state_v5_1.json"))
STATE_FILE = (
    LIVE_STATE_FILE.with_name(f"{LIVE_STATE_FILE.stem}_sim{LIVE_STATE_FILE.suffix}")
    if TRADING_MODE == "SIM"
    else LIVE_STATE_FILE
)

# =========================================================
# GLOBALS
# =========================================================

_cached_access_token: str | None = None
_token_expires_at: datetime | None = None
token_lock = threading.RLock()

state_lock = threading.RLock()
# One state transaction at a time across all symbols and accounts. The
# separate lock file also fences overlapping Render/Gunicorn workers on
# the same persistent disk. Never lock the JSON inode (it is atomically replaced).
transaction_lock = threading.RLock()
transaction_context = threading.local()

@contextmanager
def trade_transaction():
    with transaction_lock:
        depth = getattr(transaction_context, "depth", 0)
        if depth:
            transaction_context.depth = depth + 1
            try:
                yield
            finally:
                transaction_context.depth = depth
            return
        STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
        with open(str(STATE_FILE) + ".lock", "a") as lock_file:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
            transaction_context.depth = 1
            try:
                yield
            finally:
                transaction_context.depth = 0
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)


event_queue: Queue[dict[str, Any]] = Queue()
queued_event_ids: set[str] = set()
queued_event_ids_lock = threading.Lock()

shutdown_event = threading.Event()

_account_context = threading.local()

def set_current_account(account: str) -> None:
    _account_context.account = account

def current_account() -> str:
    account = getattr(_account_context, "account", "")
    if not account:
        raise RuntimeError("No TradeStation account is active for this operation")
    return account

def account_symbol_key(symbol: str) -> str:
    return f"{current_account()}:{symbol}"


# =========================================================
# LOGGING
# =========================================================

def now_local() -> datetime:
    return datetime.now(TZ)


def iso_now() -> str:
    return now_local().isoformat()


def log(message: str) -> None:
    stamp = now_local().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{stamp} {TZ_NAME}] {message}", flush=True)


def log_separator(symbol: str) -> None:
    log("=" * 68)
    log(f"SYMBOL: {symbol}")
    log("=" * 68)


# =========================================================
# STATE
# =========================================================

def empty_state() -> dict[str, Any]:
    return {
        "version": VERSION,
        "strategies": {},
        "stops": {},
        "stop_details": {},
        "processed_events": {},
        "last_results": {},
        "symbol_session_dates": {},
        "symbol_runtime": {},
        "order_ledger": {},
        "pending_orders": {}
    }


def load_state() -> dict[str, Any]:
    with state_lock:
        if not STATE_FILE.exists():
            return empty_state()

        try:
            with STATE_FILE.open("r", encoding="utf-8") as file:
                state = json.load(file)

            default = empty_state()
            for key, value in default.items():
                state.setdefault(key, value)
                if isinstance(value, dict) and not isinstance(state[key], dict):
                    raise ValueError(f"Invalid state section {key}")

            state["version"] = VERSION
            return state

        except Exception as exc:
            log(f"STATE READ ERROR: {exc}")
            raise RuntimeError("State unreadable; trading blocked, do not reset state") from exc


def save_state(state: dict[str, Any]) -> None:
    if not getattr(transaction_context, "depth", 0):
        raise RuntimeError("Unsafe state write outside trade transaction")
    with state_lock:
        STATE_FILE.parent.mkdir(parents=True, exist_ok=True)

        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=str(STATE_FILE.parent),
            delete=False
        ) as temporary:
            json.dump(state, temporary, indent=2, sort_keys=True)
            temporary.flush()
            os.fsync(temporary.fileno())
            temporary_path = Path(temporary.name)

        temporary_path.replace(STATE_FILE)


def normalize_strategy_name(value: Any) -> str:
    return " ".join(str(value).upper().strip().split())

def account_for_strategy(strategy: str) -> str:
    key = normalize_strategy_name(strategy)
    if not key:
        raise ValueError("Strategy name is required")
    if TRADING_MODE == "SIM":
        # Any explicitly named strategy is allowed in SIM; all share one SIM account.
        if not SIM_ACCOUNT:
            raise ValueError("TS_SIM_ACCOUNT is required in SIM mode")
        return SIM_ACCOUNT
    # LIVE stays allowlisted through the existing strategy/account mapping.
    account = STRATEGY_ACCOUNT_MAP.get(key, "")
    if not account:
        raise ValueError(f"No LIVE TradeStation account route configured for strategy: {strategy}")
    return account

def strategy_key(symbol: str, strategy: str) -> str:
    return f"{current_account()}:{symbol}:{normalize_strategy_name(strategy)}"


def target_to_side_qty(target: int) -> tuple[str, int]:
    if target > 0:
        return "LONG", target
    if target < 0:
        return "SHORT", abs(target)
    return "FLAT", 0


def get_strategy_record(
    state: dict[str, Any],
    symbol: str,
    strategy: str
) -> dict[str, Any]:
    return state["strategies"].get(
        strategy_key(symbol, strategy),
        {
            "account": current_account(),
            "symbol": symbol,
            "strategy": normalize_strategy_name(strategy),
            "target": 0,
            "side": "FLAT",
            "qty": 0,
            "broker_stop_dollars": DEFAULT_BROKER_STOP_DOLLARS,
            "last_event_time_ms": 0,
            "last_event_id": None,
            "session_date": None,
            "updated_at": None
        }
    )


def set_strategy_target(
    state: dict[str, Any],
    *,
    symbol: str,
    strategy: str,
    target: int,
    stop_dollars: float,
    event_time_ms: int,
    event_id: str,
    session_date: str
) -> None:
    side, qty = target_to_side_qty(target)

    state["strategies"][strategy_key(symbol, strategy)] = {
        "account": current_account(),
        "symbol": symbol,
        "strategy": normalize_strategy_name(strategy),
        "target": int(target),
        "side": side,
        "qty": qty,
        "broker_stop_dollars": float(stop_dollars),
        "last_event_time_ms": int(event_time_ms),
        "last_event_id": event_id,
        "session_date": session_date,
        "updated_at": iso_now()
    }


def clear_symbol_targets(
    state: dict[str, Any],
    symbol: str,
    session_date: str
) -> None:
    account = current_account()
    for record in state["strategies"].values():
        if record.get("account") != account or record.get("symbol") != symbol:
            continue
        record["target"] = 0
        record["side"] = "FLAT"
        record["qty"] = 0
        record["session_date"] = session_date
        record["updated_at"] = iso_now()


def desired_net_target(state: dict[str, Any], symbol: str) -> int:
    account = current_account()
    return sum(
        int(record.get("target", 0))
        for record in state["strategies"].values()
        if record.get("account") == account and record.get("symbol") == symbol
    )


def strategy_snapshot(
    state: dict[str, Any],
    symbol: str
) -> list[dict[str, Any]]:
    account = current_account()
    records = [
        dict(record)
        for record in state["strategies"].values()
        if record.get("account") == account and record.get("symbol") == symbol
    ]
    return sorted(records, key=lambda item: item.get("strategy", ""))


def configured_accounts() -> set[str]:
    return {a for a in ([SIM_ACCOUNT] if TRADING_MODE == "SIM" else
                        [ACCOUNT_1, ACCOUNT_2, ACCOUNT_3]) if a}


def dedicated_account() -> bool:
    slots = ({"1": SIM_ACCOUNT} if TRADING_MODE == "SIM" else
             {"1": ACCOUNT_1, "2": ACCOUNT_2, "3": ACCOUNT_3})
    return current_account() in {
        slots[x] for x in AUTOMATION_ONLY_SLOTS if slots.get(x)
    }


def known_account_symbols(state: dict[str, Any]) -> list[tuple[str, str]]:
    pairs = {
        (record.get("account"), record.get("symbol"))
        for record in state["strategies"].values()
        if record.get("account") and record.get("symbol")
    }
    for key in set(state["stops"]) | set(state["pending_orders"]):
        if ":" in key:
            pairs.add(tuple(key.split(":", 1)))
    return sorted((a, v) for a, v in pairs if a in configured_accounts())


def get_stop_id(state: dict[str, Any], symbol: str) -> str | None:
    value = state["stops"].get(account_symbol_key(symbol))
    return str(value) if value else None


def set_stop_id(
    state: dict[str, Any],
    symbol: str,
    order_id: str,
    *,
    side: str | None = None,
    quantity: int | None = None,
    average_price: float | None = None,
    stop_price: float | None = None,
    risk_dollars: float | None = None
) -> None:
    state["stops"][account_symbol_key(symbol)] = order_id

    if all(
        value is not None
        for value in (
            side,
            quantity,
            average_price,
            stop_price,
            risk_dollars
        )
    ):
        state["stop_details"][account_symbol_key(symbol)] = {
            "order_id": str(order_id),
            "side": str(side),
            "quantity": int(quantity),
            "average_price": float(average_price),
            "stop_price": float(stop_price),
            "risk_dollars": float(risk_dollars),
            "updated_at": iso_now()
        }


def clear_stop_id(state: dict[str, Any], symbol: str) -> None:
    state["stops"].pop(account_symbol_key(symbol), None)
    state["stop_details"].pop(account_symbol_key(symbol), None)


def stop_is_unchanged(
    state: dict[str, Any],
    symbol: str,
    *,
    side: str,
    quantity: int,
    average_price: float,
    stop_price: float,
    risk_dollars: float
) -> bool:
    order_id = get_stop_id(state, symbol)
    details = state["stop_details"].get(account_symbol_key(symbol))

    if not order_id or not isinstance(details, dict):
        return False

    return (
        str(details.get("order_id")) == str(order_id)
        and details.get("side") == side
        and int(details.get("quantity", -1)) == int(quantity)
        and abs(
            float(details.get("average_price", -1.0))
            - float(average_price)
        ) < 0.000001
        and abs(
            float(details.get("stop_price", -1.0))
            - float(stop_price)
        ) < 0.000001
        and abs(
            float(details.get("risk_dollars", -1.0))
            - float(risk_dollars)
        ) < 0.000001
    )


def runtime_record(
    state: dict[str, Any],
    symbol: str
) -> dict[str, Any]:
    return state["symbol_runtime"].setdefault(
        account_symbol_key(symbol),
        {
            "last_order_at": None,
            "last_order_epoch": 0.0,
            "last_reconcile_at": None,
            "last_error": None,
            "last_drift_signature": None,
            "last_heartbeat_epoch": 0.0,
            "last_actual_position": None,
            "last_actual_observed_at": None
        }
    )


def mark_event_processed(
    state: dict[str, Any],
    event_id: str,
    status: str
) -> None:
    state["processed_events"][event_id] = {
        "processed_at": iso_now(),
        "status": status
    }

    if len(state["processed_events"]) > 1500:
        keys = list(state["processed_events"].keys())
        for key in keys[:-1000]:
            state["processed_events"].pop(key, None)


# =========================================================
# PARSING AND SESSION
# =========================================================

def market_open() -> bool:
    if not ENABLE_SESSION_FILTER:
        return True

    current = now_local().time()
    return SESSION_START <= current <= SESSION_END


def resolve_symbol(value: Any) -> str | None:
    if value is None:
        return None

    symbol = str(value).upper().strip()

    if symbol in {"MNQ", "MNQ1!", "@MNQ"}:
        return MNQ_SYMBOL

    if symbol in {"MGC", "MGC1!", "@MGC"}:
        return MGC_SYMBOL

    if symbol in {"MES", "MES1!", "@MES"}:
        return MES_SYMBOL

    if symbol in {"SIL", "SIL1!", "@SIL"}:
        return SIL_SYMBOL

    return symbol or None


def normalize_signal(value: Any) -> str | None:
    if value is None:
        return None

    signal = str(value).upper().strip()
    signal = " ".join(signal.replace("-", " ").replace("_", " ").split())

    if signal in {"LONG", "OPEN LONG", "BUY", "ABS LONG"}:
        return "LONG"

    if signal in {"SHORT", "OPEN SHORT", "SELL", "ABS SHORT"}:
        return "SHORT"

    # Existing EMA alerts continue using the generic EXIT signal.
    if signal in {
        "EXIT",
        "EXIT LONG",
        "EXIT L",
        "LONG EXIT",
        "CLOSE",
        "CLOSE LONG"
    }:
        return "EXIT"

    # AlgoPro may label this command Short Exit.
    if signal in {
        "EXIT SHORT",
        "EXIT S",
        "SHORT EXIT",
        "CLOSE SHORT"
    }:
        return "EXIT_SHORT"

    if signal in {"SESSION END", "SESSION_END"}:
        return "EXIT"

    if signal in {"BUY TP", "BUY TAKE PROFIT", "BUY_TP", "LONG TP", "LONG_TP"}:
        return "BUY_TP"

    if signal in {"SELL TP", "SELL TAKE PROFIT", "SELL_TP", "SHORT TP", "SHORT_TP"}:
        return "SELL_TP"

    return signal.replace(" ", "_")


def session_date_from_event(event_time_ms: int) -> str:
    event_time = datetime.fromtimestamp(event_time_ms / 1000, TZ)
    return event_time.date().isoformat()


def automatic_event_id(
    data: dict[str, Any],
    *,
    symbol: str,
    signal: str,
    strategy: str,
    contracts: int
) -> str:
    """
    Create a short-lived deterministic ID for simple AlgoPro messages.

    Identical messages received in the same five-second window receive
    the same ID, which protects against immediate webhook retries.
    """
    bucket = int(sleep_time.time() // 5)
    canonical = json.dumps(
        {
            "symbol": symbol,
            "signal": signal,
            "strategy": strategy,
            "contracts": contracts,
            "bucket": bucket
        },
        sort_keys=True,
        separators=(",", ":")
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:20]
    return f"AUTO-{digest}"


def parse_event(data: dict[str, Any]) -> dict[str, Any]:
    symbol = resolve_symbol(
        data.get("symbol", data.get("ticker"))
    )
    signal = normalize_signal(data.get("signal"))
    strategy = normalize_strategy_name(
        data.get("strategy", "ALGOPRO")
    )

    if not symbol:
        raise ValueError("Missing symbol")

    if signal not in {"LONG", "SHORT", "EXIT", "EXIT_SHORT", "BUY_TP", "SELL_TP"}:
        raise ValueError(f"Unknown signal: {signal}")

    if not strategy:
        raise ValueError("Missing strategy")

    account = account_for_strategy(strategy)

    try:
        contracts = int(data.get("contracts", 1))
    except (TypeError, ValueError) as exc:
        raise ValueError("contracts must be an integer") from exc

    if contracts < 1 or contracts > MAX_CONTRACTS_PER_STRATEGY:
        raise ValueError(
            f"contracts must be between 1 and "
            f"{MAX_CONTRACTS_PER_STRATEGY}"
        )

    try:
        stop_dollars = float(
            data.get(
                "broker_stop_dollars",
                DEFAULT_BROKER_STOP_DOLLARS
            )
        )
    except (TypeError, ValueError) as exc:
        raise ValueError(
            "broker_stop_dollars must be numeric"
        ) from exc

    if not math.isfinite(stop_dollars):
        raise ValueError("broker_stop_dollars must be finite")
    received_time_ms = int(sleep_time.time() * 1000)
    raw_event_time = data.get("event_time_ms")

    if raw_event_time in (None, ""):
        event_time_ms = received_time_ms
    else:
        try:
            event_time_ms = int(raw_event_time)
        except (TypeError, ValueError) as exc:
            raise ValueError("event_time_ms must be an integer") from exc

    event_id = str(data.get("event_id", "")).strip()
    if not event_id:
        event_id = automatic_event_id(
            data,
            symbol=symbol,
            signal=signal,
            strategy=strategy,
            contracts=contracts
        )

    raw_bar_time = data.get("bar_time_ms", 0)
    try:
        bar_time_ms = int(raw_bar_time or 0)
    except (TypeError, ValueError):
        bar_time_ms = 0

    return {
        "account": account,
        "symbol": symbol,
        "signal": signal,
        "strategy": strategy,
        "event_id": event_id,
        "event_time_ms": event_time_ms,
        "bar_time_ms": bar_time_ms,
        "contracts": contracts,
        "broker_stop_dollars": max(1.0, stop_dollars),
        "session_date": session_date_from_event(event_time_ms),
        "received_at": iso_now()
    }


# =========================================================
# TRADESTATION AUTH
# =========================================================

def validate_environment() -> None:
    required = {
        "TS_CLIENT_ID": CLIENT_ID,
        "TS_CLIENT_SECRET": CLIENT_SECRET,
        "TS_REFRESH_TOKEN": REFRESH_TOKEN,
    }
    if TRADING_MODE == "SIM":
        required["TS_SIM_ACCOUNT"] = SIM_ACCOUNT
    else:
        required.update({
            "TS_ACCOUNT_1": ACCOUNT_1,
            "TS_ACCOUNT_2": ACCOUNT_2,
            "TS_ACCOUNT_3": ACCOUNT_3,
        })
    missing = [name for name, value in required.items() if not value]

    if missing:
        raise RuntimeError(
            "Missing environment variables: " + ", ".join(missing)
        )


def get_access_token() -> str:
    global _cached_access_token, _token_expires_at

    validate_environment()

    with token_lock:
        now = now_local()

        if (
            _cached_access_token
            and _token_expires_at
            and now < _token_expires_at
        ):
            return _cached_access_token

        response = requests.post(
            TOKEN_URL,
            data={
                "grant_type": "refresh_token",
                "client_id": CLIENT_ID,
                "client_secret": CLIENT_SECRET,
                "refresh_token": REFRESH_TOKEN
            },
            timeout=REQUEST_TIMEOUT_SECONDS
        )

        log(f"TOKEN STATUS: {response.status_code}")

        if response.status_code != 200:
            raise RuntimeError(
                f"Token refresh failed: {response.text}"
            )

        payload = response.json()
        _cached_access_token = payload["access_token"]
        expires_in = int(payload.get("expires_in", 1200))
        _token_expires_at = now + timedelta(
            seconds=max(60, expires_in - 60)
        )

        return _cached_access_token


def headers() -> dict[str, str]:
    return {
        "Authorization": f"Bearer {get_access_token()}",
        "Content-Type": "application/json"
    }


# =========================================================
# BROKER POSITION AND ORDER HELPERS
# =========================================================

def broker_position(
    symbol: str
) -> tuple[int, float | None]:
    response = requests.get(
        f"{BASE_URL}/brokerage/accounts/{current_account()}/positions",
        headers=headers(),
        timeout=REQUEST_TIMEOUT_SECONDS
    )

    if response.status_code != 200:
        raise RuntimeError(
            f"Position request failed: {response.status_code} "
            f"{response.text}"
        )

    payload = response.json()
    if payload.get("Errors") or not isinstance(payload.get("Positions"), list):
        raise RuntimeError("Broker positions incomplete; refusing to assume flat")
    for position in payload["Positions"]:
        if str(position.get("Symbol", "")).upper() != symbol.upper():
            continue

        raw_qty = float(position.get("Quantity", 0) or 0)
        qty = abs(int(raw_qty))
        long_short = str(position.get("LongShort", "")).upper()
        average_price_raw = position.get("AveragePrice")
        average_price = (
            float(average_price_raw)
            if average_price_raw not in (None, "")
            else None
        )

        # TradeStation may report a positive absolute Quantity for shorts.
        # The explicit LongShort field takes precedence over its sign.
        if long_short.startswith("SHORT"):
            return -qty, average_price
        if long_short.startswith("LONG"):
            return qty, average_price
        if raw_qty < 0:
            return -qty, average_price
        if raw_qty > 0:
            return qty, average_price

    return 0, None


def accepted_order_response(payload: dict[str, Any]) -> bool:
    orders = payload.get("Orders", [])

    if payload.get("Errors"):
        return False
    for order in orders:
        error = str(order.get("Error", "")).upper()
        message = str(order.get("Message", "")).lower()

        if error in {"FAILED", "REJECTED", "ERROR"}:
            return False

        if "failed" in message or "rejected" in message:
            return False

    return bool(orders)


def extract_order_id(payload: dict[str, Any]) -> str | None:
    for order in payload.get("Orders", []):
        order_id = order.get("OrderID")
        if order_id:
            return str(order_id)
    return None


def submit_order(
    *,
    symbol: str,
    action: str,
    quantity: int,
    order_type: str = "Market",
    stop_price: float | None = None,
    confirm_id: str | None = None
) -> dict[str, Any]:
    if quantity <= 0:
        return {
            "accepted": False,
            "reason": "Quantity must be positive"
        }

    payload: dict[str, Any] = {
        "AccountID": current_account(),
        "Symbol": symbol,
        "Quantity": str(quantity),
        "OrderType": order_type,
        "TradeAction": action,
        "TimeInForce": {"Duration": "DAY"}
    }

    if stop_price is not None:
        payload["StopPrice"] = str(stop_price)
    if confirm_id:
        payload["OrderConfirmID"] = confirm_id

    log(f"ORDER PAYLOAD: {payload}")

    response = requests.post(
        f"{BASE_URL}/orderexecution/orders",
        headers=headers(),
        json=payload,
        timeout=REQUEST_TIMEOUT_SECONDS
    )

    log(f"ORDER HTTP: {response.status_code}")
    log(f"ORDER RESPONSE: {response.text}")

    try:
        response_payload = response.json()
    except ValueError:
        response_payload = {"raw_response": response.text}

    return {
        "accepted": (
            response.status_code == 200
            and accepted_order_response(response_payload)
        ),
        "http_status": response.status_code,
        "payload": payload,
        "response": response_payload
    }


def cancel_order(order_id: str) -> dict[str, Any]:
    response = requests.delete(
        f"{BASE_URL}/orderexecution/orders/{order_id}",
        headers=headers(),
        timeout=REQUEST_TIMEOUT_SECONDS
    )

    log(
        f"CANCEL ORDER {order_id} account={current_account()}: "
        f"{response.status_code} {response.text}"
    )

    return {
        "http_status": response.status_code,
        "response": response.text
    }


# TradeStation v3 Get Orders returns today's orders plus still-open older
# orders. Unknown/nonfinal statuses are intentionally treated as unresolved.
TERMINAL_ORDER_STATES = {"FLL", "FLP", "OUT", "REJ", "EXP", "CAN",
                         "FILLED", "CANCELED", "CANCELLED", "REJECTED", "EXPIRED"}
LIVE_STOP_STATES = {"ACK", "RECEIVED", "WORKING"}


class SafetyBlock(RuntimeError):
    pass


def order_id_of(row: dict[str, Any]) -> str:
    return str(row.get("OrderID", "")).strip()


def order_status(row: dict[str, Any]) -> str:
    return str(row.get("Status", "")).strip().upper()


def order_terminal(row: dict[str, Any]) -> bool:
    return order_status(row) in TERMINAL_ORDER_STATES


def broker_orders(symbol: str) -> dict[str, dict[str, Any]]:
    """Complete, paginated order snapshot; never interpret an API error as empty."""
    rows: dict[str, dict[str, Any]] = {}
    token = None
    seen_tokens = set()
    for _ in range(50):
        params = {"symbol": symbol, "pageSize": 600}
        if token:
            params["nextToken"] = token
        response = requests.get(
            f"{BASE_URL}/brokerage/accounts/{current_account()}/orders",
            headers=headers(), params=params, timeout=REQUEST_TIMEOUT_SECONDS
        )
        if response.status_code != 200:
            raise SafetyBlock(f"Order lookup failed HTTP {response.status_code}; no order sent")
        data = response.json()
        if not isinstance(data, dict) or data.get("Errors") or not isinstance(data.get("Orders"), list):
            raise SafetyBlock("Incomplete broker order lookup; no order sent")
        for row in data["Orders"]:
            if not isinstance(row, dict) or not order_id_of(row):
                raise SafetyBlock("Unrecognized broker order record")
            if str(row.get("AccountID", "")) != current_account():
                raise SafetyBlock("Order lookup returned wrong account")
            legs = row.get("Legs")
            if not isinstance(legs, list) or not legs:
                if not order_terminal(row):
                    raise SafetyBlock("Active order has no readable symbol legs")
                continue
            if not any(str(leg.get("Symbol", "")).upper() == symbol.upper() for leg in legs):
                continue
            rows[order_id_of(row)] = row
        token = data.get("NextToken") or data.get("nextToken")
        if not token:
            return rows
        if token in seen_tokens:
            raise SafetyBlock("Incomplete order pagination")
        seen_tokens.add(token)
    raise SafetyBlock("Order lookup exceeded page safety limit")


def ledger_key(symbol: str, order_id: str) -> str:
    return f"{account_symbol_key(symbol)}:{order_id}"


def own_order(state: dict[str, Any], symbol: str, order_id: str, kind: str) -> None:
    state["order_ledger"].setdefault(ledger_key(symbol, order_id), {
        "account": current_account(), "symbol": symbol, "order_id": order_id,
        "kind": kind, "recorded_at": iso_now()
    })


def migrate_tracked_stop(state: dict[str, Any], symbol: str) -> None:
    oid = get_stop_id(state, symbol)
    if oid and ledger_key(symbol, oid) not in state["order_ledger"]:
        own_order(state, symbol, oid, "StopMarket")
        save_state(state)


def stop_owned(state: dict[str, Any], symbol: str, oid: str) -> bool:
    return (oid == get_stop_id(state, symbol) or
            state["order_ledger"].get(ledger_key(symbol, oid), {}).get("kind") == "StopMarket")


def plain_stop(row: dict[str, Any]) -> bool:
    """Only this bot's ordinary single-leg DAY stop style is eligible for adoption."""
    return (
        str(row.get("OrderType", "")).upper() == "STOPMARKET"
        and str(row.get("Duration", "")).upper() == "DAY"
        and len(row.get("Legs", [])) == 1
        and not row.get("ConditionalOrders")
        and not row.get("GroupName")
        and not row.get("TrailingStop")
        and not row.get("AdvancedOptions")
    )


def classify_working(state: dict[str, Any], symbol: str, rows: dict[str, dict[str, Any]]
                     ) -> tuple[dict[str, dict[str, Any]], list[str]]:
    """Return controllable stops and blockers. Never adopt manual orders by default."""
    migrate_tracked_stop(state, symbol)
    stops, blockers = {}, []
    for oid, row in rows.items():
        if order_terminal(row):
            continue
        if stop_owned(state, symbol, oid):
            stops[oid] = row
        elif dedicated_account() and plain_stop(row):
            own_order(state, symbol, oid, "StopMarket")
            save_state(state)
            stops[oid] = row
            log(f"ADOPT AUTO-ONLY STOP account={current_account()} {symbol} order={oid}")
        else:
            blockers.append(oid)
    return stops, blockers


def ensure_tracked_visible(state: dict[str, Any], symbol: str, rows: dict[str, Any]) -> None:
    oid = get_stop_id(state, symbol)
    if not oid or oid in rows:
        return
    # An old DAY order may be absent once the trading date has rolled.
    # Fail closed for a same-day missing order: an accepted cancel or missing
    # row is not a final state. Require explicit broker/manual review.
    details = state["stop_details"].get(account_symbol_key(symbol), {})
    updated = str(details.get("updated_at", ""))
    if updated and updated[:10] < now_local().date().isoformat():
        # Prior-day orders which remain active are included in Get Orders;
        # absence of an older DAY order in two complete snapshots permits
        # clearing only the pointer, not deleting the ownership ledger.
        if oid in broker_orders(symbol):
            raise SafetyBlock(f"Tracked order {oid} appeared on second lookup")
        clear_stop_id(state, symbol)
        save_state(state)
        return
    raise SafetyBlock(f"Tracked stop {oid} missing from current broker snapshot; manual review")


def journal_submit(state: dict[str, Any], symbol: str, action: str, quantity: int,
                   order_type: str, *, stop_price: float | None = None,
                   before: int | None = None, expected: int | None = None) -> dict[str, Any]:
    """Persist intent BEFORE POST. A timeout / unknown response blocks resubmission."""
    key = account_symbol_key(symbol)
    if key in state["pending_orders"]:
        raise SafetyBlock("Previous order outcome unresolved; no additional order")
    pending = {
        "kind": order_type, "confirm_id": "BOT" + uuid.uuid4().hex[:19],
        "account": current_account(), "symbol": symbol, "action": action,
        "quantity": quantity, "stop_price": stop_price, "before": before,
        "expected": expected, "created_at": iso_now()
    }
    state["pending_orders"][key] = pending
    save_state(state)
    result = submit_order(symbol=symbol, action=action, quantity=quantity,
                          order_type=order_type, stop_price=stop_price,
                          confirm_id=pending["confirm_id"])
    oid = extract_order_id(result.get("response", {}))
    if result["accepted"] and oid:
        pending["order_id"] = oid
        own_order(state, symbol, oid, order_type)
        save_state(state)
        return result
    response = result.get("response", {})
    errors = list(response.get("Orders", [])) + list(response.get("Errors", []))
    explicit_rejection = not result["accepted"] and any(
        str(e.get("Error", "")).upper() in {"FAILED", "REJECTED", "ERROR"}
        for e in errors if isinstance(e, dict)
    )
    if explicit_rejection:
        state["pending_orders"].pop(key, None)
        save_state(state)
        return result
    raise SafetyBlock(f"{order_type} submission outcome unknown; do not resubmit "
                      f"confirm_id={pending['confirm_id']}")


def pending_resolved(state: dict[str, Any], symbol: str, rows: dict[str, Any],
                     actual: int) -> bool:
    key = account_symbol_key(symbol)
    pending = state["pending_orders"].get(key)
    if not pending:
        return True
    oid = pending.get("order_id")
    row = rows.get(oid)
    if not row:
        # No order ID after timeout/crash is intentionally quarantined.
        return False
    status = order_status(row)
    if pending["kind"] == "StopMarket":
        if status not in LIVE_STOP_STATES and not order_terminal(row):
            return False
    else:
        if not order_terminal(row):
            return False
        # A final market order can precede the updated position snapshot.
        # Use executed quantity, not the originally requested quantity.
        try:
            if len(row["Legs"]) != 1:
                return False
            executed = int(row["Legs"][0]["ExecQuantity"])
            before = int(pending["before"])
            if not 0 <= executed <= int(pending["quantity"]):
                return False
            expected = before + (executed if pending["action"] == "BUY" else -executed)
        except (KeyError, ValueError, TypeError):
            return False
        if actual != expected:
            return False
    state["pending_orders"].pop(key)
    save_state(state)
    log(f"ORDER VERIFIED account={current_account()} {symbol} id={oid} status={status}")
    return True


def wait_pending(state: dict[str, Any], symbol: str, seconds: float
                 ) -> tuple[bool, int, dict[str, Any]]:
    deadline = sleep_time.monotonic() + seconds
    while True:
        rows = broker_orders(symbol)
        actual, _ = broker_position(symbol)
        if pending_resolved(state, symbol, rows, actual):
            return True, actual, rows
        if sleep_time.monotonic() >= deadline:
            return False, actual, rows
        sleep_time.sleep(0.75)


def cancel_verified(state: dict[str, Any], symbol: str, ids: set[str],
                    rows: dict[str, Any]) -> dict[str, Any]:
    """Keep all IDs until explicit terminal status. A cancel response is not proof."""
    if not ids:
        return rows
    actual_before, _ = broker_position(symbol)
    executions_before = {}
    for oid in sorted(ids):
        row = rows.get(oid)
        if not row:
            raise SafetyBlock(f"Order {oid} missing before cancellation")
        try:
            leg = row["Legs"][0]
            if len(row["Legs"]) != 1:
                raise ValueError("multiple legs")
            executions_before[oid] = int(leg["ExecQuantity"])
            if executions_before[oid] and not order_terminal(row):
                raise SafetyBlock(f"Stop {oid} already partially filled; manual review")
        except (KeyError, ValueError, TypeError, IndexError) as exc:
            raise SafetyBlock(f"Unreadable execution quantity for {oid}") from exc
    for oid in sorted(ids):
        row = rows.get(oid)
        if row and not order_terminal(row):
            # UCN is cancel pending; don't spam a second cancellation.
            if order_status(row) != "UCN":
                try:
                    cancel_order(oid)
                except Exception as exc:
                    log(f"CANCEL REQUEST ERROR account={current_account()} {symbol} {oid}: {exc}")
    deadline = sleep_time.monotonic() + STOP_CANCEL_CONFIRM_SECONDS
    while True:
        if all(oid in rows and order_terminal(rows[oid]) for oid in ids):
            signed_fill = 0
            for oid in ids:
                try:
                    leg = rows[oid]["Legs"][0]
                    change = int(leg["ExecQuantity"]) - executions_before[oid]
                    if change < 0 or str(leg["BuyOrSell"]).upper() not in {"BUY", "SELL"}:
                        raise ValueError("inconsistent execution")
                    signed_fill += change if str(leg["BuyOrSell"]).upper() == "BUY" else -change
                except (KeyError, ValueError, TypeError, IndexError) as exc:
                    raise SafetyBlock(f"Unreadable final execution for {oid}") from exc
            if signed_fill:
                expected = actual_before + signed_fill
                settled, _ = wait_for_position(symbol, expected, POSITION_SETTLE_SECONDS)
                if settled != expected:
                    # Do not discard any ID or send another delta against a stale position.
                    raise SafetyBlock(f"Stop filled while canceling; waiting for broker position {expected:+d}")
                log(f"STOP FILL DURING CANCEL account={current_account()} {symbol} "
                    f"delta={signed_fill:+d} position={settled:+d}")
            log(f"CANCEL VERIFIED account={current_account()} {symbol} ids={sorted(ids)}")
            return rows
        if sleep_time.monotonic() >= deadline:
            unresolved = [oid for oid in ids if oid not in rows or not order_terminal(rows[oid])]
            raise SafetyBlock(f"Stop cancellation unresolved {unresolved}; no new order")
        sleep_time.sleep(0.75)
        rows = broker_orders(symbol)


def cancel_tracked_stop(state: dict[str, Any], symbol: str,
                        rows: dict[str, Any] | None = None) -> dict[str, Any]:
    # Despite the legacy function name this audits ALL known bot stop IDs.
    rows = broker_orders(symbol) if rows is None else rows
    ensure_tracked_visible(state, symbol, rows)
    stops, blockers = classify_working(state, symbol, rows)
    if blockers and stops:
        # If exposure remains, don't remove its protection just because an
        # unrelated/manual working order prevents the planned delta.
        actual_now, _ = broker_position(symbol)
        if actual_now != 0:
            raise SafetyBlock(f"Unowned working orders {blockers}; existing protection retained")
    if stops:
        rows = cancel_verified(state, symbol, set(stops), rows)
    oid = get_stop_id(state, symbol)
    if oid and oid in rows and order_terminal(rows[oid]):
        if order_status(rows[oid]) in {"FLL", "FLP", "FILLED"}:
            position_now, _ = broker_position(symbol)
            details = state["stop_details"].get(account_symbol_key(symbol), {})
            side = details.get("side")
            if (side == "LONG" and position_now > 0) or (side == "SHORT" and position_now < 0):
                raise SafetyBlock(f"Filled stop {oid} but broker still reports protected-side exposure; "
                                  "manual review before another delta")
        clear_stop_id(state, symbol)
        save_state(state)
    stops_after, blockers_after = classify_working(state, symbol, rows)
    if stops_after or blockers_after:
        raise SafetyBlock(f"Working orders remain account={current_account()} {symbol}: "
                          f"bot_stops={list(stops_after)}, unowned={blockers_after}")
    return {"status": "flat orders verified" if not stops else "stop cancellations verified",
            "canceled_ids": sorted(stops)}


def wait_for_position(
    symbol: str,
    expected: int,
    timeout_seconds: float
) -> tuple[int, float | None]:
    deadline = sleep_time.monotonic() + timeout_seconds
    latest = broker_position(symbol)

    while sleep_time.monotonic() < deadline:
        if latest[0] == expected:
            return latest

        sleep_time.sleep(0.5)
        latest = broker_position(symbol)

    return latest


# =========================================================
# FUTURES STOP CALCULATION
# =========================================================

def futures_specs(symbol: str) -> dict[str, float]:
    value = symbol.upper()

    if value.startswith("MNQ"):
        return {"point_value": 2.0, "tick_size": 0.25}

    if value.startswith("MGC"):
        return {"point_value": 10.0, "tick_size": 0.10}

    if value.startswith("MES"):
        return {"point_value": 5.0, "tick_size": 0.25}

    if value.startswith("SIL"):
        return {"point_value": 1000.0, "tick_size": 0.005}

    raise ValueError(
        f"Futures specifications are not configured for {symbol}"
    )


def round_stop_to_tick(
    price: float,
    side: str,
    tick_size: float
) -> float:
    tick_value = price / tick_size

    if side == "LONG":
        ticks = math.floor(tick_value)
    else:
        ticks = math.ceil(tick_value)

    return round(ticks * tick_size, 10)


def effective_net_stop_dollars(
    state: dict[str, Any],
    symbol: str,
    desired_target: int
) -> float:
    if desired_target == 0:
        return 0.0

    same_direction_records = []

    account = current_account()

    for record in state["strategies"].values():
        if record.get("account") != account or record.get("symbol") != symbol:
            continue

        target = int(record.get("target", 0))

        if desired_target > 0 and target > 0:
            same_direction_records.append(record)

        if desired_target < 0 and target < 0:
            same_direction_records.append(record)

    if not same_direction_records:
        return DEFAULT_BROKER_STOP_DOLLARS * abs(desired_target)

    total_risk = sum(
        float(
            record.get(
                "broker_stop_dollars",
                DEFAULT_BROKER_STOP_DOLLARS
            )
        )
        for record in same_direction_records
    )

    return max(1.0, total_risk)


def stop_matches(row: dict[str, Any], action: str, quantity: int, price: float) -> bool:
    try:
        leg = row["Legs"][0]
        return (
            order_status(row) in LIVE_STOP_STATES
            and str(row.get("OrderType", "")).upper() == "STOPMARKET"
            and len(row["Legs"]) == 1
            and str(leg.get("BuyOrSell", "")).upper() == action
            and int(leg["QuantityRemaining"]) == quantity
            and int(leg.get("ExecQuantity", 0)) == 0
            and abs(float(row["StopPrice"]) - price) < 0.000001
        )
    except (KeyError, TypeError, ValueError, IndexError):
        return False


def place_protective_stop(state: dict[str, Any], symbol: str, desired_target: int
                          ) -> dict[str, Any]:
    rows = broker_orders(symbol)
    actual, average_price = broker_position(symbol)
    if not pending_resolved(state, symbol, rows, actual):
        raise SafetyBlock("Unresolved order; cannot replace stop")
    if actual == 0:
        # Even if new stop creation is disabled, cancel orphaned owned stops.
        return cancel_tracked_stop(state, symbol, rows)
    if actual != desired_target or average_price is None:
        raise SafetyBlock("Broker position not synchronized; protective stop unchanged")
    if not BROKER_STOP_ENABLED:
        return {"status": "disabled"}
    ensure_tracked_visible(state, symbol, rows)
    stops, blockers = classify_working(state, symbol, rows)
    old_id = get_stop_id(state, symbol)
    if old_id in rows and order_status(rows[old_id]) in {"FLL", "FLP", "FILLED"}:
        raise SafetyBlock(f"Previous stop {old_id} filled; position update not yet reconciled")
    if blockers:
        raise SafetyBlock(f"Unowned working orders {blockers}; no new protective stop")
    specs = futures_specs(symbol)
    quantity = abs(actual)
    side = "LONG" if actual > 0 else "SHORT"
    action = "SELL" if actual > 0 else "BUY"
    risk_dollars = effective_net_stop_dollars(state, symbol, desired_target)
    distance = risk_dollars / (quantity * specs["point_value"])
    price = round_stop_to_tick(
        average_price - distance if actual > 0 else average_price + distance,
        side, specs["tick_size"]
    )
    # Adopt/keep ONE broker-confirmed matching stop and cancel duplicates.
    matches = [oid for oid, row in stops.items() if stop_matches(row, action, quantity, price)]
    tracked = get_stop_id(state, symbol)
    keep = tracked if tracked in matches else (sorted(matches)[0] if matches else None)
    remove_ids = set(stops) - ({keep} if keep else set())
    if remove_ids:
        rows = cancel_verified(state, symbol, remove_ids, rows)
        fresh_actual, fresh_average = broker_position(symbol)
        if fresh_actual != actual or fresh_average != average_price:
            raise SafetyBlock("Position changed while removing duplicate/old stops; no replacement")
        stops, blockers = classify_working(state, symbol, rows)
        if blockers or set(stops) != ({keep} if keep else set()):
            raise SafetyBlock("Unexpected working order after stop cleanup")
        previous_id = get_stop_id(state, symbol)
        if previous_id and previous_id != keep and previous_id in rows and order_terminal(rows[previous_id]):
            clear_stop_id(state, symbol)
            save_state(state)
    if keep:
        if not stop_matches(rows[keep], action, quantity, price):
            raise SafetyBlock("Retained stop changed during cancellation")
        if not stop_is_unchanged(state, symbol, side=side, quantity=quantity,
                                 average_price=average_price, stop_price=price,
                                 risk_dollars=risk_dollars):
            set_stop_id(state, symbol, keep, side=side, quantity=quantity,
                        average_price=average_price, stop_price=price, risk_dollars=risk_dollars)
            save_state(state)
        return {"status": "unchanged", "order_id": keep, "stop_price": price}
    # No working stop or other market/limit order can remain at this point.
    fresh_actual, fresh_average = broker_position(symbol)
    if fresh_actual != actual or fresh_average != average_price:
        raise SafetyBlock("Position changed before protective-stop submission")
    result = journal_submit(state, symbol, action, quantity, "StopMarket", stop_price=price)
    if not result["accepted"]:
        raise SafetyBlock("Protective stop rejected; check position immediately")
    oid = extract_order_id(result["response"])
    set_stop_id(state, symbol, oid, side=side, quantity=quantity,
                average_price=average_price, stop_price=price, risk_dollars=risk_dollars)
    save_state(state)
    verified, position_now, rows = wait_pending(state, symbol, STOP_CANCEL_CONFIRM_SECONDS)
    if not verified or position_now != actual or not stop_matches(rows.get(oid, {}), action, quantity, price):
        raise SafetyBlock(f"Protective stop {oid} not confirmed working; no duplicate submitted")
    log(f"STOP VERIFIED account={current_account()} {symbol} id={oid} "
        f"{action} {quantity} @ {price}")
    return {"status": "submitted and verified", "order_id": oid,
            "stop_price": price, "risk_dollars": risk_dollars}


# =========================================================
# TARGET ENGINE
# =========================================================

def reset_for_new_session(
    state: dict[str, Any],
    symbol: str,
    event_session_date: str
) -> bool:
    previous_date = state["symbol_session_dates"].get(account_symbol_key(symbol))

    if previous_date == event_session_date:
        return False

    log(
        f"NEW SESSION: {symbol}; "
        f"{previous_date} -> {event_session_date}. "
        f"Clearing prior-day strategy targets."
    )

    clear_symbol_targets(state, symbol, event_session_date)
    state["symbol_session_dates"][account_symbol_key(symbol)] = event_session_date
    save_state(state)
    return True


def order_cooldown_active(
    state: dict[str, Any],
    symbol: str
) -> bool:
    runtime = runtime_record(state, symbol)
    elapsed = sleep_time.time() - float(
        runtime.get("last_order_epoch", 0.0)
    )
    return elapsed < ORDER_COOLDOWN_SECONDS


def stamp_order_time(
    state: dict[str, Any],
    symbol: str
) -> None:
    runtime = runtime_record(state, symbol)
    runtime["last_order_at"] = iso_now()
    runtime["last_order_epoch"] = sleep_time.time()
    save_state(state)


def record_actual_position(
    state: dict[str, Any],
    symbol: str,
    actual: int
) -> None:
    """Remember the last broker position actually observed for this account+symbol."""
    runtime = runtime_record(state, symbol)
    runtime["last_actual_position"] = int(actual)
    runtime["last_actual_observed_at"] = iso_now()


def clear_targets_after_external_flat(state: dict[str, Any], symbol: str, *, reason: str) -> None:
    today = now_local().date().isoformat()
    clear_symbol_targets(state, symbol, today)
    state["symbol_session_dates"][account_symbol_key(symbol)] = today
    # Never discard a stop pointer simply because the position became flat.
    state["last_results"][account_symbol_key(symbol)] = {
        "status": "targets cleared", "symbol": symbol, "reason": reason, "time": iso_now()
    }
    save_state(state)


def reconcile_symbol(symbol: str, *, reason: str, force: bool = False,
                     allow_market_order: bool = False) -> dict[str, Any]:
    """One serialized account/symbol operation with broker order verification."""
    with trade_transaction():
        state = load_state()
        key = account_symbol_key(symbol)
        runtime = runtime_record(state, symbol)
        account = current_account()
        desired = desired_net_target(state, symbol)
        if desired != 0 or allow_market_order:
            runtime["flat_drift_candidate"] = None
        actual = None

        def finish(status: str, **extra: Any) -> dict[str, Any]:
            result = {"status": status, "account": account, "symbol": symbol,
                      "desired": desired, "actual": actual, "reason": reason,
                      "time": iso_now(), **extra}
            state["last_results"][key] = result
            runtime["last_reconcile_at"] = iso_now()
            runtime["last_error"] = None if status in {"synchronized", "external flat accepted"} else result
            save_state(state)
            return result

        try:
            if abs(desired) > MAX_NET_CONTRACTS:
                raise SafetyBlock(f"Desired net {desired} exceeds MAX_NET_CONTRACTS")
            migrate_tracked_stop(state, symbol)
            rows = broker_orders(symbol)
            actual, _ = broker_position(symbol)
            if BROKER_STOP_ENABLED and desired:
                futures_specs(symbol)  # Never open an instrument without known stop economics.
            if not pending_resolved(state, symbol, rows, actual):
                raise SafetyBlock("Order outcome still pending; no additional order")
            previous = runtime.get("last_actual_position")

            # A normal protective-stop fill/manual close must not reopen via
            # a heartbeat. Confirm flat twice before clearing nonzero targets.
            if (not allow_market_order and desired != 0 and actual == 0
                    and previous not in (None, 0)
                    and not order_cooldown_active(state, symbol)):
                sleep_time.sleep(0.25)
                actual, _ = broker_position(symbol)
                if actual == 0:
                    clear_targets_after_external_flat(state, symbol, reason="confirmed external flat")
                    desired = 0
                    record_actual_position(state, symbol, actual)
                    cleanup = cancel_tracked_stop(state, symbol)
                    log(f"EXTERNAL FLAT account={account} {symbol}; "
                        "targets cleared, no automatic reentry")
                    return finish("external flat accepted", protective_stop=cleanup)
            record_actual_position(state, symbol, actual)

            # Detect orphaned stops on any flat broker, even across sessions.
            if actual == 0:
                cleanup = cancel_tracked_stop(state, symbol, rows)
                if cleanup["canceled_ids"]:
                    actual, _ = broker_position(symbol)
                    if actual != 0:
                        raise SafetyBlock("Position changed during flat-order cleanup; check broker")

            if desired == actual:
                runtime["flat_drift_candidate"] = None
                runtime["last_drift_signature"] = None
                stop = ({"status": "flat orders verified"} if actual == 0
                        else place_protective_stop(state, symbol, desired))
                now_epoch = sleep_time.time()
                if allow_market_order or now_epoch - float(runtime.get("last_heartbeat_epoch", 0)) >= HEARTBEAT_INTERVAL_SECONDS:
                    log(f"HEARTBEAT account={account} {symbol}: desired={desired:+d} "
                        f"actual={actual:+d} stop={stop.get('status')}")
                    runtime["last_heartbeat_epoch"] = now_epoch
                return finish("synchronized", protective_stop=stop)

            # Periodic market orders remain prohibited except an explicitly
            # enabled, dedicated-account, confirmed FLAT-target emergency.
            if not allow_market_order:
                signature = f"{desired}:{actual}"
                if runtime.get("last_drift_signature") != signature:
                    log(f"POSITION DRIFT account={account} {symbol}: desired={desired:+d} "
                        f"actual={actual:+d}; NO ORDER SENT")
                    runtime["last_drift_signature"] = signature
                if desired == 0:
                    # Remove leftover bot stops even when not auto-flattening.
                    cancel_tracked_stop(state, symbol, rows)
                    confirmed, _ = broker_position(symbol)
                    if confirmed != actual:
                        runtime["flat_drift_candidate"] = None
                        actual = confirmed
                        record_actual_position(state, symbol, actual)
                        return finish("position changed during orphan cleanup")
                    if AUTO_FLATTEN_UNEXPECTED and dedicated_account() and abs(actual) <= MAX_NET_CONTRACTS:
                        candidate = runtime.get("flat_drift_candidate")
                        if candidate == actual and not order_cooldown_active(state, symbol):
                            log(f"EMERGENCY FLAT account={account} {symbol} actual={actual:+d}")
                            allow_market_order = True
                        else:
                            runtime["flat_drift_candidate"] = actual
                    else:
                        runtime["flat_drift_candidate"] = None
                if not allow_market_order:
                    return finish("drift detected - no automatic order")
            runtime["flat_drift_candidate"] = None

            # Never issue a market delta until all prior stops have actually
            # ended and every working order on that account/symbol is resolved.
            before = actual
            cancel_result = cancel_tracked_stop(state, symbol, broker_orders(symbol))
            actual, _ = broker_position(symbol)
            if actual != before:
                record_actual_position(state, symbol, actual)
                # Prior stop may have filled while cancellation was pending.
                # On an entry/reversal, do not blindly re-enter or reverse.
                if desired != 0:
                    if actual == 0:
                        clear_targets_after_external_flat(state, symbol, reason="stop filled during cancellation")
                        desired = 0
                    raise SafetyBlock("Position changed during stop cancellation; fresh signal required")
            delta = desired - actual
            if delta == 0:
                return finish("synchronized", protective_stop=place_protective_stop(state, symbol, desired))
            if abs(delta) > 2 * MAX_NET_CONTRACTS or abs(actual) > MAX_NET_CONTRACTS:
                raise SafetyBlock("Unexpected broker exposure exceeds safe order bounds")
            # Check again immediately before transmitting a market order.
            final_rows = broker_orders(symbol)
            stops, blockers = classify_working(state, symbol, final_rows)
            if stops or blockers:
                raise SafetyBlock(f"Working orders before entry/exit: {list(stops) + blockers}")
            final_actual, _ = broker_position(symbol)
            if final_actual != actual:
                raise SafetyBlock("Position changed immediately before market order")
            log(f"TARGET CHANGE account={account} {symbol}: desired={desired:+d} "
                f"actual={actual:+d} delta={delta:+d} | {reason}")
            action = "BUY" if delta > 0 else "SELL"
            stamp_order_time(state, symbol)
            result = journal_submit(state, symbol, action, abs(delta), "Market",
                                    before=actual, expected=desired)
            if not result["accepted"]:
                actual, _ = broker_position(symbol)
                # Preserve protection only where broker exposure equals target;
                # otherwise do not guess ownership or size of manual exposure.
                if actual:
                    try:
                        place_protective_stop(state, symbol, actual)
                    except Exception as exc:
                        log(f"PROTECTION ERROR account={account} {symbol}: {exc}")
                return finish("order rejected", order=result)
            verified, actual, rows = wait_pending(state, symbol, POSITION_SETTLE_SECONDS)
            record_actual_position(state, symbol, actual)
            if not verified:
                raise SafetyBlock("Market fill not verified; no duplicate market/stop order")
            # A partial fill requires supervision; never chase the missing qty.
            if actual != desired:
                if actual:
                    place_protective_stop(state, symbol, actual)
                return finish("broker fill differs from target - manual review", order=result)
            stop = place_protective_stop(state, symbol, desired)
            actual, _ = broker_position(symbol)
            if actual != desired:
                raise SafetyBlock("Broker position changed during post-fill protection")
            log(f"ORDER COMPLETE account={account} {symbol}: broker={actual:+d} "
                f"stop={stop.get('status')}")
            return finish("synchronized", order=result, protective_stop=stop,
                          cancel_previous_stop=cancel_result)
        except Exception as exc:
            log(f"SAFETY BLOCK account={account} {symbol}: {exc}")
            return finish("safety blocked - manual review", message=str(exc))


def apply_event(event: dict[str, Any]) -> dict[str, Any]:
    set_current_account(event["account"])
    symbol = event["symbol"]

    with trade_transaction():
        state = load_state()

        if event["event_id"] in state["processed_events"]:
            return {
                "status": "duplicate ignored",
                "event_id": event["event_id"]
            }

        if (ENABLE_SESSION_FILTER and not market_open() and
                event["signal"] in {"LONG", "SHORT"}):
            result = {"status": "session closed before queued entry", "event_id": event["event_id"]}
            mark_event_processed(state, event["event_id"], result["status"])
            save_state(state)
            return result

        reset_for_new_session(
            state,
            symbol,
            event["session_date"]
        )

        current = get_strategy_record(
            state,
            symbol,
            event["strategy"]
        )
        previous_event_time = int(
            current.get("last_event_time_ms", 0)
        )

        if (
            previous_event_time
            and event["event_time_ms"] + STALE_EVENT_TOLERANCE_MS
            < previous_event_time
        ):
            result = {
                "status": "stale event ignored",
                "event_id": event["event_id"],
                "event_time_ms": event["event_time_ms"],
                "previous_event_time_ms": previous_event_time,
                "strategy": event["strategy"],
                "symbol": symbol
            }
            mark_event_processed(
                state,
                event["event_id"],
                result["status"]
            )
            state["last_results"][account_symbol_key(symbol)] = result
            save_state(state)
            return result

        if event["signal"] == "LONG":
            target = event["contracts"]
        elif event["signal"] == "SHORT":
            target = -event["contracts"]
        elif event["signal"] in {"EXIT", "EXIT_SHORT", "BUY_TP", "SELL_TP"}:
            target = 0
        else:
            raise ValueError(
                f"Unhandled signal: {event['signal']}"
            )

        old_target = int(current.get("target", 0))

        # SIM strategies: an exit only closes its matching direction.
        # Existing LIVE strategy EXIT behavior is deliberately unchanged.
        if TRADING_MODE == "SIM":
            if event["signal"] in {"EXIT", "EXIT_SHORT", "BUY_TP", "SELL_TP"}:
                expected_direction = 1 if event["signal"] in {"EXIT", "BUY_TP"} else -1
                if old_target * expected_direction <= 0:
                    result = {
                        "status": "directional exit ignored - no matching strategy position",
                        "event_id": event["event_id"],
                        "strategy": event["strategy"],
                        "signal": event["signal"],
                        "symbol": symbol,
                        "old_strategy_target": old_target,
                        "new_strategy_target": old_target,
                        "time": iso_now(),
                    }
                    mark_event_processed(state, event["event_id"], result["status"])
                    state["last_results"][account_symbol_key(symbol)] = result
                    save_state(state)
                    return result

        # Direction-specific take-profit alerts only flatten the strategy that
        # generated them, and only if it is still in the expected direction.
        # A delayed BUY_TP must never flatten a new SHORT (and vice versa).
        # Keep generic EXIT / EXIT_SHORT semantics unchanged for existing bots.
        if event["signal"] in {"BUY_TP", "SELL_TP"}:
            expected_direction = 1 if event["signal"] == "BUY_TP" else -1
            if old_target * expected_direction <= 0:
                result = {
                    "status": "take profit ignored - no matching strategy position",
                    "event_id": event["event_id"],
                    "strategy": event["strategy"],
                    "signal": event["signal"],
                    "symbol": symbol,
                    "old_strategy_target": old_target,
                    "new_strategy_target": old_target,
                    "reason": "TP direction does not match current strategy target",
                    "time": iso_now()
                }
                mark_event_processed(state, event["event_id"], result["status"])
                state["last_results"][account_symbol_key(symbol)] = result
                save_state(state)
                log(f"TP IGNORED {symbol}: {event['strategy']} "
                    f"{event['signal']} current_target={old_target:+d}")
                return result

        set_strategy_target(
            state,
            symbol=symbol,
            strategy=event["strategy"],
            target=target,
            stop_dollars=event["broker_stop_dollars"],
            event_time_ms=event["event_time_ms"],
            event_id=event["event_id"],
            session_date=event["session_date"]
        )
        save_state(state)

        result = reconcile_symbol(
            symbol,
            reason=(
                f"event {event['strategy']} "
                f"{event['signal']} "
                f"{old_target:+d}->{target:+d}"
            ),
            force=True,
            allow_market_order=True
        )

        state = load_state()
        result["event_id"] = event["event_id"]
        result["strategy"] = event["strategy"]
        result["signal"] = event["signal"]
        result["old_strategy_target"] = old_target
        result["new_strategy_target"] = target
        result["targets"] = strategy_snapshot(state, symbol)

        mark_event_processed(
            state,
            event["event_id"],
            result["status"]
        )
        state["last_results"][account_symbol_key(symbol)] = result
        save_state(state)

        return result


# =========================================================
# BACKGROUND WORKERS
# =========================================================

def process_event_direct(event: dict[str, Any]) -> None:
    try:
        log(
            f"EVENT START: {event['event_id']} | "
            f"{event['strategy']} {event['signal']} "
            f"{event['symbol']} account={event['account']}"
        )
        result = apply_event(event)
        log(
            f"EVENT END: {event['event_id']} | "
            f"{result.get('status')}"
        )

    except Exception as exc:
        log(
            f"EVENT ERROR: {event.get('event_id')} | {exc}"
        )

        try:
            set_current_account(event["account"])
            with trade_transaction():
                state = load_state()
                symbol = event.get("symbol", "UNKNOWN")
                state["last_results"][account_symbol_key(symbol)] = {
                    "status": "direct worker error",
                    "message": str(exc),
                    "event_id": event.get("event_id"),
                    "time": iso_now()
                }
                save_state(state)
        except Exception as state_exc:
            log(f"STATE ERROR AFTER EVENT ERROR: {state_exc}")

    finally:
        with queued_event_ids_lock:
            queued_event_ids.discard(event.get("event_id", ""))


def reconciler_worker() -> None:
    # Give Gunicorn and OAuth a moment to initialize.
    sleep_time.sleep(5)

    first_pass = True

    while not shutdown_event.is_set():
        try:
            if AUTO_RECONCILE_ENABLED:
                state = load_state()
                account_symbols = known_account_symbols(state)

                for account, symbol in account_symbols:
                    set_current_account(account)
                    if first_pass and not AUTO_RECONCILE_ON_START:
                        continue

                    try:
                        reconcile_symbol(
                            symbol,
                            reason=(
                                "startup monitor"
                                if first_pass
                                else "periodic monitor"
                            ),
                            force=False,
                            allow_market_order=False
                        )
                    except Exception as exc:
                        log(
                            f"RECONCILE ERROR {symbol}: {exc}"
                        )

            first_pass = False

        except Exception as exc:
            log(f"RECONCILER ERROR: {exc}")

        shutdown_event.wait(RECONCILE_INTERVAL_SECONDS)


event_worker_thread: threading.Thread | None = None
reconciler_thread: threading.Thread | None = None
worker_start_lock = threading.Lock()


def ensure_background_workers() -> None:
    global reconciler_thread

    with worker_start_lock:
        if (
            reconciler_thread is None
            or not reconciler_thread.is_alive()
        ):
            log("STARTING MONITOR WORKER")
            reconciler_thread = threading.Thread(
                target=reconciler_worker,
                name="monitor-worker",
                daemon=True
            )
            reconciler_thread.start()


# =========================================================
# ACTIVE GUNICORN WORKER STARTUP
# =========================================================

@app.before_request
def ensure_monitor_in_active_worker() -> None:
    """
    Start or verify the monitor inside the actual Flask/Gunicorn worker
    that is serving this request. worker_start_lock prevents duplicates.
    """
    ensure_background_workers()


# =========================================================
# ROUTES
# =========================================================

@app.route("/", methods=["GET"])
def home():
    return (
        f"TradeStation Futures Bot {VERSION} | "
        f"Mode: {TRADING_MODE}",
        200
    )


@app.route("/health", methods=["GET"])
def health():
    try:
        ensure_background_workers()

        # Give a newly-created thread a fraction of a second to transition
        # into its running state before reporting health.
        if reconciler_thread is not None:
            reconciler_thread.join(timeout=0.05)

        token = get_access_token()

        return jsonify({
            "status": "ok",
            "version": VERSION,
            "mode": TRADING_MODE,
            "token_ok": bool(token),
            "accounts_configured": {
                "account_1": bool(ACCOUNT_1),
                "account_2": bool(ACCOUNT_2),
                "account_3": bool(ACCOUNT_3),
                "sim_account": bool(SIM_ACCOUNT)
            },
            "state_file": str(STATE_FILE),
            "legacy_queue_size": event_queue.qsize(),
            "active_event_count": len(queued_event_ids),
            "session_filter_enabled": ENABLE_SESSION_FILTER,
            "market_open": market_open(),
            "auto_reconcile_enabled": AUTO_RECONCILE_ENABLED,
            "broker_stop_enabled": BROKER_STOP_ENABLED,
            "event_processing": "serialized disk-locked transactions",
            "automation_only_slots": sorted(AUTOMATION_ONLY_SLOTS),
            "auto_flatten_unexpected": AUTO_FLATTEN_UNEXPECTED,
            "pending_order_count": len(load_state()["pending_orders"]),
            "reconciler_alive": (
                reconciler_thread is not None
                and reconciler_thread.is_alive()
            ),
            "reconciler_thread_name": (
                reconciler_thread.name
                if reconciler_thread is not None
                else None
            ),
            "reconciler_thread_ident": (
                reconciler_thread.ident
                if reconciler_thread is not None
                else None
            )
        })

    except Exception as exc:
        return jsonify({
            "status": "error",
            "version": VERSION,
            "message": str(exc)
        }), 500


@app.route("/state", methods=["GET"])
def state_view():
    state = load_state()
    accounts_payload: dict[str, Any] = {}

    for account, symbol in known_account_symbols(state):
        set_current_account(account)
        desired = desired_net_target(state, symbol)

        try:
            actual, average_price = broker_position(symbol)
            synchronized = actual == desired
            broker_error = None
        except Exception as exc:
            actual = None
            average_price = None
            synchronized = False
            broker_error = str(exc)

        desired_side, desired_qty = target_to_side_qty(desired)
        actual_side, actual_qty = (
            target_to_side_qty(actual) if actual is not None else ("UNKNOWN", 0)
        )

        acct = accounts_payload.setdefault(account, {"symbols": {}})
        acct["symbols"][symbol] = {
            "strategies": strategy_snapshot(state, symbol),
            "desired_broker": {"signed": desired, "side": desired_side, "qty": desired_qty},
            "actual_broker": {
                "signed": actual, "side": actual_side, "qty": actual_qty,
                "average_price": average_price, "error": broker_error
            },
            "synchronized": synchronized,
            "tracked_stop_order_id": get_stop_id(state, symbol),
            "pending_order": state["pending_orders"].get(account_symbol_key(symbol)),
            "runtime": state["symbol_runtime"].get(account_symbol_key(symbol), {}),
            "last_result": state["last_results"].get(account_symbol_key(symbol))
        }

    return jsonify({
        "version": VERSION,
        "mode": TRADING_MODE,
        "time": iso_now(),
        "accounts": accounts_payload
    })


def authorized_admin() -> bool:
    # Do not expose unauthenticated order-producing admin routes on public Render.
    supplied = request.headers.get("X-Webhook-Secret", "")
    return bool(WEBHOOK_SECRET and supplied == WEBHOOK_SECRET)


@app.route("/reconcile/<int:account_num>/<symbol>", methods=["POST"])
def manual_reconcile(account_num: int, symbol: str):
    if not authorized_admin():
        return jsonify({"error": "Manual route requires configured WEBHOOK_SECRET and X-Webhook-Secret header"}), 401
    accounts = ({1: SIM_ACCOUNT} if TRADING_MODE == "SIM" else {1: ACCOUNT_1, 2: ACCOUNT_2, 3: ACCOUNT_3})
    account = accounts.get(account_num, "")
    if not account:
        return jsonify({"error": "Invalid account number"}), 400
    set_current_account(account)

    resolved = resolve_symbol(symbol)

    if not resolved:
        return jsonify({"error": "Invalid symbol"}), 400

    try:
        return jsonify(
            reconcile_symbol(
                resolved,
                reason="manual reconcile",
                force=True,
                allow_market_order=True
            )
        )
    except Exception as exc:
        return jsonify({
            "status": "error",
            "message": str(exc)
        }), 500


@app.route("/flatten/<int:account_num>/<symbol>", methods=["POST"])
def flatten(account_num: int, symbol: str):
    if not authorized_admin():
        return jsonify({"error": "Manual route requires configured WEBHOOK_SECRET and X-Webhook-Secret header"}), 401
    accounts = ({1: SIM_ACCOUNT} if TRADING_MODE == "SIM" else {1: ACCOUNT_1, 2: ACCOUNT_2, 3: ACCOUNT_3})
    account = accounts.get(account_num, "")
    if not account:
        return jsonify({"error": "Invalid account number"}), 400
    set_current_account(account)

    resolved = resolve_symbol(symbol)

    if not resolved:
        return jsonify({"error": "Invalid symbol"}), 400

    with trade_transaction():
        try:
            state = load_state()
            today = now_local().date().isoformat()
            clear_symbol_targets(state, resolved, today)
            state["symbol_session_dates"][account_symbol_key(resolved)] = today
            save_state(state)

            result = reconcile_symbol(
                resolved,
                reason="manual flatten",
                force=True,
                allow_market_order=True
            )

            return jsonify(result)

        except Exception as exc:
            return jsonify({
                "status": "error",
                "message": str(exc)
            }), 500


@app.route("/webhook", methods=["POST"])
def webhook():
    data = request.get_json(force=True, silent=True)

    log(
        "WEBHOOK "
        f"{data.get('strategy') if isinstance(data, dict) else '?'} "
        f"{data.get('signal') if isinstance(data, dict) else '?'} "
        f"{data.get('symbol') if isinstance(data, dict) else '?'}"
    )

    if not isinstance(data, dict):
        return jsonify({
            "error": "Missing or invalid JSON"
        }), 400

    if WEBHOOK_SECRET:
        supplied = str(data.get("secret", "")).strip()
        if supplied != WEBHOOK_SECRET:
            return jsonify({
                "error": "Invalid webhook secret"
            }), 401

    try:
        event = parse_event(data)
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400

    if ENABLE_SESSION_FILTER and not market_open():
        if event["signal"] not in {"EXIT", "EXIT_SHORT", "BUY_TP", "SELL_TP"}:
            return jsonify({
                "status": "session closed",
                "event_id": event["event_id"]
            }), 200

    state = load_state()

    if event["event_id"] in state["processed_events"]:
        return jsonify({
            "status": "duplicate already processed",
            "event_id": event["event_id"]
        }), 200

    ensure_background_workers()

    with queued_event_ids_lock:
        if event["event_id"] in queued_event_ids:
            return jsonify({
                "status": "duplicate already queued",
                "event_id": event["event_id"]
            }), 200

        queued_event_ids.add(event["event_id"])

    event_thread = threading.Thread(
        target=process_event_direct,
        args=(event,),
        name=f"event-{event['strategy']}",
        daemon=True
    )
    event_thread.start()

    log(
        f"EVENT DISPATCHED: {event['event_id']} | "
        f"thread_alive={event_thread.is_alive()}"
    )

    return jsonify({
        "status": "accepted",
        "event_id": event["event_id"],
        "processing": "direct background thread"
    }), 202


if __name__ == "__main__":
    ensure_background_workers()
    app.run(host="0.0.0.0", port=10000)
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", "10000")), threaded=True)
