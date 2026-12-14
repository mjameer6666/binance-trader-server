"""
CYBER SHR 1K — Binance AI Trader Server (Render free tier)

নিরাপত্তা নিয়ম (কোডেই বসানো):
- ডিফল্ট DEMO (paper trading)। আসল টাকা নয়।
- MAIN শুধু তখনই চালু হবে যখন পরিবেশে MAIN_ENABLED=true AND
  BINANCE_API_KEY ও BINANCE_API_SECRET দুটোই সেট থাকবে।
- API key/secret কোডে কখনো লেখা হয় না, লগেও ছাপা হয় না।
- Emergency stop: POST /emergency-stop, হেডার X-Admin-Token = ADMIN_TOKEN env।
- লাভের কোনো গ্যারান্টি নেই।
"""
import hashlib
import hmac
import json
import os
import copy
import html as _html
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed, TimeoutError as FuturesTimeout
import time
import urllib.parse
import urllib.request
import urllib.error
import socket
import sys
from collections import deque
from datetime import datetime, timezone

import requests
from flask import Flask, jsonify, request

app = Flask(__name__)

# ----------------------------- Config (env only) -----------------------------
def _env_bool(name, default=False):
    return os.environ.get(name, str(default)).strip().lower() in ("1", "true", "yes", "on")

def _env_float(name, default):
    try:
        return float(os.environ.get(name, default))
    except (TypeError, ValueError):
        return float(default)

API_KEY = os.environ.get("BINANCE_API_KEY", "").strip()
API_SECRET = os.environ.get("BINANCE_API_SECRET", "").strip()
ADMIN_TOKEN = os.environ.get("ADMIN_TOKEN", "").strip()
MAIN_ENABLED = _env_bool("MAIN_ENABLED", False) and bool(API_KEY) and bool(API_SECRET)

PUBLIC_BASE = os.environ.get("BINANCE_PUBLIC_BASE", "https://data-api.binance.vision").rstrip("/")
SIGNED_BASE = os.environ.get("BINANCE_SIGNED_BASE", "https://api.binance.com").rstrip("/")
SCAN_INTERVAL = max(30, int(_env_float("SCAN_INTERVAL_SEC", 60)))
INTERVAL = os.environ.get("KLINE_INTERVAL", "15m")
MAX_ORDER_USDT = min(50.0, max(5.0, _env_float("MAX_ORDER_USDT", 10)))  # hard cap 50
TP_PCT = _env_float("TP_PCT", 3.0)
SL_PCT = _env_float("SL_PCT", 2.0)
DAILY_LOSS_LIMIT_USDT = _env_float("DAILY_LOSS_LIMIT_USDT", 20)
MIN_CONFIDENCE = _env_float("MIN_CONFIDENCE", 60)
MAX_POSITIONS = int(_env_float("MAX_POSITIONS", 3))
DEMO_START_USDT = _env_float("DEMO_START_USDT", 1000)
LEARNING_FILE = os.environ.get("LEARNING_FILE", "learning_log.jsonl")

COINS = [
    "BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT", "XRPUSDT",
    "DOGEUSDT", "ADAUSDT", "AVAXUSDT", "LINKUSDT", "POLUSDT",
    "DOTUSDT", "LTCUSDT", "NEARUSDT", "UNIUSDT", "ATOMUSDT",
    "ETCUSDT", "XLMUSDT", "INJUSDT", "SUIUSDT", "ARBUSDT",
]

# ----------------------------- State -----------------------------
lock = threading.Lock()
state = {
    "started_at": datetime.now(timezone.utc).isoformat(),
    "mode": "MAIN" if MAIN_ENABLED else "DEMO",
    "emergency_stopped": False,
    "last_scan_at": None,
    "scan_count": 0,
    "signals": {},            # symbol -> last signal dict
    "positions": {},          # symbol -> position dict
    "demo_balance_usdt": DEMO_START_USDT,
    "demo_realized_pnl": 0.0,
    "day": datetime.now(timezone.utc).date().isoformat(),
    "day_pnl": 0.0,
    "trades_closed": 0,
    "trades_won": 0,
    "last_error": None,
    "scan_started_at": None,
    "scanning": False,
    "coins_done": 0,
    "coins_total": len(COINS),
    "watchdog_count": 0,
    "last_watchdog_at": None,
    "recent_trades": [],
    "data_source": None,
    "last_diag_at": None,
}
# Scan scheduling guards (monotonic clock; not in snapshot).
# Render free can freeze/throttle the background thread between requests,
# so HTTP requests also trigger scans (see maybe_trigger_scan).
SCAN_DEADLINE_SEC = 25
SCAN_TRIGGER_MIN_INTERVAL_SEC = 50
SCAN_WATCHDOG_SEC = 90
_scan_generation = 0          # bumped on claim & watchdog; stale scans abort
_scan_started_mono = None
_last_scan_started_mono = None
learning_log = deque(maxlen=500)   # in-memory; file copy is ephemeral on Render free
_snapshot = copy.deepcopy(state)  # atomically replaced; /status & /health read this, never lock

def _publish_locked():
    """Call with lock held. Deep-copy so later mutations never touch readers."""
    global _snapshot
    _snapshot = copy.deepcopy(state)


def log_learning(event, detail_bn, data=None):
    entry = {
        "time": datetime.now(timezone.utc).isoformat(),
        "event": event,
        "detail_bn": detail_bn,
        "data": data or {},
    }
    learning_log.append(entry)
    try:  # ephemeral disk on Render free tier: হারিয়ে যেতে পারে, এটাই স্বাভাবিক
        with open(LEARNING_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except OSError:
        pass
    return entry


# ----------------------------- Indicators -----------------------------
def ema_series(values, period):
    if not values:
        return []
    k = 2 / (period + 1)
    out = [values[0]]
    for v in values[1:]:
        out.append(v * k + out[-1] * (1 - k))
    return out


def rsi(closes, period=14):
    if len(closes) < period + 1:
        return 50.0
    # Wilder smoothing (standard RSI)
    avg_gain = avg_loss = 0.0
    for i in range(1, period + 1):
        d = closes[i] - closes[i - 1]
        avg_gain += max(d, 0.0) / period
        avg_loss += max(-d, 0.0) / period
    for i in range(period + 1, len(closes)):
        d = closes[i] - closes[i - 1]
        avg_gain = (avg_gain * (period - 1) + max(d, 0.0)) / period
        avg_loss = (avg_loss * (period - 1) + max(-d, 0.0)) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return 100 - 100 / (1 + rs)


def macd_hist(closes):
    if len(closes) < 35:
        return 0.0
    fast = ema_series(closes, 12)
    slow = ema_series(closes, 26)
    macd_line = [f - s for f, s in zip(fast, slow)]
    signal_line = ema_series(macd_line, 9)
    return macd_line[-1] - signal_line[-1]


def analyse(symbol, closes):
    """Ensemble: EMA trend + RSI + MACD. Score -100..+100, confidence 0..100."""
    price = closes[-1]
    ema9 = ema_series(closes, 9)[-1]
    ema21 = ema_series(closes, 21)[-1]
    r = rsi(closes)
    hist = macd_hist(closes)

    score, reasons = 0.0, []
    if ema9 > ema21:
        score += 35; reasons.append("EMA9 > EMA21 (ঊর্ধ্বমুখী ট্রেন্ড)")
    else:
        score -= 35; reasons.append("EMA9 < EMA21 (নিম্নমুখী ট্রেন্ড)")
    if r < 30:
        score += 30; reasons.append(f"RSI {r:.0f} oversold — dip-buy সুযোগ")
    elif r > 70:
        score -= 30; reasons.append(f"RSI {r:.0f} overbought — সতর্কতা")
    elif r >= 50:
        score += 10; reasons.append(f"RSI {r:.0f} ইতিবাচক")
    else:
        score -= 10; reasons.append(f"RSI {r:.0f} দুর্বল")
    if hist > 0:
        score += 35; reasons.append("MACD histogram ধনাত্মক")
    else:
        score -= 35; reasons.append("MACD histogram ঋণাত্মক")

    confidence = min(100.0, abs(score))
    if score >= 40:
        action = "BUY"
    elif score <= -40:
        action = "SELL"
    else:
        action = "WAIT"
    return {
        "symbol": symbol, "price": price, "action": action,
        "score": round(score, 1), "confidence_pct": round(confidence, 1),
        "rsi": round(r, 1), "ema9": ema9, "ema21": ema21,
        "macd_hist": hist, "reasons_bn": reasons,
        "target_pct": TP_PCT, "note_bn": "আনুমানিক, লাভের গ্যারান্টি নয়",
    }


# ----------------------------- Binance -----------------------------
_PUBLIC_FALLBACKS = [PUBLIC_BASE, "https://api.binance.com", "https://api1.binance.com"]

# CoinGecko ids for the 20 symbols (free public API, no key).
COINGECKO_IDS = {
    "BTCUSDT": "bitcoin", "ETHUSDT": "ethereum", "BNBUSDT": "binancecoin",
    "SOLUSDT": "solana", "XRPUSDT": "ripple", "DOGEUSDT": "dogecoin",
    "ADAUSDT": "cardano", "AVAXUSDT": "avalanche-2", "LINKUSDT": "chainlink",
    "POLUSDT": "polygon-ecosystem-token", "DOTUSDT": "polkadot",
    "LTCUSDT": "litecoin", "NEARUSDT": "near", "UNIUSDT": "uniswap",
    "ATOMUSDT": "cosmos", "ETCUSDT": "ethereum-classic", "XLMUSDT": "stellar",
    "INJUSDT": "injective-protocol", "SUIUSDT": "sui", "ARBUSDT": "arbitrum",
}
COINGECKO_BASE = "https://api.coingecko.com/api/v3"


def _run_with_join_timeout(fn, timeout_sec):
    """Run fn() in a daemon thread; abandon it after timeout_sec.

    requests/urllib timeouts do NOT cover DNS resolution (getaddrinfo can
    hang indefinitely), and a hung thread cannot be killed in Python.
    Abandoning a daemon thread is the only hard bound: the caller always
    returns within timeout_sec. Abandoned threads are daemon + few (one
    per attempt) and die with the process / when the socket finally errors.
    Returns (True, value) or (False, exception_or_TimeoutError)."""
    box = {}
    def _target():
        try:
            box["value"] = fn()
        except BaseException as exc:  # noqa: BLE001 - reported to caller
            box["error"] = exc
    t = threading.Thread(target=_target, daemon=True)
    t.start()
    t.join(max(0.1, timeout_sec))
    if t.is_alive():
        return False, TimeoutError(f"hard timeout {timeout_sec:.0f}s (DNS/connect hang?)")
    if "error" in box:
        return False, box["error"]
    return True, box.get("value")


def _http_get_json(url, timeout_sec=4):
    """GET JSON via urllib with socket timeout, hard-bounded by join timeout."""
    def _get():
        req = urllib.request.Request(url, headers={"User-Agent": "cyber-shr-trader/1.0",
                                                    "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout_sec) as r:
            return r.status, json.loads(r.read().decode("utf-8", "replace"))
    ok, val = _run_with_join_timeout(_get, timeout_sec + 1.5)
    if not ok:
        raise val
    return val  # (status, parsed_json)


def _binance_closes(symbol, budget_sec):
    last_exc = None
    deadline = time.monotonic() + budget_sec
    for base in dict.fromkeys(_PUBLIC_FALLBACKS):
        remaining = deadline - time.monotonic()
        if remaining <= 0.5:
            break
        url = (f"{base}/api/v3/klines?symbol={symbol}"
               f"&interval={INTERVAL}&limit=100")
        try:
            _status, data = _http_get_json(url, timeout_sec=min(3, remaining))
            return [float(k[4]) for k in data]
        except Exception as exc:
            last_exc = exc
    raise last_exc or TimeoutError("Binance fetch budget exhausted")


def _coingecko_ohlc_closes(symbol, budget_sec):
    cid = COINGECKO_IDS[symbol]
    url = f"{COINGECKO_BASE}/coins/{cid}/ohlc?vs_currency=usd&days=1"
    _status, data = _http_get_json(url, timeout_sec=min(5, max(1, budget_sec)))
    # [[ts_ms, open, high, low, close], ...] ~30-min candles for 1 day
    return [float(row[4]) for row in data]


def _coingecko_sparkline_all(budget_sec):
    """One-call fallback if OHLC rate-limits (429): 7d hourly sparkline."""
    ids = ",".join(COINGECKO_IDS[s] for s in COINS)
    url = (f"{COINGECKO_BASE}/coins/markets?vs_currency=usd&ids={ids}"
           f"&sparkline=true&per_page=50&page=1")
    _status, data = _http_get_json(url, timeout_sec=min(8, max(1, budget_sec)))
    by_id = {row.get("id"): row for row in data if isinstance(row, dict)}
    out = {}
    for sym in COINS:
        row = by_id.get(COINGECKO_IDS[sym]) or {}
        prices = ((row.get("sparkline_in_7d") or {}).get("price") or [])
        if len(prices) >= 35:
            out[sym] = [float(p) for p in prices]
    return out


def fetch_closes(symbol, budget_sec=8):
    """Back-compat single-symbol fetch (Binance, then CoinGecko OHLC)."""
    try:
        return _binance_closes(symbol, budget_sec)
    except Exception:
        return _coingecko_ohlc_closes(symbol, budget_sec)


def signed_request(method, path, params):
    """MAIN only. Secret is used for HMAC locally, never logged or returned."""
    params = dict(params)
    params["timestamp"] = int(time.time() * 1000)
    query = urllib.parse.urlencode(params)
    signature = hmac.new(API_SECRET.encode(), query.encode(), hashlib.sha256).hexdigest()
    r = requests.request(
        method, f"{SIGNED_BASE}{path}?{query}&signature={signature}",
        headers={"X-MBX-APIKEY": API_KEY}, timeout=(3, 5),
    )
    r.raise_for_status()
    return r.json()


def main_market_buy(symbol, usdt):
    return signed_request("POST", "/api/v3/order", {
        "symbol": symbol, "side": "BUY", "type": "MARKET",
        "quoteOrderQty": f"{usdt:.2f}",
    })


def main_market_sell(symbol, qty):
    return signed_request("POST", "/api/v3/order", {
        "symbol": symbol, "side": "SELL", "type": "MARKET",
        "quantity": f"{qty:.8f}".rstrip("0").rstrip("."),
    })


# ----------------------------- Trading logic -----------------------------
def _roll_day():
    today = datetime.now(timezone.utc).date().isoformat()
    if state["day"] != today:
        state["day"], state["day_pnl"] = today, 0.0



def _finalize_close(pos, price, reason_bn):
    """Accounting for a closed position. Call with lock held, order already done."""
    symbol = pos["symbol"]
    pnl = (price - pos["entry_price"]) * pos["qty"]
    if pos["mode"] != "MAIN":
        state["demo_balance_usdt"] += pos["cost_usdt"] + pnl
        state["demo_realized_pnl"] += pnl
    state["day_pnl"] += pnl
    state["trades_closed"] += 1
    if pnl > 0:
        state["trades_won"] += 1
    state["recent_trades"] = (state.get("recent_trades", []) + [{
        "symbol": symbol, "entry_price": pos["entry_price"], "exit_price": price,
        "pnl_usdt": round(pnl, 4), "reason_bn": reason_bn, "mode": pos["mode"],
        "closed_at": datetime.now(timezone.utc).isoformat(),
    }])[-50:]
    log_learning(
        "close", f"{symbol} বন্ধ ({reason_bn}) — লাভ/ক্ষতি {pnl:+.2f} USDT",
        {"symbol": symbol, "entry": pos["entry_price"], "exit": price, "pnl": pnl, "mode": pos["mode"]},
    )


def _execute_closes(intents):
    """Run MAIN sell orders OUTSIDE the lock (max 5s each), then finalize briefly."""
    for pos, price, reason_bn in intents:
        symbol = pos["symbol"]
        if pos["mode"] == "MAIN":
            try:
                main_market_sell(symbol, pos["qty"] * 0.999)  # fee buffer
            except Exception as exc:  # restore position if sell failed
                with lock:
                    state["positions"].setdefault(symbol, pos)
                    state["last_error"] = f"MAIN sell failed {symbol}: {exc}"
                    _publish_locked()
                log_learning("main_sell_failed", f"{symbol} বিক্রি ব্যর্থ, পজিশন রাখা হলো", {"error": str(exc)})
                continue
        with lock:
            _finalize_close(pos, price, reason_bn)
            _publish_locked()


def _reserve_open_locked(sig):
    """Validate + tentatively reserve a position. Call with lock held.
    Returns (pos, usdt) if a MAIN order must run outside the lock, else None."""
    symbol, price = sig["symbol"], sig["price"]
    if state["emergency_stopped"] or symbol in state["positions"]:
        return None
    if len(state["positions"]) >= MAX_POSITIONS:
        return None
    if sig["action"] != "BUY" or sig["confidence_pct"] < MIN_CONFIDENCE:
        return None
    if state["day_pnl"] <= -abs(DAILY_LOSS_LIMIT_USDT):
        log_learning("daily_loss_stop", "দৈনিক লস সীমা পৌঁছেছে — আজ নতুন ট্রেড বন্ধ")
        return None
    usdt = MAX_ORDER_USDT
    if not MAIN_ENABLED and state["demo_balance_usdt"] < usdt:
        usdt = state["demo_balance_usdt"]
        if usdt < 5:
            return None
    if not MAIN_ENABLED:
        state["demo_balance_usdt"] -= usdt
    pos = {
        "symbol": symbol, "entry_price": price, "qty": usdt / price,
        "cost_usdt": usdt, "mode": state["mode"],
        "tp_price": price * (1 + TP_PCT / 100),
        "sl_price": price * (1 - SL_PCT / 100),
        "opened_at": datetime.now(timezone.utc).isoformat(),
        "confidence_pct": sig["confidence_pct"],
        "pending": MAIN_ENABLED,
    }
    state["positions"][symbol] = pos
    if not MAIN_ENABLED:
        log_learning(
            "open",
            f"{symbol} কেনা ({state['mode']}) {usdt:.2f} USDT, আত্মবিশ্বাস {sig['confidence_pct']:.0f}%",
            {"symbol": symbol, "price": price, "usdt": usdt, "reasons_bn": sig["reasons_bn"]},
        )
        return None
    return pos, usdt, sig


def _execute_opens(intents):
    """Run MAIN buy orders OUTSIDE the lock; roll back reservation on failure."""
    for pos, usdt, sig in intents:
        symbol = pos["symbol"]
        try:
            main_market_buy(symbol, usdt)
        except Exception as exc:
            with lock:
                if state["positions"].get(symbol) is pos:
                    del state["positions"][symbol]
                state["last_error"] = f"MAIN buy failed {symbol}: {exc}"
                _publish_locked()
            log_learning("main_buy_failed", f"{symbol} MAIN কেনা ব্যর্থ", {"error": str(exc)})
            continue
        with lock:
            pos["pending"] = False
            _publish_locked()
        log_learning(
            "open",
            f"{symbol} কেনা ({pos['mode']}) {usdt:.2f} USDT, আত্মবিশ্বাস {sig['confidence_pct']:.0f}%",
            {"symbol": symbol, "price": pos["entry_price"], "usdt": usdt, "reasons_bn": sig["reasons_bn"]},
        )


FETCH_DEADLINE_SEC = 20  # total budget for all 20 coins

def _fetch_all(gen):
    """Fetch all coins inside a hard 20s deadline, progress per coin.

    Runs in the HTTP request thread (see maybe_trigger_scan): on Render
    free a spawned scan thread may get no CPU between requests (observed
    coins_done=0 forever, watchdog retriggers froze too), but the request
    thread is guaranteed CPU while handling the request. Inside it, a
    small pool parallelises fetches; every attempt is join-timeout
    bounded (DNS hang included), and collection stops at the deadline.
    Binance first; coins Binance cannot deliver fall back to CoinGecko
    OHLC, then one-call CoinGecko sparkline if OHLC rate-limits.
    Returns (results, errors, data_source)."""
    deadline = time.monotonic() + FETCH_DEADLINE_SEC
    by_symbol, done = {}, 0
    source = "binance"
    def _progress():
        with lock:
            if gen == _scan_generation:
                state["coins_done"] = done
                state["data_source"] = source
                _publish_locked()
    def _collect(fetch_fn, symbols, phase_deadline, workers):
        nonlocal done
        pool = ThreadPoolExecutor(max_workers=workers)
        futs = {pool.submit(fetch_fn, sym): sym for sym in symbols}
        try:
            for fut in as_completed(futs, timeout=max(0.1, phase_deadline - time.monotonic())):
                sym = futs[fut]
                try:
                    closes = fut.result(timeout=0.5)
                    if closes and len(closes) >= 35:
                        by_symbol[sym] = (sym, analyse(sym, closes), None)
                    elif closes:
                        by_symbol[sym] = (sym, None, None)
                    else:
                        by_symbol[sym] = (sym, None, "empty data")
                except Exception as exc:
                    by_symbol[sym] = (sym, None, str(exc)[:200])
                done = len(by_symbol); _progress()
        except FuturesTimeout:
            pass
        finally:
            pool.shutdown(wait=False, cancel_futures=True)
    # Phase 1: Binance, up to 12s
    _collect(lambda sym: _binance_closes(sym, 6), COINS,
             min(deadline, time.monotonic() + 12), workers=10)
    missing = [s for s in COINS if s not in by_symbol or by_symbol[s][2]]
    # Phase 2: CoinGecko OHLC for whatever Binance missed
    if missing and time.monotonic() < deadline - 1:
        source = "coingecko-ohlc" if len(missing) == len(COINS) else "binance+coingecko"
        for sym in missing:
            by_symbol.pop(sym, None)
        done = len(by_symbol); _progress()
        _collect(lambda sym: _coingecko_ohlc_closes(sym, 6), missing,
                 deadline - 2, workers=5)
        missing = [s for s in COINS if s not in by_symbol or by_symbol[s][2]]
    # Phase 3: one-call sparkline if still missing (e.g. OHLC 429)
    if missing and time.monotonic() < deadline - 0.5:
        try:
            all_closes = _coingecko_sparkline_all(deadline - time.monotonic())
            if all_closes:
                source = "coingecko-sparkline" if len(missing) == len(COINS) else "binance+coingecko"
                for sym in missing:
                    c = all_closes.get(sym)
                    if c:
                        by_symbol[sym] = (sym, analyse(sym, c), None)
        except Exception:
            pass
    results, errors = [], 0
    for sym in COINS:
        row = by_symbol.get(sym, (sym, None, "timeout: 20s deadline-এ ডেটা আসেনি"))
        if row[2]:
            errors += 1
        results.append(row)
    done = len(COINS); _progress()
    if errors == len(COINS):
        source = "none"
    return results, errors, source


def _watchdog_locked(now_mono):
    """Call with lock held. If a scan has been 'scanning' > SCAN_WATCHDOG_SEC,
    assume its thread is frozen/stuck: invalidate it (generation bump, so if
    it ever resumes it aborts before applying results/orders), clear the
    flag and allow a retrigger. Returns True if watchdog fired."""
    global _scan_generation, _scan_started_mono
    if not state["scanning"] or _scan_started_mono is None:
        return False
    if now_mono - _scan_started_mono <= SCAN_WATCHDOG_SEC:
        return False
    _scan_generation += 1
    _scan_started_mono = None
    state["scanning"] = False
    state["last_error"] = "scan timeout watchdog: আগের স্ক্যান আটকে ছিল, নতুন স্ক্যান চালু হচ্ছে"
    state["watchdog_count"] = state.get("watchdog_count", 0) + 1
    state["last_watchdog_at"] = datetime.now(timezone.utc).isoformat()
    _publish_locked()
    return True


def _claim_scan_locked(now_mono):
    """Call with lock held. Claim the single scan slot if allowed.
    Returns generation id, or None if a scan is running / too soon."""
    global _scan_generation, _scan_started_mono, _last_scan_started_mono
    _watchdog_locked(now_mono)
    if state["scanning"]:
        return None
    if (_last_scan_started_mono is not None
            and now_mono - _last_scan_started_mono <= SCAN_TRIGGER_MIN_INTERVAL_SEC):
        return None
    _scan_generation += 1
    _scan_started_mono = now_mono
    _last_scan_started_mono = now_mono
    state["scan_started_at"] = datetime.now(timezone.utc).isoformat()
    state["scanning"] = True
    state["coins_done"] = 0
    state["coins_total"] = len(COINS)
    _publish_locked()
    return _scan_generation


def maybe_trigger_scan(source="http"):
    """Request-driven scan trigger (health/dashboard/status/background).

    Render free may freeze the background thread between requests, so any
    incoming request can start a scan in a fresh daemon thread — guarded so
    only one scan runs at a time and at most one start per
    SCAN_TRIGGER_MIN_INTERVAL_SEC. A scan stuck > SCAN_WATCHDOG_SEC is
    invalidated by the watchdog first, then retriggered here.
    Returns True if a new scan thread was started."""
    with lock:
        gen = _claim_scan_locked(time.monotonic())
    if gen is None:
        return False
    # Run INLINE in the calling (HTTP request / background) thread.
    # A spawned thread may get no CPU on Render free between requests
    # (observed: coins_done=0 forever, watchdog retriggers also froze).
    # The claiming request waits at most ~FETCH_DEADLINE_SEC + order time;
    # concurrent requests are not blocked (claim guard) and read snapshot.
    _scan_worker(gen)
    return True


def _scan_worker(gen):
    global _scan_started_mono
    try:
        _scan_once_claimed(gen)
    except Exception as exc:  # never leave scanning=True behind
        with lock:
            if gen == _scan_generation and state["scanning"]:
                state["scanning"] = False
                _scan_started_mono = None
                state["last_error"] = f"scan error: {exc}"
                _publish_locked()
        log_learning("scan_error", f"স্ক্যানে ত্রুটি: {exc}")


def scan_once():
    """Synchronous scan (direct callers/tests). Same guards as HTTP trigger,
    except it runs in the calling thread. Returns True if a scan ran."""
    with lock:
        gen = _claim_scan_locked(time.monotonic())
    if gen is None:
        return False
    _scan_worker(gen)
    return True


def _scan_once_claimed(gen):
    global _scan_started_mono
    # 1) Fetch OUTSIDE lock: sequential, 20s deadline, CoinGecko fallback.
    results, errors, data_source = _fetch_all(gen)
    # 2) Brief lock: apply results only if still the current generation.
    #    A watchdog-invalidated (previously stuck) scan aborts here, before
    #    any state change or order, so it cannot duplicate the new scan.
    close_intents, open_intents = [], []
    with lock:
        if gen != _scan_generation:
            log_learning("scan_stale_abort",
                         "আটকে থাকা পুরনো স্ক্যান বাতিল — নতুন স্ক্যানই কার্যকর")
            return
        _roll_day()
        for symbol, sig, err in results:
            if err:
                state["last_error"] = f"{symbol}: {err}"
                continue
            if sig is None:
                continue
            state["signals"][symbol] = sig
            pos = state["positions"].get(symbol)
            if pos and not pos.get("pending"):
                reason = None
                if state["emergency_stopped"]:
                    reason = "Emergency Stop"
                elif sig["price"] >= pos["tp_price"]:
                    reason = "Take Profit"
                elif sig["price"] <= pos["sl_price"]:
                    reason = "Stop Loss"
                elif sig["action"] == "SELL" and sig["confidence_pct"] >= 70:
                    reason = "শক্তিশালী SELL সিগন্যাল"
                if reason:
                    close_intents.append((state["positions"].pop(symbol), sig["price"], reason))
            elif not pos:
                intent = _reserve_open_locked(sig)
                if intent:
                    open_intents.append(intent)
        state["last_scan_at"] = datetime.now(timezone.utc).isoformat()
        state["scan_count"] += 1
        state["scanning"] = False
        state["coins_done"] = len(COINS)
        state["data_source"] = data_source
        _scan_started_mono = None
        if not errors:
            state["last_error"] = None
        _publish_locked()
    if errors == len(COINS):
        log_learning("scan_failed", "সব কয়েনের ডেটা আনা ব্যর্থ — নেটওয়ার্ক/Binance পরীক্ষা করুন")
    # 3) Orders outside the lock; each finalizes with a brief lock.
    _execute_closes(close_intents)
    _execute_opens(open_intents)


def background_loop():
    log_learning("start", f"সার্ভার চালু — মোড {state['mode']}, {len(COINS)} কয়েন স্ক্যান হবে")
    while True:
        try:
            maybe_trigger_scan("background")
        except Exception as exc:  # loop must never die
            with lock:
                state["last_error"] = str(exc)
                _publish_locked()
        time.sleep(SCAN_INTERVAL)


if not _env_bool("TRADER_DISABLE_BACKGROUND", False):  # tests only; Render leaves unset
    threading.Thread(target=background_loop, daemon=True, name="trader-loop").start()

# ----------------------------- HTTP API -----------------------------
@app.get("/health")
def health():
    maybe_trigger_scan("health")  # keep-awake ping also drives scanning
    snap = _snapshot
    return jsonify({"ok": True, "status_bn": "সার্ভার চলছে", "mode": snap["mode"],
                    "last_scan_at": snap["last_scan_at"],
                    "scan_count": snap["scan_count"],
                    "scanning": snap.get("scanning", False),
                    "coins_done": snap.get("coins_done", 0),
                    "coins_total": snap.get("coins_total", len(COINS)),
                    "data_source": snap.get("data_source")})


@app.get("/")
def index():
    maybe_trigger_scan("dashboard")
    snap = _snapshot
    e = _html.escape
    def fmt(v):
        return "-" if v is None else e(str(v))
    pos_rows = ""
    for pos in snap["positions"].values():
        cur = snap["signals"].get(pos["symbol"], {}).get("price", pos["entry_price"])
        pnl = (cur - pos["entry_price"]) * pos["qty"]
        color = "#0a0" if pnl >= 0 else "#c00"
        pos_rows += (f"<tr><td>{e(pos['symbol'])}</td><td>{pos['entry_price']:.6g}</td>"
                     f"<td>{cur:.6g}</td><td style='color:{color}'><b>{pnl:+.2f}</b></td>"
                     f"<td>{pos['cost_usdt']:.2f}</td></tr>")
    if not pos_rows:
        pos_rows = "<tr><td colspan='5'>এখন কোনো খোলা পজিশন নেই — সার্ভার সুযোগ খুঁজছে</td></tr>"
    sig_rows = ""
    for sig in sorted(snap["signals"].values(), key=lambda x: x["score"], reverse=True)[:5]:
        act = {"BUY": "🟢 কেনার সিগন্যাল", "SELL": "🔴 বিক্রির সিগন্যাল"}.get(sig["action"], "⚪ অপেক্ষা")
        sig_rows += f"<tr><td>{e(sig['symbol'])}</td><td>{act}</td><td>{sig['confidence_pct']:.0f}%</td><td>{sig['price']:.6g}</td></tr>"
    if not sig_rows:
        sig_rows = "<tr><td colspan='4'>প্রথম স্ক্যান চলছে… একটু অপেক্ষা করুন</td></tr>"
    trade_rows = ""
    for t in reversed(snap.get("recent_trades", [])[-10:]):
        color = "#0a0" if t["pnl_usdt"] >= 0 else "#c00"
        trade_rows += (f"<tr><td>{e(t['symbol'])}</td><td>{t['entry_price']:.6g} → {t['exit_price']:.6g}</td>"
                       f"<td style='color:{color}'><b>{t['pnl_usdt']:+.2f}</b></td><td>{e(t['reason_bn'])}</td></tr>")
    if not trade_rows:
        trade_rows = "<tr><td colspan='4'>এখনো কোনো ট্রেড বন্ধ হয়নি</td></tr>"
    mode_bn = "🔴 আসল টাকা (MAIN)" if snap["mode"] == "MAIN" else "🟡 ডেমো (কাগুজে টাকা)"
    err = f"<p style='color:#c00'>⚠️ শেষ error: {e(str(snap['last_error']))}</p>" if snap["last_error"] else ""
    body = f"""<!doctype html><html lang="bn"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="refresh" content="30"><title>CYBER SHR AI Trader</title>
<style>body{{font-family:sans-serif;margin:12px;background:#0b0f0c;color:#e8f5e9}}
table{{width:100%;border-collapse:collapse;margin:8px 0 20px}}td,th{{border:1px solid #2e4a35;padding:7px;text-align:left}}
h1{{font-size:20px}}h2{{font-size:16px;color:#69f0ae}}.card{{background:#132017;padding:12px;border-radius:10px}}</style></head>
<body><h1>🤖 CYBER SHR AI Trader — সার্ভার</h1>
<div class="card"><p><b>মোড:</b> {mode_bn} &nbsp; <b>অবস্থা:</b> {'বন্ধ (Emergency Stop)' if snap['emergency_stopped'] else 'চলছে'}</p>
<p><b>স্ক্যান:</b> {snap['scan_count']} বার &nbsp; <b>শেষ স্ক্যান:</b> {fmt(snap['last_scan_at'])} &nbsp; <b>অগ্রগতি:</b> {snap.get('coins_done',0)}/{snap.get('coins_total',20)} কয়েন{' (স্ক্যান চলছে…)' if snap.get('scanning') else ''} &nbsp; <b>ডেটা:</b> {fmt(snap.get('data_source'))}</p>
<p><b>আজকের লাভ/ক্ষতি:</b> {snap['day_pnl']:+.2f} USDT &nbsp; <b>বন্ধ ট্রেড:</b> {snap['trades_closed']}</p>{err}</div>
<h2>📈 খোলা পজিশন (যা কিনে রেখেছে)</h2>
<table><tr><th>কয়েন</th><th>কেনা দাম</th><th>এখনকার দাম</th><th>লাভ/ক্ষতি $</th><th>খরচ $</th></tr>{pos_rows}</table>
<h2>🎯 সেরা সিগন্যাল</h2>
<table><tr><th>কয়েন</th><th>সিগন্যাল</th><th>আত্মবিশ্বাস</th><th>দাম</th></tr>{sig_rows}</table>
<h2>🧾 বন্ধ হওয়া ট্রেড (বিক্রি)</h2>
<table><tr><th>কয়েন</th><th>কেনা → বিক্রি</th><th>লাভ/ক্ষতি $</th><th>কারণ</th></tr>{trade_rows}</table>
<p>পেজটি প্রতি ৩০ সেকেন্ডে নিজে আপডেট হয়। ফোনের অ্যাপে MAIN চালু করার দরকার নেই — এখানেই দেখা যাবে সার্ভার কী কিনছে/বেচছে। লাভের কোনো গ্যারান্টি নেই।</p>
</body></html>"""
    return body, 200, {"Content-Type": "text/html; charset=utf-8"}


@app.get("/status")
def status():
    maybe_trigger_scan("status")
    snap = _snapshot
    if True:  # snapshot read, no lock
        positions = []
        unrealized = 0.0
        for pos in snap["positions"].values():
            cur = snap["signals"].get(pos["symbol"], {}).get("price", pos["entry_price"])
            pnl = (cur - pos["entry_price"]) * pos["qty"]
            unrealized += pnl
            positions.append({**pos, "current_price": cur, "live_pnl_usdt": round(pnl, 4)})
        closed = snap["trades_closed"]
        best = sorted(snap["signals"].values(), key=lambda s: s["score"], reverse=True)[:5]
        return jsonify({
            "status_bn": "বন্ধ (Emergency Stop)" if snap["emergency_stopped"] else "চলছে",
            "mode": snap["mode"],
            "mode_bn": "আসল টাকা (MAIN)" if MAIN_ENABLED else "ডেমো (কাগুজে টাকা, আসল নয়)",
            "started_at": snap["started_at"],
            "last_scan_at": snap["last_scan_at"],
            "scan_count": snap["scan_count"],
            "coins_scanned": len(COINS),
            "demo_balance_usdt": round(snap["demo_balance_usdt"], 2),
            "demo_realized_pnl_usdt": round(snap["demo_realized_pnl"], 2),
            "unrealized_pnl_usdt": round(unrealized, 2),
            "today_pnl_usdt": round(snap["day_pnl"], 2),
            "daily_loss_limit_usdt": DAILY_LOSS_LIMIT_USDT,
            "win_rate_pct": round(100 * snap["trades_won"] / closed, 1) if closed else None,
            "trades_closed": closed,
            "open_positions": positions,
            "recent_trades": list(reversed(snap.get("recent_trades", []))),
            "scan_started_at": snap.get("scan_started_at"),
            "scanning": snap.get("scanning", False),
            "coins_done": snap.get("coins_done", 0),
            "coins_total": snap.get("coins_total", len(COINS)),
            "watchdog_count": snap.get("watchdog_count", 0),
            "last_watchdog_at": snap.get("last_watchdog_at"),
            "data_source": snap.get("data_source"),
            "top_signals": best,
            "settings": {"max_order_usdt": MAX_ORDER_USDT, "tp_pct": TP_PCT, "sl_pct": SL_PCT,
                         "min_confidence": MIN_CONFIDENCE, "interval": INTERVAL},
            "last_error": snap["last_error"],
            "note_bn": "Render ফ্রি ডিস্ক অস্থায়ী — restart হলে শেখার লগ/DEMO ব্যালেন্স রিসেট হতে পারে।",
        })



@app.get("/diag")
def diag():
    """Network diagnosis, no secrets, does NOT trigger a scan.
    Each probe is hard-bounded by a join timeout (DNS included), so this
    endpoint itself cannot hang: worst case ~15s if everything hangs."""
    hosts = ["data-api.binance.vision", "api.binance.com",
             "api.coingecko.com", "example.com"]
    urls = {
        "binance_vision_klines": "https://data-api.binance.vision/api/v3/klines?symbol=BTCUSDT&interval=15m&limit=5",
        "binance_api_klines": "https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval=15m&limit=5",
        "coingecko_ping": "https://api.coingecko.com/api/v3/ping",
        "example_https": "https://example.com/",
    }
    out = {"time": datetime.now(timezone.utc).isoformat(),
           "python": sys.version.split()[0], "mode": _snapshot["mode"],
           "scan_count": _snapshot["scan_count"],
           "scanning": _snapshot.get("scanning"),
           "coins_done": _snapshot.get("coins_done"),
           "data_source": _snapshot.get("data_source"),
           "watchdog_count": _snapshot.get("watchdog_count"),
           "last_error": _snapshot.get("last_error"),
           "dns": {}, "https": {}}
    for host in hosts:
        t0 = time.monotonic()
        ok, val = _run_with_join_timeout(
            lambda h=host: socket.getaddrinfo(h, 443, proto=socket.IPPROTO_TCP), 3)
        ms = round((time.monotonic() - t0) * 1000)
        if ok:
            ips = sorted({row[4][0] for row in val})
            out["dns"][host] = {"ok": True, "ms": ms, "ips": ips[:4]}
        else:
            out["dns"][host] = {"ok": False, "ms": ms, "error": str(val)[:200]}
    for name, url in urls.items():
        t0 = time.monotonic()
        def _probe(u=url):
            req = urllib.request.Request(u, headers={"User-Agent": "cyber-shr-trader-diag/1.0"})
            with urllib.request.urlopen(req, timeout=4) as r:
                body = r.read(512)
                return r.status, len(body)
        ok, val = _run_with_join_timeout(_probe, 5.5)
        ms = round((time.monotonic() - t0) * 1000)
        if ok:
            out["https"][name] = {"ok": True, "ms": ms, "status": val[0]}
        else:
            code = getattr(val, "code", None)  # HTTPError still proves reachability
            out["https"][name] = {"ok": False, "ms": ms, "status": code,
                                  "error": str(val)[:200]}
    with lock:
        state["last_diag_at"] = out["time"]
        _publish_locked()
    return jsonify(out)

@app.get("/signals")
def signals():
    snap = _snapshot
    return jsonify({"signals": sorted(snap["signals"].values(),
                                           key=lambda s: s["score"], reverse=True)})


@app.get("/learning")
def learning():
    return jsonify({
        "count": len(learning_log),
        "note_bn": "শেখার লগ মেমরিতে থাকে; ফাইল কপি Render ফ্রিতে অস্থায়ী (ephemeral)।",
        "log": list(learning_log)[-100:],
    })


def _check_admin():
    if not ADMIN_TOKEN:
        return jsonify({"ok": False, "error_bn": "ADMIN_TOKEN সেট করা নেই — এই বোতাম বন্ধ"}), 403
    if request.headers.get("X-Admin-Token", "") != ADMIN_TOKEN:
        return jsonify({"ok": False, "error_bn": "ভুল টোকেন"}), 401
    return None


@app.post("/emergency-stop")
def emergency_stop():
    err = _check_admin()
    if err:
        return err
    with lock:  # brief: flag + collect positions, no network under lock
        state["emergency_stopped"] = True
        intents = []
        for symbol in list(state["positions"]):
            pos = state["positions"][symbol]
            if pos.get("pending"):
                continue  # buy in flight; next scan closes it (emergency check)
            price = state["signals"].get(symbol, {}).get("price", pos["entry_price"])
            intents.append((state["positions"].pop(symbol), price, "Emergency Stop"))
        _publish_locked()
    _execute_closes(intents)  # MAIN sells outside lock, 5s timeout each
    log_learning("emergency_stop", "জরুরি বন্ধ চাপা হয়েছে — সব পজিশন বন্ধের চেষ্টা করা হলো")
    return jsonify({"ok": True, "message_bn": "জরুরি বন্ধ চালু — নতুন ট্রেড হবে না"})


@app.post("/resume")
def resume():
    err = _check_admin()
    if err:
        return err
    with lock:
        state["emergency_stopped"] = False
        _publish_locked()
    log_learning("resume", "সার্ভার আবার চালু করা হলো")
    return jsonify({"ok": True, "message_bn": "আবার চালু হলো"})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)))
