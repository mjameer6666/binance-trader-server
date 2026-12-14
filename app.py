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
import threading
import time
import urllib.parse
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
}
learning_log = deque(maxlen=500)   # in-memory; file copy is ephemeral on Render free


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
def fetch_closes(symbol):
    r = requests.get(
        f"{PUBLIC_BASE}/api/v3/klines",
        params={"symbol": symbol, "interval": INTERVAL, "limit": 100},
        timeout=15,
    )
    r.raise_for_status()
    return [float(k[4]) for k in r.json()]


def signed_request(method, path, params):
    """MAIN only. Secret is used for HMAC locally, never logged or returned."""
    params = dict(params)
    params["timestamp"] = int(time.time() * 1000)
    query = urllib.parse.urlencode(params)
    signature = hmac.new(API_SECRET.encode(), query.encode(), hashlib.sha256).hexdigest()
    r = requests.request(
        method, f"{SIGNED_BASE}{path}?{query}&signature={signature}",
        headers={"X-MBX-APIKEY": API_KEY}, timeout=20,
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


def close_position(symbol, price, reason_bn):
    pos = state["positions"].pop(symbol, None)
    if not pos:
        return
    pnl = (price - pos["entry_price"]) * pos["qty"]
    if pos["mode"] == "MAIN":
        try:
            main_market_sell(symbol, pos["qty"] * 0.999)  # fee buffer
        except Exception as exc:  # keep position if sell failed
            state["positions"][symbol] = pos
            state["last_error"] = f"MAIN sell failed {symbol}: {exc}"
            log_learning("main_sell_failed", f"{symbol} বিক্রি ব্যর্থ, পজিশন রাখা হলো", {"error": str(exc)})
            return
    else:
        state["demo_balance_usdt"] += pos["cost_usdt"] + pnl
        state["demo_realized_pnl"] += pnl
    state["day_pnl"] += pnl
    state["trades_closed"] += 1
    if pnl > 0:
        state["trades_won"] += 1
    log_learning(
        "close", f"{symbol} বন্ধ ({reason_bn}) — লাভ/ক্ষতি {pnl:+.2f} USDT",
        {"symbol": symbol, "entry": pos["entry_price"], "exit": price, "pnl": pnl, "mode": pos["mode"]},
    )


def maybe_open(sig):
    symbol, price = sig["symbol"], sig["price"]
    if state["emergency_stopped"] or symbol in state["positions"]:
        return
    if len(state["positions"]) >= MAX_POSITIONS:
        return
    if sig["action"] != "BUY" or sig["confidence_pct"] < MIN_CONFIDENCE:
        return
    if state["day_pnl"] <= -abs(DAILY_LOSS_LIMIT_USDT):
        log_learning("daily_loss_stop", "দৈনিক লস সীমা পৌঁছেছে — আজ নতুন ট্রেড বন্ধ")
        return
    usdt = MAX_ORDER_USDT
    if not MAIN_ENABLED and state["demo_balance_usdt"] < usdt:
        usdt = state["demo_balance_usdt"]
        if usdt < 5:
            return
    if MAIN_ENABLED:
        try:
            main_market_buy(symbol, usdt)
        except Exception as exc:
            state["last_error"] = f"MAIN buy failed {symbol}: {exc}"
            log_learning("main_buy_failed", f"{symbol} MAIN কেনা ব্যর্থ", {"error": str(exc)})
            return
    else:
        state["demo_balance_usdt"] -= usdt
    state["positions"][symbol] = {
        "symbol": symbol, "entry_price": price, "qty": usdt / price,
        "cost_usdt": usdt, "mode": state["mode"],
        "tp_price": price * (1 + TP_PCT / 100),
        "sl_price": price * (1 - SL_PCT / 100),
        "opened_at": datetime.now(timezone.utc).isoformat(),
        "confidence_pct": sig["confidence_pct"],
    }
    log_learning(
        "open",
        f"{symbol} কেনা ({state['mode']}) {usdt:.2f} USDT, আত্মবিশ্বাস {sig['confidence_pct']:.0f}%",
        {"symbol": symbol, "price": price, "usdt": usdt, "reasons_bn": sig["reasons_bn"]},
    )


def scan_once():
    with lock:
        _roll_day()
        errors = 0
        for symbol in COINS:
            try:
                closes = fetch_closes(symbol)
                if len(closes) < 35:
                    continue
                sig = analyse(symbol, closes)
            except Exception as exc:
                errors += 1
                state["last_error"] = f"{symbol}: {exc}"
                continue
            state["signals"][symbol] = sig
            pos = state["positions"].get(symbol)
            if pos:
                if sig["price"] >= pos["tp_price"]:
                    close_position(symbol, sig["price"], "Take Profit")
                elif sig["price"] <= pos["sl_price"]:
                    close_position(symbol, sig["price"], "Stop Loss")
                elif sig["action"] == "SELL" and sig["confidence_pct"] >= 70:
                    close_position(symbol, sig["price"], "শক্তিশালী SELL সিগন্যাল")
            else:
                maybe_open(sig)
        state["last_scan_at"] = datetime.now(timezone.utc).isoformat()
        state["scan_count"] += 1
        if errors == len(COINS):
            log_learning("scan_failed", "সব কয়েনের ডেটা আনা ব্যর্থ — নেটওয়ার্ক/Binance পরীক্ষা করুন")


def background_loop():
    log_learning("start", f"সার্ভার চালু — মোড {state['mode']}, {len(COINS)} কয়েন স্ক্যান হবে")
    while True:
        try:
            scan_once()
        except Exception as exc:  # loop must never die
            with lock:
                state["last_error"] = str(exc)
        time.sleep(SCAN_INTERVAL)


threading.Thread(target=background_loop, daemon=True, name="trader-loop").start()

# ----------------------------- HTTP API -----------------------------
@app.get("/health")
def health():
    return jsonify({"ok": True, "status_bn": "সার্ভার চলছে", "mode": state["mode"],
                    "last_scan_at": state["last_scan_at"]})


@app.get("/")
def index():
    return jsonify({
        "name": "CYBER SHR 1K — AI Trader Server",
        "message_bn": "সার্ভার চলছে। বিস্তারিত দেখতে /status খুলুন।",
        "mode": state["mode"],
        "warning_bn": "লাভের কোনো গ্যারান্টি নেই। ডিফল্ট DEMO।",
    })


@app.get("/status")
def status():
    with lock:
        positions = []
        unrealized = 0.0
        for pos in state["positions"].values():
            cur = state["signals"].get(pos["symbol"], {}).get("price", pos["entry_price"])
            pnl = (cur - pos["entry_price"]) * pos["qty"]
            unrealized += pnl
            positions.append({**pos, "current_price": cur, "live_pnl_usdt": round(pnl, 4)})
        closed = state["trades_closed"]
        best = sorted(state["signals"].values(), key=lambda s: s["score"], reverse=True)[:5]
        return jsonify({
            "status_bn": "বন্ধ (Emergency Stop)" if state["emergency_stopped"] else "চলছে",
            "mode": state["mode"],
            "mode_bn": "আসল টাকা (MAIN)" if MAIN_ENABLED else "ডেমো (কাগুজে টাকা, আসল নয়)",
            "started_at": state["started_at"],
            "last_scan_at": state["last_scan_at"],
            "scan_count": state["scan_count"],
            "coins_scanned": len(COINS),
            "demo_balance_usdt": round(state["demo_balance_usdt"], 2),
            "demo_realized_pnl_usdt": round(state["demo_realized_pnl"], 2),
            "unrealized_pnl_usdt": round(unrealized, 2),
            "today_pnl_usdt": round(state["day_pnl"], 2),
            "daily_loss_limit_usdt": DAILY_LOSS_LIMIT_USDT,
            "win_rate_pct": round(100 * state["trades_won"] / closed, 1) if closed else None,
            "trades_closed": closed,
            "open_positions": positions,
            "top_signals": best,
            "settings": {"max_order_usdt": MAX_ORDER_USDT, "tp_pct": TP_PCT, "sl_pct": SL_PCT,
                         "min_confidence": MIN_CONFIDENCE, "interval": INTERVAL},
            "last_error": state["last_error"],
            "note_bn": "Render ফ্রি ডিস্ক অস্থায়ী — restart হলে শেখার লগ/DEMO ব্যালেন্স রিসেট হতে পারে।",
        })


@app.get("/signals")
def signals():
    with lock:
        return jsonify({"signals": sorted(state["signals"].values(),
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
    with lock:
        state["emergency_stopped"] = True
        # Close DEMO positions at last known price; MAIN positions are left
        # with exchange-side caution note (sell attempted at market).
        for symbol in list(state["positions"]):
            price = state["signals"].get(symbol, {}).get("price",
                        state["positions"][symbol]["entry_price"])
            close_position(symbol, price, "Emergency Stop")
    log_learning("emergency_stop", "জরুরি বন্ধ চাপা হয়েছে — সব পজিশন বন্ধের চেষ্টা করা হলো")
    return jsonify({"ok": True, "message_bn": "জরুরি বন্ধ চালু — নতুন ট্রেড হবে না"})


@app.post("/resume")
def resume():
    err = _check_admin()
    if err:
        return err
    with lock:
        state["emergency_stopped"] = False
    log_learning("resume", "সার্ভার আবার চালু করা হলো")
    return jsonify({"ok": True, "message_bn": "আবার চালু হলো"})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)))
