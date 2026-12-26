   import os
os.environ["OPENBLAS_NUM_THREADS"] = "1"
os.environ["OMP_NUM_THREADS"] = "1"

import asyncio, json, threading, uuid, time, math
from datetime import datetime
from pathlib import Path
from fastapi import FastAPI
from fastapi.responses import FileResponse
from pydantic import BaseModel
import requests
import pandas as pd

app = FastAPI()

SYMBOLS = ["XAUUSD", "BTCUSD", "EURUSD", "GBPUSD", "USDJPY"]
YF_SYM = {"XAUUSD":"GC=F","BTCUSD":"BTC-USD","EURUSD":"EURUSD=X","GBPUSD":"GBPUSD=X","USDJPY":"USDJPY=X"}
YF_TF  = {"5m":("5m","5d"),"15m":("15m","1mo"),"1h":("60m","3mo"),"1d":("1d","2y"),"1w":("1wk","5y")}
HEAD = {"User-Agent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}

CACHE = {}
TTL = {"5m":60,"15m":120,"1h":300,"4h":900,"1d":1800,"1w":3600}
STATE_FILE = Path(__file__).parent / "state.json"
LOCK = threading.Lock()
SCAN_WAKE = threading.Event()

COOLDOWN_MIN = 120
COOLDOWN_BTC_MIN = 180

UPSTASH_URL = os.environ.get("UPSTASH_REDIS_REST_URL", "").rstrip("/")
UPSTASH_TOKEN = os.environ.get("UPSTASH_REDIS_REST_TOKEN", "")
TG_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TG_CHAT = os.environ.get("TELEGRAM_CHAT_ID", "")
CMB_KEY = os.environ.get("CALLMEBOT_API_KEY", "")
CMB_PHONE = os.environ.get("CALLMEBOT_PHONE", "")
TMB_API_KEY = os.environ.get("TEXTMEBOT_API_KEY", "L8e7gHd9DdUN")
TMB_RECIPIENT = os.environ.get("TEXTMEBOT_RECIPIENT", "+233557256903")

LAST_ALERT = {}

def today_str():
    return datetime.utcnow().strftime("%Y-%m-%d")

STATE = {
    "equity": 10000.0,
    "funded_amount": 10000.0,
    "day_start_equity": 10000.0,
    "daily_pnl": 0.0,
    "day_date": today_str(),
    "risk_pct": 1.0,
    "max_daily_loss_pct": 3.0,
    "max_positions": 2,
    "positions": [],
    "closed": [],
    "signals": [],
    "scanner_enabled": True,
    "scan_interval_sec": 120,
    "scanner_symbols": list(SYMBOLS),
    "range_filter_enabled": True,
    "adx_threshold": 20.0,
    "last_scan_time": None,
    "last_scan_summary": "Not scanned yet",
}

def send_alert(text):
    if TMB_API_KEY and TMB_RECIPIENT:
        try:
            r = requests.get(
                "https://api.textmebot.com/send.php",
                params={"recipient": TMB_RECIPIENT, "apikey": TMB_API_KEY, "text": text, "json": "yes"},
                timeout=12,
            )
            if r.status_code == 200:
                return True
        except Exception:
            pass
    if CMB_KEY and CMB_PHONE:
        try:
            r = requests.get(
                "https://api.callmebot.com/whatsapp.php",
                params={"phone": CMB_PHONE, "text": text, "apikey": CMB_KEY},
                timeout=10,
            )
            if r.status_code == 200:
                return True
        except Exception:
            pass
    if TG_TOKEN and TG_CHAT:
        try:
            r = requests.post(f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage", data={"chat_id": TG_CHAT, "text": text}, timeout=10)
            return r.ok
        except Exception:
            pass
    return False

def send_signal_alert(sym, msg):
    now = time.time()
    if now - LAST_ALERT.get(sym, 0) < 1800:
        return
    LAST_ALERT[sym] = now
    send_alert(msg)

def _load_state():
    data = None
    if UPSTASH_URL and UPSTASH_TOKEN:
        try:
            r = requests.get(f"{UPSTASH_URL}/get/smc_state", headers={"Authorization": f"Bearer {UPSTASH_TOKEN}"}, timeout=8)
            val = r.json().get("result")
            if val:
                data = json.loads(val) if isinstance(val, str) else val
        except Exception:
            data = None
    if data is None and STATE_FILE.exists():
        try:
            data = json.loads(STATE_FILE.read_text())
        except Exception:
            data = None
    if isinstance(data, dict):
        for k in STATE.keys():
            if k in data:
                STATE[k] = data[k]
    if not isinstance(STATE.get("scanner_symbols"), list) or not STATE["scanner_symbols"]:
        STATE["scanner_symbols"] = list(SYMBOLS)
    else:
        STATE["scanner_symbols"] = [s for s in STATE["scanner_symbols"] if s in SYMBOLS] or list(SYMBOLS)
    try:
        STATE["scan_interval_sec"] = max(30, min(int(STATE.get("scan_interval_sec", 120)), 3600))
    except Exception:
        STATE["scan_interval_sec"] = 120
    if not isinstance(STATE.get("scanner_enabled"), bool):
        STATE["scanner_enabled"] = True
    if not isinstance(STATE.get("range_filter_enabled"), bool):
        STATE["range_filter_enabled"] = True
    try:
        STATE["adx_threshold"] = max(5.0, min(float(STATE.get("adx_threshold", 20.0)), 50.0))
    except Exception:
        STATE["adx_threshold"] = 20.0
    try:
        STATE["max_positions"] = max(1, min(int(STATE.get("max_positions", 2)), 2))
    except Exception:
        STATE["max_positions"] = 2
    check_daily_reset()

def _save_state_unlocked():
    try:
        STATE_FILE.write_text(json.dumps(STATE, default=str))
    except Exception:
        pass
    if UPSTASH_URL and UPSTASH_TOKEN:
        try:
            requests.post(f"{UPSTASH_URL}/set/smc_state", data=json.dumps(STATE, default=str), headers={"Authorization": f"Bearer {UPSTASH_TOKEN}"}, timeout=8)
        except Exception:
            pass

def check_daily_reset():
    td = today_str()
    if STATE.get("day_date") != td:
        STATE["day_date"] = td
        STATE["day_start_equity"] = STATE["equity"]
        STATE["daily_pnl"] = 0.0

_load_state()

def _cache_get(k):
    v = CACHE.get(k)
    if v and time.time() - v[0] < v[1]:
        return v[2]
    return None

def _cache_set(k, df, ttl):
    CACHE[k] = (time.time(), ttl, df)

def _yahoo(sym, tf, limit):
    code, rng = YF_TF[tf]
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{YF_SYM[sym]}?interval={code}&range={rng}"
    r = requests.get(url, headers=HEAD, timeout=15)
    res = r.json().get("chart", {}).get("result")
    if not res:
        return pd.DataFrame()
    q = res[0]["indicators"]["quote"][0]
    ts = res[0].get("timestamp")
    if not ts:
        return pd.DataFrame()
    df = pd.DataFrame({
        "open": q.get("open"), "high": q.get("high"), "low": q.get("low"),
        "close": q.get("close"), "volume": q.get("volume") or [0] * len(ts),
    }, index=pd.to_datetime(ts, unit="s", utc=True).tz_localize(None))
    return df.dropna(subset=["open", "high", "low", "close"]).tail(limit)

def _binance(sym, tf, limit):
    if sym != "BTCUSD":
        return pd.DataFrame()
    m = {"5m":"5m","15m":"15m","1h":"1h","4h":"4h","1d":"1d","1w":"1w"}
    r = requests.get("https://api.binance.com/api/v3/klines", params={"symbol":"BTCUSDT","interval":m.get(tf,"1h"),"limit":limit}, timeout=15)
    arr = r.json()
    if not isinstance(arr, list) or not arr:
        return pd.DataFrame()
    df = pd.DataFrame(arr, columns=["t","open","high","low","close","volume","x","y","z","a","b","c"])
    df["t"] = pd.to_datetime(df["t"], unit="ms")
    for c in ("open","high","low","close","volume"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df.set_index("t")[["open","high","low","close","volume"]].dropna().tail(limit)

def ohlc(sym, tf, limit=300, force=False):
    key = (sym, tf, limit)
    if not force:
        c = _cache_get(key)
        if c is not None:
            return c
    df = pd.DataFrame()
    if tf == "4h":
        base = ohlc(sym, "1h", 1000, force=force)
        if not base.empty:
            df = base.resample("4h").agg({"open":"first","high":"max","low":"min","close":"last","volume":"sum"}).dropna().tail(limit)
    else:
        try:
            df = _yahoo(sym, tf, limit)
        except Exception:
            df = pd.DataFrame()
        if df.empty:
            try:
                df = _binance(sym, tf, limit)
            except Exception:
                df = pd.DataFrame()
    _cache_set(key, df, TTL.get(tf, 120))
    return df

def is_market_open(sym):
    if "BTC" in sym:
        return True
    now = datetime.utcnow()
    wd = now.weekday()
    if wd == 5:
        return False
    if wd == 6 and now.hour < 22:
        return False
    if wd == 4 and now.hour >= 21:
        return False
    return True

def swings(df, w=2):
    h, l = df["high"].values, df["low"].values
    out = []
    for i in range(w, len(df) - w):
        if h[i] == max(h[i - w:i + w + 1]):
            out.append((i, float(h[i]), "high"))
        if l[i] == min(l[i - w:i + w + 1]):
            out.append((i, float(l[i]), "low"))
    return out

def atr(df, period=14):
    if df is None or len(df) < period + 1:
        return 0.0
    h, l, c = df["high"].astype(float), df["low"].astype(float), df["close"].astype(float)
    tr = pd.concat([h - l, (h - c.shift()).abs(), (l - c.shift()).abs()], axis=1).max(axis=1)
    val = tr.rolling(period).mean().iloc[-1]
    return float(val) if not pd.isna(val) else 0.0

def adx(df, period=14):
    if df is None or len(df) < period * 2:
        return 0.0
    high = df["high"].astype(float)
    low = df["low"].astype(float)
    close = df["close"].astype(float)
    up = high.diff()
    down = -low.diff()
    plus_dm = pd.Series(0.0, index=df.index)
    minus_dm = pd.Series(0.0, index=df.index)
    plus_dm[(up > down) & (up > 0)] = up[(up > down) & (up > 0)]
    minus_dm[(down > up) & (down > 0)] = down[(down > up) & (down > 0)]
    tr = pd.concat([high - low, (high - close.shift()).abs(), (low - close.shift()).abs()], axis=1).max(axis=1)
    atr_s = tr.ewm(alpha=1/period, min_periods=period, adjust=False).mean()
    plus_di = 100 * (plus_dm.ewm(alpha=1/period, min_periods=period, adjust=False).mean() / atr_s)
    minus_di = 100 * (minus_dm.ewm(alpha=1/period, min_periods=period, adjust=False).mean() / atr_s)
    dx = 100 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, 1e-9)
    val = dx.ewm(alpha=1/period, min_periods=period, adjust=False).mean().iloc[-1]
    return round(float(val), 2) if not pd.isna(val) else 0.0

def contract_value(sym, price):
    if "XAU" in sym:
        return 100.0
    if "BTC" in sym:
        return 1.0
    if sym == "USDJPY":
        return 100000.0 / price if price else 1000.0
    return 100000.0

def analyse(df):
    if df is None or df.empty or len(df) < 30:
        return {"trend":"neutral","zones":{"pd":"neutral","high":0,"low":0},"sweeps":[],"fvg":0,
                "atr":0.0,"adx":0.0,"swing_high":0.0,"swing_low":0.0}
    sw = swings(df)
    highs = [s for s in sw if s[2] == "high"]
    lows  = [s for s in sw if s[2] == "low"]
    c = float(df["close"].iloc[-1])
    trend = "bullish" if highs and c > highs[-1][1] else ("bearish" if lows and c < lows[-1][1] else "neutral")
    hi, lo = float(df["high"].tail(50).max()), float(df["low"].tail(50).min())
    pd_ = "premium" if hi > lo and (c - lo) / (hi - lo) > 0.5 else "discount"
    sweeps = []
    hh, ll, cc = df["high"].values, df["low"].values, df["close"].values
    if highs and any(hh[i] > highs[-1][1] and cc[i] < highs[-1][1] for i in range(max(0, len(df) - 3), len(df))):
        sweeps.append("sell_sweep")
    if lows and any(ll[i] < lows[-1][1] and cc[i] > lows[-1][1] for i in range(max(0, len(df) - 3), len(df))):
        sweeps.append("buy_sweep")
    fvg = sum(1 for i in range(1, len(df) - 1) if hh[i - 1] < ll[i + 1] or ll[i - 1] > hh[i + 1])
    return {"trend": trend, "zones": {"pd": pd_, "high": hi, "low": lo}, "sweeps": sweeps, "fvg": fvg,
            "atr": atr(df), "adx": adx(df), "swing_high": highs[-1][1] if highs else hi, "swing_low": lows[-1][1] if lows else lo}

def build_ctx(symbol, force=False):
    return {tf: analyse(ohlc(symbol, tf, force=force)) for tf in ["1w","1d","4h","1h","15m","5m"]}

def range_info_from_ctx(ctx):
    adx_1h = float(ctx.get("1h", {}).get("adx", 0.0))
    adx_15m = float(ctx.get("15m", {}).get("adx", 0.0))
    enabled = bool(STATE.get("range_filter_enabled", True))
    threshold = float(STATE.get("adx_threshold", 20.0))
    is_ranging = adx_1h < threshold
    return {"enabled": enabled, "threshold": threshold, "adx_1h": adx_1h, "adx_15m": adx_15m,
            "is_ranging": is_ranging, "blocked": enabled and is_ranging}

def score(ctx):
    pts, reasons = 0, []
    trends = [ctx[tf]["trend"] for tf in ("1w","1d","4h","1h") if ctx[tf]["trend"] != "neutral"]
    if len(trends) >= 2 and len(set(trends)) == 1:
        pts += 2; reasons.append(f"HTF trend: {trends[0]}")
    if any(ctx[tf]["sweeps"] for tf in ("4h","1h")):
        pts += 1; reasons.append("Liquidity sweep")
    if ctx["1h"]["zones"]["pd"] in ("premium","discount"):
        pts += 1; reasons.append(f"1h zone: {ctx['1h']['zones']['pd']}")
    if ctx["15m"]["fvg"] > 0:
        pts += 1; reasons.append("15m FVG")
    if ctx["5m"]["trend"] in ("bullish","bearish"):
        pts += 1; reasons.append(f"5m trend: {ctx['5m']['trend']}")
    bull_votes = sum(1 for tf in ctx if ctx[tf]["trend"] == "bullish")
    bear_votes = sum(1 for tf in ctx if ctx[tf]["trend"] == "bearish")
    if pts >= 5 and bull_votes > bear_votes:
        bias = "STRONG BULLISH"
    elif pts >= 5 and bear_votes > bull_votes:
        bias = "STRONG BEARISH"
    elif pts >= 4 and bull_votes >= bear_votes:
        bias = "BULLISH"
    elif pts >= 4 and bear_votes > bull_votes:
        bias = "BEARISH"
    elif bull_votes >= 3:
        bias = "WEAK BULLISH (WAIT)"
    elif bear_votes >= 3:
        bias = "WEAK BEARISH (WAIT)"
    else:
        bias = "NEUTRAL / RANGING"
    confidence = int(min(95, max(15, pts * 15 + abs(bull_votes - bear_votes) * 5)))
    direction = "bullish" if bull_votes >= bear_votes else "bearish"
    prediction = f"Bias: {bias}. Watching for {direction} continuation confirmation on 5m/15m."
    if pts >= 4:
        prediction = f"{bias}: setup valid ({pts}/6). Execute {direction.upper()} if price holds structure."
    rf = range_info_from_ctx(ctx)
    raw_tradeable = pts >= 4
    tradeable = raw_tradeable and not rf["blocked"]
    if rf["blocked"]:
        bias = "RANGING / CHOP (Filtered)"
        prediction = f"Range filter active: ADX(1h) {rf['adx_1h']:.2f} < {rf['threshold']:.1f}."
        reasons.append(f"Range filter: ADX(1h) {rf['adx_1h']:.2f} < {rf['threshold']:.1f}")
    return {"score": pts, "reasons": reasons, "tradeable": tradeable, "raw_tradeable": raw_tradeable,
            "threshold": 4, "bias": bias, "confidence": confidence, "prediction": prediction,
            "direction": direction, "range_blocked": rf["blocked"], "adx_1h": rf["adx_1h"], "adx_15m": rf["adx_15m"]}

def latest(symbol, force=False):
    df = ohlc(symbol, "5m", 2, force=force)
    return float(df["close"].iloc[-1]) if not df.empty else None

def compute_trade_plan(symbol, side, ctx=None, price=None, df15=None, force=False):
    if ctx is None:
        ctx = build_ctx(symbol, force=force)
    if price is None:
        price = latest(symbol, force=force)
    if price is None:
        return None
    if df15 is None:
        df15 = ohlc(symbol, "15m", 100, force=force)
    atr15 = atr(df15) if not df15.empty else price * 0.002
    if atr15 <= 0:
        atr15 = price * 0.002
    sw_hi = ctx["15m"].get("swing_high") or price + atr15
    sw_lo = ctx["15m"].get("swing_low") or price - atr15
    rr = 2.0
    if side == "long":
        struct_sl = min(sw_lo, price - 1.2 * atr15)
        sl = min(price - 0.5 * atr15, struct_sl)
        risk_dist = max(price - sl, atr15 * 0.5)
        sl = price - risk_dist
        tp = price + risk_dist * rr
    else:
        struct_sl = max(sw_hi, price + 1.2 * atr15)
        sl = max(price + 0.5 * atr15, struct_sl)
        risk_dist = max(sl - price, atr15 * 0.5)
        sl = price + risk_dist
        tp = price - risk_dist * rr
    risk_pct = STATE.get("risk_pct", 1.0)
    risk_usd = STATE["equity"] * (risk_pct / 100.0)
    val_per_unit = contract_value(symbol, price)
    sl_dist = abs(price - sl)
    raw_lot = risk_usd / (sl_dist * val_per_unit) if sl_dist > 0 else 0.01
    lot = math.floor(max(0.01, min(raw_lot, 5.0)) * 100) / 100.0
    lot = max(0.01, round(lot, 2))
    actual_risk = round(sl_dist * val_per_unit * lot, 2)
    return {"symbol": symbol, "side": side, "entry": round(price, 5), "sl": round(sl, 5), "tp": round(tp, 5),
            "rr": rr, "lot": lot, "risk_usd": actual_risk, "risk_pct": risk_pct, "atr": round(atr15, 5)}

def calc_pnl(pos, exit_price):
    d = 1 if pos["side"] == "long" else -1
    mult = contract_value(pos["symbol"], pos["entry"])
    return round((exit_price - pos["entry"]) * d * pos["lot"] * mult, 2)

def unrealized_pnl(force=False):
    with LOCK:
        positions = list(STATE["positions"])
    total = 0.0
    for p in positions:
        px = latest(p["symbol"], force=force)
        if px is None:
            px = float(p["entry"])
        total += calc_pnl(p, px)
    return round(total, 2)

def compute_risk_status(floating_pnl=None):
    check_daily_reset()
    if floating_pnl is None:
        floating_pnl = unrealized_pnl()
    floating_pnl = round(float(floating_pnl), 2)
    total_day = round(STATE["daily_pnl"] + floating_pnl, 2)
    limit = abs(STATE["day_start_equity"] * (STATE["max_daily_loss_pct"] / 100.0))
    halted = total_day <= -limit and limit > 0
    return {"halted": halted, "daily_pnl": round(STATE["daily_pnl"], 2), "floating_pnl": floating_pnl,
            "total_day_pnl": total_day, "daily_loss_limit": round(limit, 2),
            "risk_per_trade_usd": round(STATE["equity"] * (STATE["risk_pct"] / 100.0), 2),
            "open_count": len(STATE["positions"]), "max_positions": STATE["max_positions"]}

def risk_status(force=False, floating_pnl=None):
    if floating_pnl is None:
        floating_pnl = unrealized_pnl(force=force)
    return compute_risk_status(floating_pnl)

def cooldown_remaining(sym):
    cm = COOLDOWN_BTC_MIN if "BTC" in sym else COOLDOWN_MIN
    with LOCK:
        closed = list(STATE.get("closed", []))
    now = datetime.utcnow()
    for c in reversed(closed):
        if c.get("symbol") == sym:
            ct = c.get("close_time")
            if ct:
                try:
                    t = datetime.fromisoformat(ct)
                    elapsed = (now - t).total_seconds() / 60.0
                    if elapsed < cm:
                        return round(cm - elapsed, 1)
                except Exception:
                    pass
            break
    return 0

def correlated_block(symbol, side):
    if symbol not in ("EURUSD", "GBPUSD"):
        return False
    with LOCK:
        for p in STATE["positions"]:
            if p["symbol"] in ("EURUSD","GBPUSD") and p["symbol"] != symbol and p["side"] == side:
                return True
    return False

def open_paper_trade(symbol, side, lot=None, reason="manual", plan=None):
    rs = risk_status(force=False)
    if rs["halted"]:
        return {"error": f"Trading halted: daily loss limit reached (Total day ${rs['total_day_pnl']:.2f}, limit ${rs['daily_loss_limit']:.2f})"}
    with LOCK:
        if any(p["symbol"] == symbol for p in STATE["positions"]):
            return {"error": f"Already have an open {symbol} position"}
        if len(STATE["positions"]) >= STATE["max_positions"]:
            return {"error": f"Max open positions ({STATE['max_positions']}) reached"}
    if correlated_block(symbol, side):
        return {"error": f"Blocked: {symbol} {side} correlates with existing open trade"}
    ctx = build_ctx(symbol, force=True)
    if plan is None:
        plan = compute_trade_plan(symbol, side, ctx=ctx, force=True)
    if not plan:
        return {"error": "No price available"}
    if lot is not None and lot > 0:
        plan["lot"] = round(lot, 2)
        val_per_unit = contract_value(symbol, plan["entry"])
        plan["risk_usd"] = round(abs(plan["entry"] - plan["sl"]) * val_per_unit * plan["lot"], 2)
    pos = {"id": str(uuid.uuid4())[:8], "symbol": symbol, "side": side, "lot": plan["lot"],
           "entry": plan["entry"], "sl": plan["sl"], "tp": plan["tp"], "rr": plan["rr"],
           "risk_usd": plan["risk_usd"], "pnl": None, "time": datetime.utcnow().isoformat(), "reason": reason}
    with LOCK:
        if any(p["symbol"] == symbol for p in STATE["positions"]):
            return {"error": f"Already have an open {symbol} position"}
        if len(STATE["positions"]) >= STATE["max_positions"]:
            return {"error": f"Max open positions ({STATE['max_positions']}) reached"}
        STATE["positions"].append(pos)
        STATE["signals"].append({"time": pos["time"], "symbol": symbol, "side": side, "score": 0, "reasons": [reason]})
        _save_state_unlocked()
    send_alert(f"Opened {side.upper()} {symbol} | Lot {pos['lot']} | Entry {pos['entry']} | SL {pos['sl']} | TP {pos['tp']} | Risk ${pos['risk_usd']}")
    return pos

def close_paper_trade_at(pid, exit_price, force=False):
    with LOCK:
        pos = next((p for p in STATE["positions"] if p["id"] == pid), None)
    if not pos:
        return None
    pnl = calc_pnl(pos, exit_price)
    with LOCK:
        if pos not in STATE["positions"]:
            return None
        pos["pnl"] = pnl
        pos["exit"] = exit_price
        pos["close_time"] = datetime.utcnow().isoformat()
        STATE["equity"] = round(STATE["equity"] + pnl, 2)
        STATE["daily_pnl"] = round(STATE["daily_pnl"] + pnl, 2)
        STATE["positions"].remove(pos)
        STATE["closed"].append(pos)
        _save_state_unlocked()
    send_alert(f"Closed {pos['symbol']} {pos['side']} @ {exit_price:.2f} | PnL: ${pnl:.2f}")
    return pos

def close_paper_trade(pid, force=False):
    with LOCK:
        pos = next((p for p in STATE["positions"] if p["id"] == pid), None)
    if not pos:
        return None
    px = latest(pos["symbol"], force=force) or pos["entry"]
    return close_paper_trade_at(pid, px, force=force)

def manage_open_positions():
    with LOCK:
        open_list = list(STATE["positions"])
    for pos in open_list:
        df = ohlc(pos["symbol"], "5m", 200, force=False)
        if df is None or df.empty:
            continue
        try:
            opened_at = pd.to_datetime(pos["time"])
            recent = df[df.index >= opened_at]
        except Exception:
            recent = df.tail(3)
        if recent.empty:
            recent = df.tail(2)
        hit = None
        if pos["side"] == "long":
            if recent["low"].min() <= pos["sl"]:
                hit = pos["sl"]
            elif recent["high"].max() >= pos["tp"]:
                hit = pos["tp"]
        else:
            if recent["high"].max() >= pos["sl"]:
                hit = pos["sl"]
            elif recent["low"].min() <= pos["tp"]:
                hit = pos["tp"]
        if hit is not None:
            close_paper_trade_at(pos["id"], hit)

def run_auto_scan():
    opened = []
    ranging_skipped = 0
    cooldown_skipped = 0
    zone_skipped = 0
    checked = 0
    symbols_to_scan = [s for s in STATE.get("scanner_symbols", SYMBOLS) if s in SYMBOLS]
    rs = risk_status(force=False)
    if rs["halted"]:
        return [], f"Halted: daily loss limit reached (${rs['total_day_pnl']:.2f}/${rs['daily_loss_limit']:.2f})"
    if rs["open_count"] >= rs["max_positions"]:
        return [], f"Max positions reached ({rs['open_count']}/{rs['max_positions']})"
    for sym in symbols_to_scan:
        try:
            with LOCK:
                if any(p["symbol"] == sym for p in STATE["positions"]):
                    continue
                if len(STATE["positions"]) >= STATE["max_positions"]:
                    break
            checked += 1
            ctx = build_ctx(sym, force=False)
            sig = score(ctx)
            if sig["score"] >= 4:
                send_signal_alert(sym, f"📊 SIGNAL: {sym} | Score {sig['score']}/6 | Bias: {sig['bias']} | ADX1h: {sig['adx_1h']} | {'RANGE FILTER' if sig['range_blocked'] else 'TRADEABLE'}")
            if sig.get("range_blocked"):
                ranging_skipped += 1
                continue
            if not sig["tradeable"]:
                continue
            cd = cooldown_remaining(sym)
            if cd > 0:
                cooldown_skipped += 1
                continue
            trend = ctx["5m"]["trend"]
            if trend not in ("bullish", "bearish"):
                continue
            side = "long" if trend == "bullish" else "short"
            zone_1h = ctx.get("1h", {}).get("zones", {}).get("pd", "neutral")
            if side == "long" and zone_1h == "premium":
                zone_skipped += 1
                continue
            if side == "short" and zone_1h == "discount":
                zone_skipped += 1
                continue
            if correlated_block(sym, side):
                zone_skipped += 1
                continue
            plan = compute_trade_plan(sym, side, ctx=ctx, force=False)
            if not plan:
                continue
            res = open_paper_trade(sym, side, reason=f"Auto {sig['score']}/6: {sig['bias']} | " + "; ".join(sig["reasons"]), plan=plan)
            if isinstance(res, dict) and res.get("id"):
                opened.append(f"{sym} {side}")
            time.sleep(0.5)
        except Exception as e:
            print("scan sym err:", sym, e)
    if opened:
        summary = "Opened: " + ", ".join(opened)
    elif ranging_skipped:
        summary = f"Scanned {checked}; {ranging_skipped} range-filtered, {cooldown_skipped} cooldown, {zone_skipped} zone/correlation skipped"
    else:
        summary = f"Scanned {checked}; no 4/6 setup ({cooldown_skipped} cooldown, {zone_skipped} zone/correlation skipped)"
    return opened, summary

async def scan():
    await asyncio.sleep(8)
    while True:
        try:
            manage_open_positions()
            if STATE.get("scanner_enabled", True):
                _, summary = run_auto_scan()
                with LOCK:
                    STATE["last_scan_time"] = datetime.utcnow().isoformat()
                    STATE["last_scan_summary"] = summary
                    _save_state_unlocked()
            else:
                with LOCK:
                    STATE["last_scan_summary"] = "Scanner OFF (SL/TP monitoring active)"
                    _save_state_unlocked()
        except Exception as e:
            print("scan err:", e)
        interval = max(30, min(int(STATE.get("scan_interval_sec", 120)), 3600))
        waited = 0
        while waited < interval:
            if SCAN_WAKE.is_set():
                SCAN_WAKE.clear()
                break
            await asyncio.sleep(1)
            waited += 1

@app.on_event("startup")
async def startup():
    asyncio.create_task(scan())
    send_alert(f"🤖 Cloud SMC Bot Started | Equity: ${STATE['equity']:.2f} | MaxPos: {STATE['max_positions']} | DailyLossCap: {STATE['max_daily_loss_pct']}%")

class OrderReq(BaseModel):
    symbol: str
    side: str
    lot: float | None = None
    reason: str = "manual"

class RiskReq(BaseModel):
    funded_amount: float | None = None
    risk_pct: float | None = None
    max_daily_loss_pct: float | None = None
    max_positions: int | None = None

class ScannerReq(BaseModel):
    enabled: bool | None = None
    interval_sec: int | None = None
    symbols: list[str] | None = None
    range_filter_enabled: bool | None = None
    adx_threshold: float | None = None
    scan_now: bool = False

class PlanReq(BaseModel):
    symbol: str
    side: str

@app.get("/api/config")
def cfg():
    return {"symbols": SYMBOLS, "mode": "paper", "threshold": 4, "state": {
        "equity": STATE["equity"], "funded_amount": STATE["funded_amount"], "risk_pct": STATE["risk_pct"],
        "max_daily_loss_pct": STATE["max_daily_loss_pct"], "max_positions": STATE["max_positions"],
        "scanner_enabled": STATE["scanner_enabled"], "scan_interval_sec": STATE["scan_interval_sec"],
        "scanner_symbols": STATE["scanner_symbols"], "range_filter_enabled": STATE["range_filter_enabled"],
        "adx_threshold": STATE["adx_threshold"], "last_scan_time": STATE["last_scan_time"],
        "last_scan_summary": STATE["last_scan_summary"], "risk": compute_risk_status(0.0)}}

@app.post("/api/risk")
def update_risk(req: RiskReq):
    with LOCK:
        if req.funded_amount is not None and req.funded_amount > 0:
            STATE["funded_amount"] = round(req.funded_amount, 2)
            STATE["equity"] = round(req.funded_amount, 2)
            STATE["day_start_equity"] = round(req.funded_amount, 2)
            STATE["daily_pnl"] = 0.0
            STATE["day_date"] = today_str()
            STATE["positions"] = []
            STATE["closed"] = []
            STATE["signals"] = []
        if req.risk_pct is not None:
            STATE["risk_pct"] = max(0.1, min(req.risk_pct, 10.0))
        if req.max_daily_loss_pct is not None:
            STATE["max_daily_loss_pct"] = max(0.5, min(req.max_daily_loss_pct, 20.0))
        if req.max_positions is not None:
            STATE["max_positions"] = max(1, min(int(req.max_positions), 2))
        _save_state_unlocked()
    return {"ok": True, "state": STATE, "risk": compute_risk_status(0.0)}

@app.post("/api/scanner")
def update_scanner(req: ScannerReq):
    with LOCK:
        if req.enabled is not None:
            STATE["scanner_enabled"] = bool(req.enabled)
        if req.interval_sec is not None:
            STATE["scan_interval_sec"] = max(30, min(int(req.interval_sec), 3600))
        if req.symbols is not None:
            picked = [s for s in req.symbols if s in SYMBOLS]
            STATE["scanner_symbols"] = picked if picked else list(SYMBOLS)
        if req.range_filter_enabled is not None:
            STATE["range_filter_enabled"] = bool(req.range_filter_enabled)
        if req.adx_threshold is not None:
            STATE["adx_threshold"] = max(5.0, min(float(req.adx_threshold), 50.0))
        _save_state_unlocked()
    if req.scan_now:
        SCAN_WAKE.set()
    return {"ok": True, "scanner_enabled": STATE["scanner_enabled"], "scan_interval_sec": STATE["scan_interval_sec"],
            "scanner_symbols": STATE["scanner_symbols"], "range_filter_enabled": STATE["range_filter_enabled"],
            "adx_threshold": STATE["adx_threshold"], "last_scan_time": STATE["last_scan_time"], "last_scan_summary": STATE["last_scan_summary"]}

@app.post("/api/scanner/trigger")
def trigger_scan():
    SCAN_WAKE.set()
    return {"ok": True, "message": "Scan triggered"}

@app.post("/api/plan")
def get_plan(req: PlanReq):
    side = req.side.lower()
    if side not in ("long", "short"):
        return {"error": "side must be long or short"}
    plan = compute_trade_plan(req.symbol, side, force=True)
    if not plan:
        return {"error": "no price available"}
    return plan

@app.get("/api/ohlc/{symbol}/{tf}")
def get_ohlc(symbol: str, tf: str, force: int = 0):
    df = ohlc(symbol, tf, force=bool(force))
    if df is None or df.empty:
        return {"time":[],"open":[],"high":[],"low":[],"close":[],"market_open":is_market_open(symbol),"last_time":"no data"}
    last_t = df.index[-1].strftime("%Y-%m-%d %H:%M UTC")
    return {"time": [int(t.timestamp()) for t in df.index], "open": df["open"].round(5).tolist(),
            "high": df["high"].round(5).tolist(), "low": df["low"].round(5).tolist(),
            "close": df["close"].round(5).tolist(), "market_open": is_market_open(symbol), "last_time": last_t}

@app.get("/api/analysis/{symbol}")
def get_analysis(symbol: str, force: int = 0):
    f = bool(force)
    ctx = build_ctx(symbol, force=f)
    sig = score(ctx)
    rf = range_info_from_ctx(ctx)
    px = latest(symbol, force=f)
    df15 = ohlc(symbol, "15m", 100, force=f)
    plan_long = compute_trade_plan(symbol, "long", ctx=ctx, price=px, df15=df15, force=f)
    plan_short = compute_trade_plan(symbol, "short", ctx=ctx, price=px, df15=df15, force=f)
    return {"symbol": symbol, "signal": sig, "range_info": rf, "plan_long": plan_long, "plan_short": plan_short,
            "risk": compute_risk_status(0.0), "context": {tf: {"trend":ctx[tf]["trend"],"zones":ctx[tf]["zones"],"sweeps":ctx[tf]["sweeps"],"adx":ctx[tf]["adx"]} for tf in ctx}}

@app.get("/api/positions")
def get_pos(force: int = 0):
    manage_open_positions()
    f = bool(force)
    with LOCK:
        snap = json.loads(json.dumps(STATE, default=str))
    live_positions = []
    total_unreal = 0.0
    for p in snap.get("positions", []):
        px = latest(p["symbol"], force=f)
        if px is None:
            px = float(p["entry"])
        upnl = calc_pnl(p, px)
        p["current_price"] = round(float(px), 5)
        p["unrealized_pnl"] = upnl
        total_unreal += upnl
        live_positions.append(p)
    snap["positions"] = live_positions
    snap["total_unrealized_pnl"] = round(total_unreal, 2)
    snap["risk"] = compute_risk_status(round(total_unreal, 2))
    return snap

@app.post("/api/orders")
def place_order(req: OrderReq):
    side = req.side.lower()
    if side not in ("long", "short"):
        return {"error": "side must be long or short"}
    return open_paper_trade(req.symbol, side, lot=req.lot, reason=req.reason)

@app.api_route("/api/close/{pid}", methods=["GET", "POST"])
def close_pos(pid: str):
    pos = close_paper_trade(pid, force=True)
    if not pos:
        return {"ok": False}
    return {"ok": True, "pnl": pos["pnl"]}

@app.post("/api/close_all")
def close_all():
    with LOCK:
        ids = [p["id"] for p in STATE["positions"]]
    closed_results = []
    for pid in ids:
        res = close_paper_trade(pid, force=False)
        if res:
            closed_results.append(res)
    total_pnl = round(sum(r.get("pnl", 0) for r in closed_results), 2)
    return {"ok": True, "closed": len(closed_results), "pnl": total_pnl, "risk": compute_risk_status(0.0)}

@app.get("/api/alert/test")
@app.get("/api/telegram/test")
def tg_test():
    ok = send_alert("Test alert from Cloud SMC Bot ✅")
    return {"ok": ok, "configured": bool(TMB_API_KEY and TMB_RECIPIENT)}

@app.get("/")
def root():
    return FileResponse(Path(__file__).parent / "index.html") 
