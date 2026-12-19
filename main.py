import os
os.environ["OPENBLAS_NUM_THREADS"] = "1"
os.environ["OMP_NUM_THREADS"] = "1"

import asyncio, json, threading, uuid, time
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

UPSTASH_URL = os.environ.get("UPSTASH_REDIS_REST_URL", "").rstrip("/")
UPSTASH_TOKEN = os.environ.get("UPSTASH_REDIS_REST_TOKEN", "")
TG_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TG_CHAT = os.environ.get("TELEGRAM_CHAT_ID", "")

STATE = {"equity": 10000, "positions": [], "closed": [], "signals": []}

def send_telegram(text):
    if not TG_TOKEN or not TG_CHAT:
        return False
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
            data={"chat_id": TG_CHAT, "text": text},
            timeout=10,
        )
        return r.ok
    except Exception:
        return False

def _load_state():
    data = None
    if UPSTASH_URL and UPSTASH_TOKEN:
        try:
            r = requests.get(
                f"{UPSTASH_URL}/get/smc_state",
                headers={"Authorization": f"Bearer {UPSTASH_TOKEN}"},
                timeout=8,
            )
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
        for k in ("equity", "positions", "closed", "signals"):
            if k in data:
                STATE[k] = data[k]

def _save_state_unlocked():
    try:
        STATE_FILE.write_text(json.dumps(STATE, default=str))
    except Exception:
        pass
    if UPSTASH_URL and UPSTASH_TOKEN:
        try:
            requests.post(
                f"{UPSTASH_URL}/set/smc_state",
                data=json.dumps(STATE, default=str),
                headers={"Authorization": f"Bearer {UPSTASH_TOKEN}"},
                timeout=8,
            )
        except Exception:
            pass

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
        "open": q.get("open"), "high": q.get("high"),
        "low": q.get("low"), "close": q.get("close"),
        "volume": q.get("volume") or [0] * len(ts),
    }, index=pd.to_datetime(ts, unit="s", utc=True).tz_localize(None))
    return df.dropna(subset=["open", "high", "low", "close"]).tail(limit)

def _binance(sym, tf, limit):
    if sym != "BTCUSD":
        return pd.DataFrame()
    m = {"5m":"5m","15m":"15m","1h":"1h","4h":"4h","1d":"1d","1w":"1w"}
    r = requests.get(
        "https://api.binance.com/api/v3/klines",
        params={"symbol":"BTCUSDT","interval":m.get(tf,"1h"),"limit":limit},
        timeout=15,
    )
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
            df = base.resample("4h").agg({
                "open":"first","high":"max","low":"min","close":"last","volume":"sum"
            }).dropna().tail(limit)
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

def analyse(df):
    if df is None or df.empty or len(df) < 30:
        return {"trend":"neutral","zones":{"pd":"neutral","high":0,"low":0},"sweeps":[],"fvg":0}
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
    return {"trend":trend,"zones":{"pd":pd_,"high":hi,"low":lo},"sweeps":sweeps,"fvg":fvg}

def build_ctx(symbol, force=False):
    out = {}
    for tf in ["1w","1d","4h","1h","15m","5m"]:
        out[tf] = analyse(ohlc(symbol, tf, force=force))
    return out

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
    return {"score":pts,"reasons":reasons,"tradeable":pts >= 4,"threshold":4}

def latest(symbol, force=True):
    df = ohlc(symbol, "5m", 2, force=force)
    return float(df["close"].iloc[-1]) if not df.empty else None

def calc_pnl(pos, exit_price):
    d = 1 if pos["side"] == "long" else -1
    mult = 100 if "XAU" in pos["symbol"] else (1 if "BTC" in pos["symbol"] else 100000)
    return round((exit_price - pos["entry"]) * d * pos["lot"] * mult, 2)

def open_paper_trade(symbol, side, lot=0.1, reason="manual"):
    price = latest(symbol, force=True)
    if price is None:
        return None
    pos = {
        "id": str(uuid.uuid4())[:8],
        "symbol": symbol, "side": side, "lot": lot,
        "entry": price,
        "sl": price * (0.995 if side == "long" else 1.005),
        "tp": price * (1.01 if side == "long" else 0.99),
        "pnl": None,
        "time": datetime.utcnow().isoformat(),
        "reason": reason,
    }
    with LOCK:
        STATE["positions"].append(pos)
        STATE["signals"].append({
            "time": pos["time"], "symbol": symbol, "side": side,
            "score": 0, "reasons": [reason],
        })
        _save_state_unlocked()
    send_telegram(f"Opened {side.upper()} {symbol} @ {price:.2f} (lot {lot}) | {reason}")
    return pos

def close_paper_trade(pid):
    with LOCK:
        pos = next((p for p in STATE["positions"] if p["id"] == pid), None)
    if not pos:
        return None
    px = latest(pos["symbol"], force=True) or pos["entry"]
    pnl = calc_pnl(pos, px)
    with LOCK:
        if pos not in STATE["positions"]:
            return None
        pos["pnl"] = pnl
        pos["exit"] = px
        pos["close_time"] = datetime.utcnow().isoformat()
        STATE["equity"] = round(STATE["equity"] + pnl, 2)
        STATE["positions"].remove(pos)
        STATE["closed"].append(pos)
        _save_state_unlocked()
    send_telegram(f"Closed {pos['symbol']} {pos['side']} @ {px:.2f} | PnL: ${pnl:.2f}")
    return pos

async def scan():
    await asyncio.sleep(10)
    while True:
        try:
            with LOCK:
                open_list = list(STATE["positions"])
            for pos in open_list:
                px = latest(pos["symbol"], force=True)
                if px is None:
                    continue
                hit = False
                if pos["side"] == "long" and (px <= pos["sl"] or px >= pos["tp"]):
                    hit = True
                if pos["side"] == "short" and (px >= pos["sl"] or px <= pos["tp"]):
                    hit = True
                if hit:
                    close_paper_trade(pos["id"])

            for sym in SYMBOLS:
                with LOCK:
                    if any(p["symbol"] == sym for p in STATE["positions"]):
                        continue
                ctx = build_ctx(sym)
                sig = score(ctx)
                if not sig["tradeable"]:
                    continue
                trend = ctx["5m"]["trend"]
                if trend not in ("bullish", "bearish"):
                    continue
                side = "long" if trend == "bullish" else "short"
                open_paper_trade(sym, side, 0.1, "; ".join(sig["reasons"]) or f"{sig['score']}/6")
        except Exception as e:
            print("scan err:", e)
        await asyncio.sleep(120)

@app.on_event("startup")
async def startup():
    asyncio.create_task(scan())

class OrderReq(BaseModel):
    symbol: str
    side: str
    lot: float = 0.1
    reason: str = "manual"

@app.get("/api/config")
def cfg():
    return {"symbols": SYMBOLS, "mode": "paper", "threshold": 4}

@app.get("/api/ohlc/{symbol}/{tf}")
def get_ohlc(symbol: str, tf: str, force: int = 0):
    df = ohlc(symbol, tf, force=bool(force))
    if df is None or df.empty:
        return {"time":[],"open":[],"high":[],"low":[],"close":[],
                "market_open":is_market_open(symbol),"last_time":"no data"}
    last_t = df.index[-1].strftime("%Y-%m-%d %H:%M UTC")
    return {
        "time": [int(t.timestamp()) for t in df.index],
        "open": df["open"].round(5).tolist(),
        "high": df["high"].round(5).tolist(),
        "low": df["low"].round(5).tolist(),
        "close": df["close"].round(5).tolist(),
        "market_open": is_market_open(symbol),
        "last_time": last_t,
    }

@app.get("/api/analysis/{symbol}")
def get_analysis(symbol: str, force: int = 0):
    ctx = build_ctx(symbol, force=bool(force))
    sig = score(ctx)
    return {
        "symbol": symbol, "signal": sig,
        "context": {tf: {"trend":ctx[tf]["trend"],"zones":ctx[tf]["zones"],"sweeps":ctx[tf]["sweeps"]} for tf in ctx},
    }

@app.get("/api/positions")
def get_pos():
    with LOCK:
        return json.loads(json.dumps(STATE, default=str))

@app.post("/api/orders")
def place_order(req: OrderReq):
    side = req.side.lower()
    if side not in ("long", "short"):
        return {"error": "side must be long or short"}
    pos = open_paper_trade(req.symbol, side, req.lot, req.reason)
    if not pos:
        return {"error": "no price available"}
    return pos

@app.api_route("/api/close/{pid}", methods=["GET", "POST"])
def close_pos(pid: str):
    pos = close_paper_trade(pid)
    if not pos:
        return {"ok": False}
    return {"ok": True, "pnl": pos["pnl"]}

@app.get("/api/telegram/test")
def tg_test():
    ok = send_telegram("Test alert from SMC Bot ✅")
    return {"ok": ok, "configured": bool(TG_TOKEN and TG_CHAT)}

@app.get("/")
def root():
    return FileResponse(Path(__file__).parent / "index.html")
