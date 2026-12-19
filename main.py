import os
os.environ["OPENBLAS_NUM_THREADS"] = "1"
os.environ["OMP_NUM_THREADS"] = "1"

import asyncio, json, threading, uuid, time
from datetime import datetime
from pathlib import Path
from fastapi import FastAPI
from fastapi.responses import FileResponse
import requests
import pandas as pd

app = FastAPI()

SYMBOLS = ["XAUUSD", "BTCUSD", "EURUSD", "GBPUSD", "USDJPY"]
YF_SYM = {"XAUUSD":"GC=F","BTCUSD":"BTC-USD","EURUSD":"EURUSD=X","GBPUSD":"GBPUSD=X","USDJPY":"USDJPY=X"}
YF_TF  = {"5m":("5m","5d"),"15m":("15m","1mo"),"1h":("60m","3mo"),"1d":("1d","2y"),"1w":("1wk","5y")}
HEAD = {"User-Agent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}

CACHE = {}
TTL = {"5m":60,"15m":120,"1h":300,"4h":900,"1d":1800,"1w":3600}

def _cache_get(k):
    v = CACHE.get(k)
    if v and time.time() - v[0] < v[1]:
        return v[2]
    return None

def _cache_set(k, df, ttl):
    CACHE[k] = (time.time(), ttl, df)

def _yahoo(sym, tf, limit):
    if tf == "4h":
        base = ohlc(sym, "1h", 1000)
        if base.empty: return base
        return base.resample("4h").agg({"open":"first","high":"max","low":"min","close":"last","volume":"sum"}).dropna().tail(limit)
    code, rng = YF_TF[tf]
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{YF_SYM[sym]}?interval={code}&range={rng}"
    r = requests.get(url, headers=HEAD, timeout=15)
    j = r.json()
    res = j.get("chart",{}).get("result")
    if not res: return pd.DataFrame()
    q = res[0]["indicators"]["quote"][0]
    ts = res[0].get("timestamp")
    if not ts: return pd.DataFrame()
    df = pd.DataFrame({
        "open": q.get("open"), "high": q.get("high"),
        "low": q.get("low"), "close": q.get("close"),
        "volume": q.get("volume") or [0]*len(ts),
    }, index=pd.to_datetime(ts, unit="s", utc=True).tz_localize(None))
    df = df.dropna(subset=["open","high","low","close"]).tail(limit)
    return df

def _binance(sym, tf, limit):
    if sym != "BTCUSD": return pd.DataFrame()
    m = {"5m":"5m","15m":"15m","1h":"1h","4h":"4h","1d":"1d","1w":"1w"}
    r = requests.get("https://api.binance.com/api/v3/klines",
        params={"symbol":"BTCUSDT","interval":m.get(tf,"1h"),"limit":limit}, timeout=15)
    arr = r.json()
    if not isinstance(arr, list) or not arr: return pd.DataFrame()
    df = pd.DataFrame(arr, columns=["t","open","high","low","close","volume","x","y","z","a","b","c"])
    df["t"] = pd.to_datetime(df["t"], unit="ms")
    for c in ("open","high","low","close","volume"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df.set_index("t")[["open","high","low","close","volume"]].dropna().tail(limit)

def ohlc(sym, tf, limit=300):
    key = (sym, tf, limit)
    c = _cache_get(key)
    if c is not None: return c
    df = pd.DataFrame()
    try: df = _yahoo(sym, tf, limit)
    except Exception: df = pd.DataFrame()
    if df.empty:
        try: df = _binance(sym, tf, limit)
        except Exception: df = pd.DataFrame()
    _cache_set(key, df, TTL.get(tf, 120))
    return df

def swings(df, w=2):
    h, l = df["high"].values, df["low"].values
    out = []
    for i in range(w, len(df)-w):
        if h[i] == max(h[i-w:i+w+1]): out.append((i, float(h[i]), "high"))
        if l[i] == min(l[i-w:i+w+1]): out.append((i, float(l[i]), "low"))
    return out

def analyse(df):
    if df is None or df.empty or len(df) < 30:
        return {"trend":"neutral","zones":{"pd":"neutral","high":0,"low":0},"sweeps":[],"fvg":0}
    sw = swings(df)
    highs = [s for s in sw if s[2]=="high"]
    lows  = [s for s in sw if s[2]=="low"]
    c = float(df["close"].iloc[-1])
    trend = "bullish" if highs and c > highs[-1][1] else ("bearish" if lows and c < lows[-1][1] else "neutral")
    hi, lo = float(df["high"].tail(50).max()), float(df["low"].tail(50).min())
    pd_ = "premium" if hi>lo and (c-lo)/(hi-lo)>0.5 else "discount"
    sweeps = []
    hh, ll, cc = df["high"].values, df["low"].values, df["close"].values
    if highs and any(hh[i]>highs[-1][1] and cc[i]<highs[-1][1] for i in range(max(0,len(df)-3), len(df))):
        sweeps.append("sell_sweep")
    if lows and any(ll[i]<lows[-1][1] and cc[i]>lows[-1][1] for i in range(max(0,len(df)-3), len(df))):
        sweeps.append("buy_sweep")
    fvg = sum(1 for i in range(1, len(df)-1) if hh[i-1]<ll[i+1] or ll[i-1]>hh[i+1])
    return {"trend":trend,"zones":{"pd":pd_,"high":hi,"low":lo},"sweeps":sweeps,"fvg":fvg}

def build_ctx(symbol):
    out = {}
    for tf in ["1w","1d","4h","1h","15m","5m"]:
        out[tf] = analyse(ohlc(symbol, tf))
    return out

def score(ctx):
    pts, reasons = 0, []
    trends = [ctx[tf]["trend"] for tf in ("1w","1d","4h","1h") if ctx[tf]["trend"]!="neutral"]
    if len(trends)>=2 and len(set(trends))==1: pts+=2; reasons.append(f"HTF trend: {trends[0]}")
    if any(ctx[tf]["sweeps"] for tf in ("4h","1h")): pts+=1; reasons.append("Liquidity sweep")
    if ctx["1h"]["zones"]["pd"] in ("premium","discount"): pts+=1; reasons.append(f"1h zone: {ctx['1h']['zones']['pd']}")
    if ctx["15m"]["fvg"]>0: pts+=1; reasons.append("15m FVG")
    if ctx["5m"]["trend"] in ("bullish","bearish"): pts+=1; reasons.append(f"5m trend: {ctx['5m']['trend']}")
    return {"score":pts,"reasons":reasons,"tradeable":pts>=5}

STATE = {"equity":10000,"positions":[],"closed":[],"signals":[]}
LOCK = threading.Lock()

def latest(symbol):
    df = ohlc(symbol,"5m",2)
    return float(df["close"].iloc[-1]) if not df.empty else None

async def scan():
    await asyncio.sleep(10)
    while True:
        for sym in SYMBOLS:
            try:
                with LOCK:
                    if any(p["symbol"]==sym for p in STATE["positions"]): continue
                ctx = build_ctx(sym)
                sig = score(ctx)
                if not sig["tradeable"]: continue
                trend = ctx["5m"]["trend"]
                if trend not in ("bullish","bearish"): continue
                price = latest(sym)
                if price is None: continue
                side = "long" if trend=="bullish" else "short"
                pos = {"id":str(uuid.uuid4())[:8],"symbol":sym,"side":side,"lot":0.1,
                       "entry":price,"sl":price*(0.995 if side=="long" else 1.005),
                       "tp":price*(1.01 if side=="long" else 0.99),"pnl":None,
                       "time":datetime.utcnow().isoformat(),"reason":"; ".join(sig["reasons"])}
                with LOCK:
                    STATE["positions"].append(pos)
                    STATE["signals"].append({"time":pos["time"],"symbol":sym,"side":side,"score":sig["score"],"reasons":sig["reasons"]})
            except Exception as e:
                print("scan err:", e)
        await asyncio.sleep(300)

@app.on_event("startup")
async def startup():
    asyncio.create_task(scan())

@app.get("/api/config")
def cfg():
    return {"symbols":SYMBOLS,"mode":"paper"}

@app.get("/api/ohlc/{symbol}/{tf}")
def get_ohlc(symbol:str, tf:str):
    df = ohlc(symbol, tf)
    if df is None or df.empty:
        return {"time":[],"open":[],"high":[],"low":[],"close":[]}
    return {"time":[int(t.timestamp()) for t in df.index],
            "open":df["open"].round(5).tolist(),
            "high":df["high"].round(5).tolist(),
            "low":df["low"].round(5).tolist(),
            "close":df["close"].round(5).tolist()}

@app.get("/api/analysis/{symbol}")
def get_analysis(symbol:str):
    ctx = build_ctx(symbol)
    sig = score(ctx)
    return {"symbol":symbol,"signal":sig,
            "context":{tf:{"trend":ctx[tf]["trend"],"zones":ctx[tf]["zones"],"sweeps":ctx[tf]["sweeps"]} for tf in ctx}}

@app.get("/api/positions")
def get_pos():
    with LOCK:
        return json.loads(json.dumps(STATE, default=str))

@app.get("/api/close/{pid}")
def close_pos(pid:str):
    with LOCK:
        for p in STATE["positions"]:
            if p["id"]==pid:
                px = latest(p["symbol"]) or p["entry"]
                p["pnl"] = round((px-p["entry"])*(1 if p["side"]=="long" else -1)*p["lot"]*(100 if "XAU" in p["symbol"] else (1 if "BTC" in p["symbol"] else 100000)),2)
                p["exit"] = px
                STATE["equity"] += p["pnl"]
                STATE["closed"].append(p)
                STATE["positions"].remove(p)
                return {"ok":True,"pnl":p["pnl"]}
    return {"ok":False}

@app.get("/")
def root():
    return FileResponse(Path(__file__).parent / "index.html")
