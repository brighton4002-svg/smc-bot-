import asyncio, json, threading, uuid
from datetime import datetime
from pathlib import Path
from fastapi import FastAPI
from fastapi.responses import FileResponse
import requests
import pandas as pd
import os
os.environ["OPENBLAS_NUM_THREADS"] = "1"
os.environ["OMP_NUM_THREADS"] = "1"

app = FastAPI()
TWELVE_KEY = "b98682f75e38401883a4e92d98d1f192"
TWELVE_SYMBOL = {"XAUUSD":"XAU/USD","BTCUSD":"BTC/USD","EURUSD":"EUR/USD","GBPUSD":"GBP/USD","USDJPY":"USD/JPY"}
TWELVE_TF = {"5m":"5min","15m":"15min","1h":"1h","1d":"1day","1w":"1week"}

def ohlc(symbol, tf, limit=300):
    sym = TWELVE_SYMBOL.get(symbol, symbol)
    interval = TWELVE_TF.get(tf, tf)
    try:
        r = requests.get("https://api.twelvedata.com/time_series",
            params={"symbol":sym,"interval":interval,"outputsize":limit,"apikey":TWELVE_KEY},
            timeout=15)
        data = r.json()
        if "values" not in data: return pd.DataFrame()
        df = pd.DataFrame(data["values"])
        df["datetime"] = pd.to_datetime(df["datetime"])
        df = df.set_index("datetime").sort_index()
        for c in ("open","high","low","close"):
            df[c] = pd.to_numeric(df[c], errors="coerce")
        df["volume"] = pd.to_numeric(df.get("volume",0), errors="coerce").fillna(0)
        return df[["open","high","low","close","volume"]].dropna().tail(limit)
    except Exception:
        return pd.DataFrame()

def df_4h(symbol):
    df = ohlc(symbol, "1h", 1000)
    if df.empty: return df
    return df.resample("4h").agg({"open":"first","high":"max","low":"min","close":"last","volume":"sum"}).dropna()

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
    highs = [s for s in sw if s[2]=="high"]; lows = [s for s in sw if s[2]=="low"]
    c = float(df["close"].iloc[-1])
    trend = "bullish" if highs and c > highs[-1][1] else ("bearish" if lows and c < lows[-1][1] else "neutral")
    hi, lo = float(df["high"].tail(50).max()), float(df["low"].tail(50).min())
    pd_ = "premium" if hi>lo and (c-lo)/(hi-lo)>0.5 else "discount"
    sweeps = []
    hh, ll, cc = df["high"].values, df["low"].values, df["close"].values
    if highs and any(hh[i]>highs[-1][1] and cc[i]<highs[-1][1] for i in range(len(df)-3, len(df))):
        sweeps.append("sell_sweep")
    if lows and any(ll[i]<lows[-1][1] and cc[i]>lows[-1][1] for i in range(len(df)-3, len(df))):
        sweeps.append("buy_sweep")
    fvg = sum(1 for i in range(1, len(df)-1) if hh[i-1]<ll[i+1] or ll[i-1]>hh[i+1])
    return {"trend":trend,"zones":{"pd":pd_,"high":hi,"low":lo},"sweeps":sweeps,"fvg":fvg}

def build_ctx(symbol):
    return {tf: analyse(df_4h(symbol) if tf=="4h" else ohlc(symbol, tf)) for tf in ["1w","1d","4h","1h","15m","5m"]}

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
    while True:
        for sym in TWELVE_SYMBOL:
            try:
                with LOCK:
                    if any(p["symbol"]==sym for p in STATE["positions"]): continue
                ctx = build_ctx(sym); sig = score(ctx)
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
        await asyncio.sleep(60)

@app.on_event("startup")
async def startup(): asyncio.create_task(scan())

@app.get("/api/config")
def cfg(): return {"symbols":list(TWELVE_SYMBOL),"mode":"paper"}

@app.get("/api/ohlc/{symbol}/{tf}")
def get_ohlc(symbol:str, tf:str):
    df = df_4h(symbol) if tf=="4h" else ohlc(symbol, tf)
    if df is None or df.empty: return {"time":[],"open":[],"high":[],"low":[],"close":[]}
    return {"time":[int(t.timestamp()) for t in df.index],
            "open":df["open"].round(5).tolist(),"high":df["high"].round(5).tolist(),
            "low":df["low"].round(5).tolist(),"close":df["close"].round(5).tolist()}

@app.get("/api/analysis/{symbol}")
def get_analysis(symbol:str):
    ctx = build_ctx(symbol); sig = score(ctx)
    return {"symbol":symbol,"signal":sig,
            "context":{tf:{"trend":ctx[tf]["trend"],"zones":ctx[tf]["zones"],"sweeps":ctx[tf]["sweeps"]} for tf in ctx}}

@app.get("/api/positions")
def get_pos():
    with LOCK: return json.loads(json.dumps(STATE, default=str))

@app.get("/api/close/{pid}")
def close_pos(pid:str):
    with LOCK:
        for p in STATE["positions"]:
            if p["id"]==pid:
                px = latest(p["symbol"]) or p["entry"]
                p["pnl"] = round((px-p["entry"])*(1 if p["side"]=="long" else -1)*p["lot"]*(100 if "XAU" in p["symbol"] else (1 if "BTC" in p["symbol"] else 100000)),2)
                p["exit"] = px; STATE["equity"] += p["pnl"]
                STATE["closed"].append(p); STATE["positions"].remove(p)
                return {"ok":True,"pnl":p["pnl"]}
    return {"ok":False}

@app.get("/")
def root(): return FileResponse(Path(__file__).parent / "index.html")
