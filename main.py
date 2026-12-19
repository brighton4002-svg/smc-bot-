import asyncio, json, threading, uuid, os
from datetime import datetime
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
import requests
import pandas as pd

app = FastAPI()

TWELVE_KEY = "b98682f75e38401883a4e92d98d1f192"

TWELVE_SYMBOL = {
    "XAUUSD": "XAU/USD",
    "BTCUSD": "BTC/USD",
    "EURUSD": "EUR/USD",
    "GBPUSD": "GBP/USD",
    "USDJPY": "USD/JPY",
}
TWELVE_TF = {"5m": "5min", "15m": "15min", "1h": "1h", "1d": "1day", "1w": "1week"}

def ohlc(symbol, tf, limit=300):
    sym = TWELVE_SYMBOL.get(symbol, symbol)
    interval = TWELVE_TF.get(tf, tf)
    try:
        r = requests.get(
            "https://api.twelvedata.com/time_series",
            params={
                "symbol": sym,
                "interval": interval,
                "outputsize": limit,
                "apikey": TWELVE_KEY,
                "format": "JSON",
            },
            timeout=15,
        )
        data = r.json()
        if "values" not in data:
            return pd.DataFrame()
        df = pd.DataFrame(data["values"])
        df["datetime"] = pd.to_datetime(df["datetime"])
        df = df.set_index("datetime").sort_index()
        for col in ("open", "high", "low", "close"):
            df[col] = pd.to_numeric(df[col], errors="coerce")
        df["volume"] = pd.to_numeric(df.get("volume", 0), errors="coerce").fillna(0)
        return df[["open", "high", "low", "close", "volume"]].dropna().tail(limit)
    except Exception:
        return pd.DataFrame()

def df_4h(symbol):
    df = ohlc(symbol, "1h", limit=1000)
    if df.empty:
        return df
    return df.resample("4h").agg(
        {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
    ).dropna()

def swings(df, w=2):
    h, l = df["high"].values, df["low"].values
    out = []
    for i in range(w, len(df) - w):
        if h[i] == max(h[i - w : i + w + 1]):
            out.append((i, float(h[i]), "high"))
        if l[i] == min(l[i - w : i + w + 1]):
            out.append((i, float(l[i]), "low"))
    return out

def analyse(df):
    if df is None or df.empty or len(df) < 30:
        return {"trend": "neutral", "zones": {"pd": "neutral", "high": 0, "low": 0}, "sweeps": [], "fvg": 0}
    sw = swings(df)
    highs = [s for s in sw if s[2] == "high"]
    lows = [s for s in sw if s[2] == "low"]
    c = float(df["close"].iloc[-1])
    trend = "neutral"
    if highs and c > highs[-1][1]:
        trend = "bullish"
    elif lows and c < lows[-1][1]:
        trend = "bearish"
    hi = float(df["high"].tail(50).max())
    lo = float(df["low"].tail(50).min())
    pd_ = "premium" if hi > lo and (c - lo) / (hi - lo) > 0.5 else "discount"
    sweeps = []
    hh, ll, cc = df["high"].values, df["low"].values, df["close"].values
    if highs:
        lh = highs[-1][1]
        for i in range(max(0, len(df) - 3), len(df)):
            if hh[i] > lh and cc[i] < lh:
                sweeps.append("sell_sweep")
    if lows:
        lw = lows[-1][1]
        for i in range(max(0, len(df) - 3), len(df)):
            if ll[i] < lw and cc[i] > lw:
                sweeps.append("buy_sweep")
    fvg = 0
    for i in range(1, len(df) - 1):
        if hh[i - 1] < ll[i + 1] or ll[i - 1] > hh[i + 1]:
            fvg += 1
    return {"trend": trend, "zones": {"pd": pd_, "high": hi, "low": lo}, "sweeps": sweeps, "fvg": fvg}

def build_ctx(symbol):
    ctx = {}
    for tf in ["1w", "1d", "4h", "1h", "15m", "5m"]:
        df = df_4h(symbol) if tf == "4h" else ohlc(symbol, tf)
        ctx[tf] = analyse(df)
    return ctx

def score(ctx):
    pts = 0
    reasons = []
    trends = [ctx[tf]["trend"] for tf in ("1w", "1d", "4h", "1h") if ctx[tf]["trend"] != "neutral"]
    if len(trends) >= 2 and len(set(trends)) == 1:
        pts += 2
        reasons.append(f"HTF trend: {trends[0]}")
    if any(ctx[tf]["sweeps"] for tf in ("4h", "1h")):
        pts += 1
        reasons.append("Liquidity sweep")
    if ctx["1h"]["zones"].get("pd") in ("premium", "discount"):
        pts += 1
        reasons.append(f"1h zone: {ctx['1h']['zones']['pd']}")
    if ctx["15m"]["fvg"] > 0:
        pts += 1
        reasons.append("15m FVG")
    if ctx["5m"]["trend"] in ("bullish", "bearish"):
        pts += 1
        reasons.append(f"5m trend: {ctx['5m']['trend']}")
    return {"score": pts, "reasons": reasons, "tradeable": pts >= 5}

STATE = {"equity": 10000, "positions": [], "closed": [], "signals": []}
LOCK = threading.Lock()

def latest(symbol):
    df = ohlc(symbol, "5m", limit=2)
    return float(df["close"].iloc[-1]) if not df.empty else None

def calc_pnl(pos, exit):
    d = 1 if pos["side"] == "long" else -1
    mult = 100 if "XAU" in pos["symbol"] else (1 if "BTC" in pos["symbol"] else 100000)
    return round((exit - pos["entry"]) * d * pos["lot"] * mult, 2)

async def scan():
    while True:
        for sym in TWELVE_SYMBOL:
            try:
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
                price = latest(sym)
                if price is None:
                    continue
                side = "long" if trend == "bullish" else "short"
                sl = price * (0.995 if side == "long" else 1.005)
                tp = price * (1.01 if side == "long" else 0.99)
                pos = {
                    "id": str(uuid.uuid4())[:8],
                    "symbol": sym,
                    "side": side,
                    "lot": 0.1,
                    "entry": price,
                    "sl": sl,
                    "tp": tp,
                    "pnl": None,
                    "time": datetime.utcnow().isoformat(),
                    "reason": "; ".join(sig["reasons"]),
                }
                with LOCK:
                    STATE["positions"].append(pos)
                    STATE["signals"].append({
                        "time": pos["time"],
                        "symbol": sym,
                        "side": side,
                        "score": sig["score"],
                        "reasons": sig["reasons"],
                    })
            except Exception as e:
                print("scan err:", e)
        await asyncio.sleep(60)

@app.on_event("startup")
async def startup():
    asyncio.create_task(scan())

@app.get("/api/config")
def cfg():
    return {"symbols": list(TWELVE_SYMBOL), "mode": "paper"}

@app.get("/api/ohlc/{symbol}/{tf}")
def get_ohlc(symbol: str, tf: str):
    df = df_4h(symbol) if tf == "4h" else ohlc(symbol, tf)
    if df is None or df.empty:
        return {"time": [], "open": [], "high": [], "low": [], "close": []}
    return {
        "time": [int(t.timestamp()) for t in df.index],
        "open": df["open"].round(5).tolist(),
        "high": df["high"].round(5).tolist(),
        "low": df["low"].round(5).tolist(),
        "close": df["close"].round(5).tolist(),
    }

@app.get("/api/analysis/{symbol}")
def get_analysis(symbol: str):
    ctx = build_ctx(symbol)
    sig = score(ctx)
    return {
        "symbol": symbol,
        "signal": sig,
        "context": {
            tf: {"trend": ctx[tf]["trend"], "zones": ctx[tf]["zones"], "sweeps": ctx[tf]["sweeps"]}
            for tf in ctx
        },
    }

@app.get("/api/positions")
def get_pos():
    with LOCK:
        return json.loads(json.dumps(STATE, default=str))

@app.get("/api/close/{pid}")
def close_pos(pid: str):
    with LOCK:
        for p in STATE["positions"]:
            if p["id"] == pid:
                px = latest(p["symbol"]) or p["entry"]
                p["pnl"] = calc_pnl(p, px)
                p["exit"] = px
                STATE["equity"] += p["pnl"]
                STATE["closed"].append(p)
                STATE["positions"].remove(p)
                return {"ok": True, "pnl": p["pnl"]}
    return {"ok": False}

HTML = """<!doctype html>
<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>SMC Bot</title>
<script src="https://unpkg.com/lightweight-charts@4.2.0/dist/lightweight-charts.standalone.production.js"></script>
<style>
*{box-sizing:border-box}body{margin:0;background:#0f172a;color:#e2e8f0;font:14px system-ui;-webkit-text-size-adjust:100%}
header{display:flex;justify-content:space-between;align-items:center;padding:10px 14px;border-bottom:1px solid #1e293b}
h1{font-size:15px;margin:0}
.badge{background:#f59e0b22;color:#f59e0b;padding:3px 8px;border-radius:4px;font-size:11px;font-weight:600}
.bar{display:flex;gap:8px;padding:10px 14px;flex-wrap:wrap}
select,button{background:#1e293b;color:#e2e8f0;border:1px solid #334155;border-radius:6px;padding:8px 10px;font-size:13px}
button.primary{background:#10b981;border-color:#10b981;color:#fff;font-weight:600}
#chart{height:55vh;min-height:300px}
.panel{padding:12px 14px;border-top:1px solid #1e293b}
.panel h2{font-size:11px;text-transform:uppercase;color:#94a3b8;letter-spacing:.06em;margin:0 0 8px}
.sig{border:1px solid #334155;border-radius:8px;padding:10px;background:#1e293b55}
.sig.yes{border-color:#10b98155;background:#10b98111}
.row{display:flex;justify-content:space-between;font-size:13px;padding:4px 0}
.tf{color:#94a3b8;text-transform:uppercase;font-size:11px}
.bull{color:#10b981}.bear{color:#ef4444}.neu{color:#64748b}
table{width:100%;border-collapse:collapse;font-size:12px}
th,td{text-align:left;padding:6px 4px;border-bottom:1px solid #1e293b}
th{color:#64748b;font-weight:500;font-size:11px}
.pos{color:#10b981}.neg{color:#ef4444}
</style></head><body>
<header><h1>SMC Bot <span style="color:#64748b;font-size:11px">Thissdax-style</span></h1><span class="badge">PAPER</span></header>
<div class="bar">
<select id="sym"></select>
<select id="tf"><option>5m</option><option>15m</option><option selected>1h</option><option>4h</option><option>1d</option></select>
<button class="primary" onclick="refresh()">Refresh</button>
<span id="equity" style="margin-left:auto;color:#94a3b8;font-size:12px"></span>
</div>
<div id="chart"></div>
<div class="panel"><h2>Signal</h2><div id="signal"></div></div>
<div class="panel"><h2>Positions</h2><div id="positions"></div></div>
<div class="panel"><h2>Recent signals</h2><div id="logs"></div></div>
<script>
let chart, series, symbol="XAUUSD", tf="1h", zones=[];
fetch('/api/config').then(r=>r.json()).then(c=>{
  const s=document.getElementById('sym');
  c.symbols.forEach(x=>{const o=document.createElement('option');o.value=o.textContent=x;s.appendChild(o)});
  s.onchange=e=>{symbol=e.target.value;refresh()};
  document.getElementById('tf').onchange=e=>{tf=e.target.value;refresh()};
  initChart(); refresh();
});
function initChart(){
  const el=document.getElementById('chart');
  chart=LightweightCharts.createChart(el,{
    layout:{background:{color:'#0f172a'},textColor:'#94a3b8'},
    grid:{vertLines:{color:'#1e293b'},horzLines:{color:'#1e293b'}},
    timeScale:{borderColor:'#334155',timeVisible:true,secondsVisible:false},
    rightPriceScale:{borderColor:'#334155'},
    width:el.clientWidth,height:el.clientHeight});
  series=chart.addCandlestickSeries({upColor:'#10b981',downColor:'#ef4444',
    borderUpColor:'#10b981',borderDownColor:'#ef4444',
    wickUpColor:'#10b981',wickDownColor:'#ef4444'});
  window.addEventListener('resize',()=>chart.applyOptions({width:el.clientWidth,height:el.clientHeight}));
}
async function refresh(){
  try{
    const [ohlc,analysis,pos]=await Promise.all([
      fetch('/api/ohlc/'+symbol+'/'+tf).then(r=>r.json()),
      fetch('/api/analysis/'+symbol).then(r=>r.json()),
      fetch('/api/positions').then(r=>r.json())]);
    if(ohlc.time.length){
      series.setData(ohlc.time.map((t,i)=>({time:t,open:ohlc.open[i],high:ohlc.high[i],low:ohlc.low[i],close:ohlc.close[i]})));
    }
    zones.forEach(z=>series.removePriceLine(z));zones=[];
    const z=(analysis.context[tf]||analysis.context['1h']).zones;
    if(z.high&&z.low){
      zones.push(series.createPriceLine({price:z.high,color:'#ef4444',lineWidth:1,lineStyle:2,axisLabelVisible:true}));
      zones.push(series.createPriceLine({price:z.low,color:'#10b981',lineWidth:1,lineStyle:2,axisLabelVisible:true}));
    }
    const s=analysis.signal;
    document.getElementById('signal').innerHTML='<div class="sig '+(s.tradeable?'yes':'')+'">'+
      '<div class="row"><b>'+analysis.symbol+'</b><span style="font-weight:700">'+s.score+'/6</span></div>'+
      '<div style="color:#94a3b8;font-size:12px;margin:4px 0">'+(s.tradeable?'✅ Tradeable':'⏳ No trade')+'</div>'+
      s.reasons.map(r=>'<div style="font-size:12px;color:#cbd5e1">• '+r+'</div>').join('')+'</div>'+
      Object.entries(analysis.context).map(([t,c])=>{
        const cl=c.trend==='bullish'?'bull':c.trend==='bearish'?'bear':'neu';
        return '<div class="row"><span class="tf">'+t+'</span><span class="'+cl+'">'+c.trend+'</span></div>';
      }).join('');
    document.getElementById('equity').textContent='Equity: $'+Number(pos.equity).toFixed(2);
    const rows=[...pos.positions,...(pos.closed||[]).slice(-8).reverse()];
    document.getElementById('positions').innerHTML=rows.length?
      '<table><tr><th>Sym</th><th>Side</th><th>Lot</th><th>Entry</th><th>PnL</th></tr>'+
      rows.map(x=>'<tr><td>'+x.symbol+'</td><td class="'+(x.side==='long'?'pos':'neg')+'">'+x.side+'</td><td>'+x.lot+'</td><td>'+Number(x.entry).toFixed(3)+'</td><td class="'+(x.pnl>0?'pos':x.pnl<0?'neg':'')+'">'+(x.pnl!=null?x.pnl.toFixed(2):'open')+'</td></tr>').join('')+'</table>'
      :'<div style="color:#64748b;font-size:12px">No positions</div>';
    const sigs=(pos.signals||[]).slice(-6).reverse();
    document.getElementById('logs').innerHTML=sigs.length?
      sigs.map(x=>'<div class="row"><span>'+x.symbol+' '+x.side+'</span><span style="color:#64748b">'+new Date(x.time).toLocaleTimeString()+'</span></div>').join('')
      :'<div style="color:#64748b;font-size:12px">No signals yet</div>';
  }catch(e){console.error(e)}
}
setInterval(refresh,20000);
</script></body></html>"""

@app.get("/", response_class=HTMLResponse)
def root():
    return HTMLsize',()=>chart.applyOptions({width:el.clientWidth,height:el.clientHeight}));
}
async function refresh(){
  try{
    const [ohlc,analysis,pos]=await Promise.all([
      fetch('/api/ohlc/'+symbol+'/'+tf).then(r=>r.json()),
      fetch('/api/analysis/'+symbol).then(r=>r.json()),
      fetch('/api/positions').then(r=>r.json())]);
    if(ohlc.time.length){
      series.setData(ohlc.time.map((t,i)=>({time:t,open:ohlc.open[i],high:ohlc.high[i],low:ohlc.low[i],close:ohlc.close[i]})));
    }
    zones.forEach(z=>series.removePriceLine(z));zones=[];
    const z=(analysis.context[tf]||analysis.context['1h']).zones;
    if(z.high&&z.low){
      zones.push(series.createPriceLine({price:z.high,color:'#ef4444',lineWidth:1,lineStyle:2,axisLabelVisible:true}));
      zones.push(series.createPriceLine({price:z.low,color:'#10b981',lineWidth:1,lineStyle:2,axisLabelVisible:true}));
    }
    const s=analysis.signal;
    document.getElementById('signal').innerHTML='<div class="sig '+(s.tradeable?'yes':'')+'">'+
      '<div class="row"><b>'+analysis.symbol+'</b><span style="font-weight:700">'+s.score+'/6</span></div>'+
      '<div style="color:#94a3b8;font-size:12px;margin:4px 0">'+(s.tradeable?'✅ Tradeable':'⏳ No trade')+'</div>'+
      s.reasons.map(r=>'<div style="font-size:12px;color:#cbd5e1">• '+r+'</div>').join('')+'</div>'+
      Object.entries(analysis.context).map(([t,c])=>{
        const cl=c.trend==='bullish'?'bull':c.trend==='bearish'?'bear':'neu';
        return '<div class="row"><span class="tf">'+t+'</span><span class="'+cl+'">'+c.trend+'</span></div>';
      }).join('');
    document.getElementById('equity').textContent='Equity: $'+Number(pos.equity).toFixed(2);
    const rows=[...pos.positions,...(pos.closed||[]).slice(-8).reverse()];
    document.getElementById('positions').innerHTML=rows.length?
      '<table><tr><th>Sym</th><th>Side</th><th>Lot</th><th>Entry</th><th>PnL</th></tr>'+
      rows.map(x=>'<tr><td>'+x.symbol+'</td><td class="'+(x.side==='long'?'pos':'neg')+'">'+x.side+'</td><td>'+x.lot+'</td><td>'+Number(x.entry).toFixed(3)+'</td><td class="'+(x.pnl>0?'pos':x.pnl<0?'neg':'')+'">'+(x.pnl!=null?x.pnl.toFixed(2):'open')+'</td></tr>').join('')+'</table>'
      :'<div style="color:#64748b;font-size:12px">No positions</div>';
    const sigs=(pos.signals||[]).slice(-6).reverse();
    document.getElementById('logs').innerHTML=sigs.length?
      sigs.map(x=>'<div class="row"><span>'+x.symbol+' '+x.side+'</span><span style="color:#64748b">'+new Date(x.time).toLocaleTimeString()+'</span></div>').join('')
      :'<div style="color:#64748b;font-size:12px">No signals yet</div>';
  }catch(e){console.error(e)}
}
setInterval(refresh,20000);
</script></body></html>"""

@app.get("/", response_class=HTMLResponse)
def root(): return HTML
