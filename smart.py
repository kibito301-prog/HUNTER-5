"""
Etapa 2: confluencia "smart money" + volumen sobre datos REALES de Binance Futures.

Qué se ha portado de tus scripts de TradingView (y qué no):
  VOB+Fib   -> estructura (BOS por pivotes), FVG sin mitigar, Order Block de la ruptura, EMA21/55,
               Delta/CVD (aquí con el volumen taker REAL del kline, no estimado por la posición del cierre),
               zona premium/descuento (como filtro anti-persecución), "caída brutal" -> SHORT.
  Cripto QM -> volumen relativo a la MISMA HORA de días anteriores, liquidez 24h, tope de variación
               semanal, VWAP, stop estructural, y Parabolic Short (subida 5d >= PS_MIN_GAIN).
  No portado: Fibonacci y cajas (solo visuales), Short Volume Stamper (datos FINRA de acciones, no cripto).

analyze() es una función pura (listas de klines -> resultado) para poder probarla sin red.
"""
import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import List

import httpx

import config

log = logging.getLogger("smart")


@dataclass
class Ctx:
    ok: bool = True
    veto: str = ""
    score: int = 0
    notes: List[str] = field(default_factory=list)
    atr: float = 0.0
    struct_pct: float = 0.0      # distancia (fracción) del precio al stop estructural
    liq24: float = 0.0
    rvol5: float = 0.0
    rvolh: float = 0.0

    def summary(self) -> str:
        return f"score {self.score} [{', '.join(self.notes) or '—'}]"


def _ema(vals, n):
    k = 2.0 / (n + 1)
    e = vals[0]
    out = [e]
    for v in vals[1:]:
        e = v * k + e * (1 - k)
        out.append(e)
    return out


def analyze(r5, r1h, direction: str, now_ms: int = None) -> Ctx:
    """r5 / r1h = klines de Binance (la última fila es la vela en formación)."""
    ctx = Ctx()
    if len(r5) < 80 or len(r1h) < 60:
        ctx.ok, ctx.veto = False, "datos insuficientes"
        return ctx
    long = direction == "LONG"
    now_ms = now_ms or int(time.time() * 1000)

    o = [float(r[1]) for r in r5]
    h = [float(r[2]) for r in r5]
    l = [float(r[3]) for r in r5]
    c = [float(r[4]) for r in r5]
    qv = [float(r[7]) for r in r5]
    tb = [float(r[10]) for r in r5]          # taker buy quote volume
    n = len(c) - 1                           # índice de la vela en formación; cerradas = 0..n-1
    price = c[n]

    trs = [max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1])) for i in range(1, n)]
    atr = sum(trs[-14:]) / 14
    if atr <= 0 or price <= 0:
        ctx.ok, ctx.veto = False, "ATR inválido"
        return ctx
    ctx.atr = atr

    c1h = [float(r[4]) for r in r1h]
    # ---------- vetos duros ----------
    ctx.liq24 = sum(float(r[7]) for r in r1h[-25:-1])
    if ctx.liq24 < config.MIN_24H_QUOTE:
        ctx.veto = f"liquidez 24h {ctx.liq24 / 1e6:.1f}M < {config.MIN_24H_QUOTE / 1e6:.0f}M"
        return ctx
    if len(c1h) >= 170:
        wk = c1h[-1] / c1h[-169] - 1
        if (long and wk > config.WEEKLY_MAX) or (not long and wk < -config.WEEKLY_MAX):
            ctx.veto = f"ya se movió {wk * 100:+.0f}% en 7 días (perseguir)"
            return ctx
    e21 = _ema(c, 21)[-1]
    e55 = _ema(c, 55)[-1]
    ext = (price - e21) / atr
    if (long and ext > config.EXT_ATR_MAX) or (not long and ext < -config.EXT_ATR_MAX):
        ctx.veto = f"extendido {ext:+.1f} ATR de la EMA21 (perseguir)"
        return ctx

    def add(pts, note):
        ctx.score += pts
        ctx.notes.append(note)

    # ---------- tendencia ----------
    if (e21 > e55) == long:
        add(1, "EMA21/55 5m")
    e50h = _ema(c1h, 50)[-1]
    if (c1h[-1] > e50h) == long:
        add(1, "1h>EMA50" if long else "1h<EMA50")

    # ---------- estructura: ruptura de pivote (BOS) ----------
    bos = False
    for i in range(n - 4, max(3, n - 70), -1):
        if long and h[i] > max(h[i - 3:i]) and h[i] >= max(h[i + 1:i + 4]):
            bos = price > h[i] and max(c[n - 3:n]) <= h[i] + 0.5 * atr
            break
        if not long and l[i] < min(l[i - 3:i]) and l[i] <= min(l[i + 1:i + 4]):
            bos = price < l[i] and min(c[n - 3:n]) >= l[i] - 0.5 * atr
            break
    if bos:
        add(2, "BOS")

    # ---------- Fair Value Gap reciente sin mitigar ----------
    fvg = False
    for i in range(max(2, n - 12), n):
        if long:
            gap = l[i] - h[i - 2]
            if gap >= config.FVG_MIN_ATR * atr and c[i - 1] > o[i - 1] and min(l[i + 1:n + 1]) > h[i - 2] + 0.5 * gap:
                fvg = True
        else:
            gap = l[i - 2] - h[i]
            if gap >= config.FVG_MIN_ATR * atr and c[i - 1] < o[i - 1] and max(h[i + 1:n + 1]) < l[i - 2] - 0.5 * gap:
                fvg = True
    if fvg:
        add(1, "FVG")

    # ---------- Order Block de la ruptura (última vela contraria con volumen) ----------
    if bos:
        avgq = sum(qv[n - 20:n]) / 20
        for j in range(n - 1, max(0, n - 16), -1):
            if (c[j] < o[j]) if long else (c[j] > o[j]):
                if qv[j] >= 0.8 * avgq and ((price > h[j]) if long else (price < l[j])):
                    add(1, "OB")
                break

    # ---------- Delta / CVD con volumen taker real ----------
    deltas = [2 * tb[i] - qv[i] for i in range(n + 1)]
    d_recent, cvd_slope = sum(deltas[-2:]), sum(deltas[-6:])
    if (d_recent > 0) == long and d_recent != 0:
        add(1, "Δ")
    if (cvd_slope > 0) == long and cvd_slope != 0:
        add(1, "CVD")

    # ---------- volumen relativo ----------
    avg5 = sum(qv[n - 20:n]) / 20
    ctx.rvol5 = qv[n] / avg5 if avg5 > 0 else 0.0
    if ctx.rvol5 >= 1.5:
        add(1, f"rvol5m {ctx.rvol5:.1f}x")
    cur_t = int(r1h[-1][0])
    hod = (cur_t // 3_600_000) % 24
    same = [float(r[7]) for r in r1h[:-1] if (int(r[0]) // 3_600_000) % 24 == hod][-7:]
    if len(same) >= 3:
        frac = min(1.0, max(0.25, (now_ms - cur_t) / 3_600_000))
        ctx.rvolh = float(r1h[-1][7]) / frac / (sum(same) / len(same))
        if ctx.rvolh >= 1.5:
            add(1, f"rvol misma hora {ctx.rvolh:.1f}x")

    # ---------- VWAP (~12 h) ----------
    w = slice(max(0, n - 143), n + 1)
    den = sum(qv[w])
    vwap = sum(((h[i] + l[i] + c[i]) / 3) * qv[i] for i in range(w.start, w.stop)) / den if den > 0 else price
    if (price > vwap) == long:
        add(1, "VWAP")

    # ---------- Parabolic Short (Qullamaggie) ----------
    if not long and len(c1h) >= 122:
        g5 = c1h[-1] / c1h[-121] - 1
        if g5 >= config.PS_MIN_GAIN and price < vwap and c[n - 1] < o[n - 1] and d_recent < 0:
            add(3, f"parabolic short (+{g5 * 100:.0f}% 5d)")

    # ---------- stop estructural ----------
    if long:
        ctx.struct_pct = max(0.0, (price - (min(l[n - 6:n]) - 0.1 * atr)) / price)
    else:
        ctx.struct_pct = max(0.0, ((max(h[n - 6:n]) + 0.1 * atr) - price) / price)
    return ctx


class BinanceREST:
    """Conexión HTTPS persistente a Binance Futures (sin handshake en cada señal)."""

    def __init__(self):
        self.http = httpx.AsyncClient(
            base_url=config.BINANCE_FAPI, timeout=httpx.Timeout(5.0, connect=3.0),
            limits=httpx.Limits(max_connections=10, max_keepalive_connections=10, keepalive_expiry=60))

    async def klines(self, sym: str, interval: str, limit: int):
        r = await self.http.get("/fapi/v1/klines", params={"symbol": sym, "interval": interval, "limit": limit})
        if r.status_code in (418, 429):
            raise RuntimeError(f"Binance rate limit ({r.status_code})")
        r.raise_for_status()
        return r.json()

    async def context(self, sym: str, direction: str) -> Ctx:
        r5, r1h = await asyncio.gather(self.klines(sym, "5m", 150), self.klines(sym, "1h", 200))
        return analyze(r5, r1h, direction)

    async def keepalive(self):
        while True:
            try:
                await self.http.get("/fapi/v1/ping")
            except Exception:
                pass
            await asyncio.sleep(20)
