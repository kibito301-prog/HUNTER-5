"""Datos de mercado por par: velas 1m/5m/1h/1d agregadas en local y estructura smart money incremental.

Fusiona la lógica del indicador "VOB 5m Pro + CVD & Delta + Confluence + Fib" (order blocks por ruptura de
pivote, FVG, premium/descuento, CVD) con el contexto del indicador "Cripto 5m QM" (VWAP del día, ADR, SMA20
diaria, variación 7 días, volumen relativo a la misma hora, setup de parabolic short).

Diferencia clave frente a los scripts de TradingView: el delta y el CVD usan el volumen taker REAL de Binance
(campo Q del kline), no la aproximación por forma de vela. Con la fuente BingX (sin dato taker) se usa la
aproximación del script.
"""
import collections
import time
from typing import Deque, Dict, List, Optional

import config

MIN = 60_000
M5 = 5 * MIN
H1 = 60 * MIN
D1 = 24 * H1


class Bar:
    __slots__ = ("t", "o", "h", "l", "c", "v", "q", "tb")

    def __init__(self, t, o, h, l, c, v=0.0, q=0.0, tb=0.0):
        self.t, self.o, self.h, self.l, self.c = int(t), float(o), float(h), float(l), float(c)
        self.v, self.q, self.tb = float(v), float(q), float(tb)

    @property
    def delta(self) -> float:          # compra taker - venta taker (en USDT)
        return 2 * self.tb - self.q

    def merge(self, b: "Bar"):
        self.h = max(self.h, b.h)
        self.l = min(self.l, b.l)
        self.c = b.c
        self.v += b.v
        self.q += b.q
        self.tb += b.tb

    def copy(self, t: Optional[int] = None) -> "Bar":
        return Bar(self.t if t is None else t, self.o, self.h, self.l, self.c, self.v, self.q, self.tb)

    def __repr__(self):
        return f"Bar({self.t},{self.o},{self.h},{self.l},{self.c},q={self.q:.0f})"


def approx_taker(o, h, l, c, q) -> float:
    """Aproximación del script VOB: compra = vol * (cierre - mínimo) / rango."""
    rng = h - l
    return q * (c - l) / rng if rng > 0 else q * 0.5


class Series:
    """Velas cerradas de un timeframe + la vela en formación, alimentadas con velas 1m CERRADAS."""

    def __init__(self, tf_ms: int, maxlen: int):
        self.tf = tf_ms
        self.bars: Deque[Bar] = collections.deque(maxlen=maxlen)
        self.cur: Optional[Bar] = None

    def bucket(self, t: int) -> int:
        return t // self.tf * self.tf

    def add_1m(self, b: Bar) -> List[Bar]:
        closed = []
        bk = self.bucket(b.t)
        if self.bars and bk <= self.bars[-1].t:
            return closed                                   # minuto ya contenido en una vela cerrada
        if self.cur is not None and self.cur.t != bk:
            if self.cur.t > bk:
                return closed                               # minuto viejo fuera de orden
            self.bars.append(self.cur)                      # hueco de datos: cierro la anterior
            closed.append(self.cur)
            self.cur = None
        if self.cur is None:
            self.cur = b.copy(bk)
        else:
            self.cur.merge(b)
        if b.t + MIN >= bk + self.tf:                       # último minuto del bucket
            self.bars.append(self.cur)
            closed.append(self.cur)
            self.cur = None
        return closed

    def partial(self, forming_1m: Optional[Bar]) -> Optional[Bar]:
        """Vela en formación de este TF incluyendo el minuto que aún no ha cerrado."""
        if forming_1m is None:
            return self.cur.copy() if self.cur else None
        bk = self.bucket(forming_1m.t)
        if self.cur is not None and self.cur.t == bk:
            p = self.cur.copy()
            p.merge(forming_1m)
            return p
        return forming_1m.copy(bk)


class Zone:
    __slots__ = ("top", "btm", "t", "created")

    def __init__(self, top, btm, t, created):
        self.top, self.btm, self.t, self.created = top, btm, t, created

    def __repr__(self):
        return f"Zone({self.btm:.6g}-{self.top:.6g})"


class Structure:
    """Estado incremental sobre velas de 5m cerradas (equivalente al script VOB)."""

    def __init__(self):
        self.L = config.OB_PIVOT_LEN
        self.recent: Deque[Bar] = collections.deque(maxlen=400)
        self.atr: Optional[float] = None
        self.prev_close: Optional[float] = None
        self.last_ph = self.last_pl = None
        self.last_ph_t = self.last_pl_t = 0
        self.ph_live = self.pl_live = False
        self.bull_obs: List[Zone] = []
        self.bear_obs: List[Zone] = []
        self.bull_fvg: List[Zone] = []
        self.bear_fvg: List[Zone] = []
        self.bull_bos_t = 0
        self.bear_bos_t = 0

    def _zone(self, bull: bool, b: Bar) -> Zone:
        a = self.atr or (b.h - b.l)
        tick = max(b.c * 1e-6, 1e-12)
        if bull:   # posicionamiento "Preciso" del script
            top = min(b.h, max(min(max(b.o, b.c), b.l + 0.5 * a), b.l + tick))
            return Zone(top, b.l, b.t, 0)
        btm = max(b.l, min(max(min(b.o, b.c), b.h - 0.5 * a), b.h - tick))
        return Zone(b.h, btm, b.t, 0)

    @staticmethod
    def _add(arr: List[Zone], z: Zone):
        # "Ocultar solapamiento: Anterior" -> no añadir si solapa con una existente
        if any(z.btm < o.top and z.top > o.btm for o in arr):
            return
        arr.append(z)
        while len(arr) > config.OB_MAX:
            arr.pop(0)

    def update(self, b: Bar):
        tr = b.h - b.l if self.prev_close is None else max(b.h - b.l, abs(b.h - self.prev_close),
                                                           abs(b.l - self.prev_close))
        n_atr = config.ATR_PERIOD
        self.atr = tr if self.atr is None else (self.atr * (n_atr - 1) + tr) / n_atr
        self.prev_close = b.c
        self.recent.append(b)

        # mitigación (Absoluto para OB, Medio para FVG)
        self.bull_obs = [z for z in self.bull_obs if b.c >= z.btm]
        self.bear_obs = [z for z in self.bear_obs if b.c <= z.top]
        self.bull_fvg = [z for z in self.bull_fvg if b.l > (z.top + z.btm) / 2]
        self.bear_fvg = [z for z in self.bear_fvg if b.h < (z.top + z.btm) / 2]

        # pivotes confirmados con L velas a la derecha
        L, n = self.L, len(self.recent)
        if n >= 2 * L + 1:
            win = [self.recent[i] for i in range(n - 2 * L - 1, n)]
            c = win[L]
            left, right = win[:L], win[L + 1:]
            if c.h > max(x.h for x in left) and c.h >= max(x.h for x in right):
                self.last_ph, self.last_ph_t, self.ph_live = c.h, c.t, True
            if c.l < min(x.l for x in left) and c.l <= min(x.l for x in right):
                self.last_pl, self.last_pl_t, self.pl_live = c.l, c.t, True

        # ruptura de estructura -> order block
        if self.ph_live and self.last_ph is not None and b.c > self.last_ph:
            self.ph_live = False
            seg = [x for x in self.recent if x.t >= self.last_ph_t]
            ob = min(reversed(seg), key=lambda x: x.l)
            z = self._zone(True, ob)
            z.created = b.t
            self._add(self.bull_obs, z)
            self.bull_bos_t = b.t
        if self.pl_live and self.last_pl is not None and b.c < self.last_pl:
            self.pl_live = False
            seg = [x for x in self.recent if x.t >= self.last_pl_t]
            ob = max(reversed(seg), key=lambda x: x.h)
            z = self._zone(False, ob)
            z.created = b.t
            self._add(self.bear_obs, z)
            self.bear_bos_t = b.t

        # FVG (A = actual, B = anterior, C = dos atrás)
        if n >= 3:
            A, B, C = self.recent[-1], self.recent[-2], self.recent[-3]
            gap_min = (self.atr or 0) * config.FVG_MIN_ATR
            if A.l > C.h and (A.l - C.h) >= gap_min and B.c > B.o and B.c > C.h:
                self.bull_fvg.append(Zone(A.l, C.h, C.t, A.t))
                self.bull_fvg = self.bull_fvg[-5:]
            if A.h < C.l and (C.l - A.h) >= gap_min and B.c < B.o and B.c < C.l:
                self.bear_fvg.append(Zone(C.l, A.h, C.t, A.t))
                self.bear_fvg = self.bear_fvg[-5:]


class SymbolData:
    def __init__(self, sym: str):
        self.sym = sym
        self.m1: Deque[Bar] = collections.deque(maxlen=max(config.WINDOW + 5, 30))
        self.m5 = Series(M5, 400)
        self.h1 = Series(H1, 24 * (config.RVOL_DAYS + 1) + 4)
        self.d1 = Series(D1, 45)
        self.st = Structure()
        self.cur1: Optional[Bar] = None
        self.last_closed_t = 0
        self.seeded = False
        self.pending: List[Bar] = []
        self.taker_real = True       # False con fuente BingX (taker aproximado)

    # ---------- semilla desde REST (solo velas cerradas; las velas en formación se reconstruyen) ----------
    def seed(self, m1: List[Bar], m5: List[Bar], h1: List[Bar], d1: List[Bar]):
        self.m1.clear()
        self.m1.extend(m1)
        self.last_closed_t = m1[-1].t if m1 else 0
        for s, bars in ((self.m5, m5), (self.h1, h1), (self.d1, d1)):
            s.bars.clear()
            s.bars.extend(bars)
            s.cur = None
        self.st = Structure()
        for b in m5:
            self.st.update(b)
        # vela 5m en formación = minutos cerrados del bucket actual
        if m1:
            bk = self.m5.bucket(m1[-1].t + MIN)
            mins = [b for b in m1 if b.t >= bk]
            if mins and not (self.m5.bars and self.m5.bars[-1].t >= bk):
                cur = mins[0].copy(bk)
                for b in mins[1:]:
                    cur.merge(b)
                self.m5.cur = cur
        # 1h y 1d en formación = velas 5m cerradas de esa hora/día + la 5m en formación
        for s in (self.h1, self.d1):
            ref_t = (self.m5.cur.t if self.m5.cur else (m5[-1].t + M5 if m5 else 0))
            bk = s.bucket(ref_t)
            if s.bars and s.bars[-1].t >= bk:
                continue
            parts = [b for b in m5 if b.t >= bk] + ([self.m5.cur] if self.m5.cur else [])
            if parts:
                cur = parts[0].copy(bk)
                for b in parts[1:]:
                    cur.merge(b)
                s.cur = cur
        self.seeded = True
        for b in sorted(self.pending, key=lambda x: x.t):
            self.add_closed_1m(b)
        self.pending.clear()

    def add_closed_1m(self, b: Bar):
        if not self.seeded:
            self.pending.append(b)
            return
        if b.t <= self.last_closed_t:
            return
        self.last_closed_t = b.t
        self.m1.append(b)
        for c in self.m5.add_1m(b):
            self.st.update(c)
        self.h1.add_1m(b)
        self.d1.add_1m(b)
        if self.cur1 is not None and self.cur1.t <= b.t:
            self.cur1 = None


class Market:
    def __init__(self, symbols: List[str]):
        self.data: Dict[str, SymbolData] = {s: SymbolData(s) for s in symbols}
        self.liq_ok: Dict[str, bool] = {s: True for s in symbols}

    def get(self, sym: str) -> Optional[SymbolData]:
        return self.data.get(sym)

    def ready(self) -> int:
        return sum(1 for d in self.data.values() if d.seeded)


# =========================================================================== indicadores
def ema_series(vals: List[float], n: int) -> List[float]:
    a = 2 / (n + 1)
    out, e = [], None
    for v in vals:
        e = v if e is None else e + a * (v - e)
        out.append(e)
    return out


def context(sd: SymbolData, forming: Bar, now_ms: Optional[int] = None) -> Dict:
    """Contexto completo (se calcula solo cuando el gatillo de volumen ya ha saltado)."""
    now_ms = now_ms or int(time.time() * 1000)
    P = forming.c
    p5 = sd.m5.partial(forming)
    closed5 = list(sd.m5.bars)
    bars5 = closed5 + ([p5] if p5 else [])
    st = sd.st
    ctx: Dict = {"price": P, "atr": st.atr}

    # tendencia 5m
    if len(bars5) >= config.EMA_SLOW + 5:
        closes = [b.c for b in bars5]
        ef = ema_series(closes, config.EMA_FAST)[-1]
        es = ema_series(closes, config.EMA_SLOW)[-1]
        ctx["trend"] = 1 if ef > es else -1 if ef < es else 0
    else:
        ctx["trend"] = None

    # CVD (suavizado) y su pendiente; divergencias del script
    if len(bars5) >= 12:
        cvd, acc = [], 0.0
        for b in bars5:
            acc += b.delta
            cvd.append(acc)
        sm = ema_series(cvd, config.CVD_SMOOTH)
        slope = sm[-1] - sm[-4]
        ctx["cvd_slope"] = slope
        lows = [b.l for b in bars5[-8:]]
        highs = [b.h for b in bars5[-8:]]
        ctx["bull_div"] = p5.l <= min(lows) and sm[-1] > min(sm[-8:]) and slope > 0
        ctx["bear_div"] = p5.h >= max(highs) and sm[-1] < max(sm[-8:]) and slope < 0
    else:
        ctx["cvd_slope"], ctx["bull_div"], ctx["bear_div"] = None, False, False

    # ruptura de estructura ahora o reciente (nuevo order block)
    recent_ms = config.BOS_RECENT_BARS * M5
    ref5 = p5.t if p5 else now_ms
    ctx["bos_up"] = bool((st.ph_live and st.last_ph is not None and P > st.last_ph)
                         or (st.bull_bos_t and st.bull_bos_t >= ref5 - recent_ms))
    ctx["bos_dn"] = bool((st.pl_live and st.last_pl is not None and P < st.last_pl)
                         or (st.bear_bos_t and st.bear_bos_t >= ref5 - recent_ms))

    # reacción en order block: la vela 5m tocó la zona y el precio sale por arriba/abajo
    ctx["ob_bull"] = next((z for z in reversed(st.bull_obs) if p5 and p5.l <= z.top and P > z.top), None)
    ctx["ob_bear"] = next((z for z in reversed(st.bear_obs) if p5 and p5.h >= z.btm and P < z.btm), None)

    fvg_ms = config.FVG_RECENT_BARS * M5
    ctx["fvg_bull"] = any(z.created >= ref5 - fvg_ms for z in st.bull_fvg)
    ctx["fvg_bear"] = any(z.created >= ref5 - fvg_ms for z in st.bear_fvg)

    # premium / descuento (equilibrio = Fib 50% del rango de PD_LEN velas)
    win = bars5[-config.PD_LEN:]
    if len(win) >= 5:
        hi, lo = max(b.h for b in win), min(b.l for b in win)
        ctx["eq"] = (hi + lo) / 2
        ctx["discount"], ctx["premium"] = P < ctx["eq"], P > ctx["eq"]
        ctx["range_hi"], ctx["range_lo"] = hi, lo
    else:
        ctx["eq"], ctx["discount"], ctx["premium"] = None, False, False

    # día cripto (00:00 UTC): VWAP, máximo/mínimo, opening range
    day0 = now_ms // D1 * D1
    today = [b for b in bars5 if b.t >= day0]
    if today:
        pv = sum((b.h + b.l + b.c) / 3 * b.v for b in today)
        vv = sum(b.v for b in today)
        ctx["vwap"] = pv / vv if vv > 0 else None
        ctx["day_hi"] = max(b.h for b in today)
        ctx["day_lo"] = min(b.l for b in today)
        orb = [b for b in today if b.t < day0 + config.OR_MINUTES * MIN]
        ctx["or_lo"] = min(b.l for b in orb) if orb and now_ms >= day0 + config.OR_MINUTES * MIN else None
    else:
        ctx["vwap"] = ctx["day_hi"] = ctx["day_lo"] = ctx["or_lo"] = None

    # contexto diario (solo días cerrados)
    d = list(sd.d1.bars)
    ctx["days"] = len(d)
    if len(d) >= 20:
        last20 = d[-20:]
        ctx["adr"] = 100 * (sum(b.h / b.l for b in last20 if b.l > 0) / len(last20) - 1)
        ctx["sma20"] = sum(b.c for b in last20) / 20
        ctx["sma10"] = sum(b.c for b in d[-10:]) / 10
    else:
        ctx["adr"] = ctx["sma20"] = ctx["sma10"] = None
    ctx["wk_chg"] = (P / d[-7].c - 1) * 100 if len(d) >= 7 and d[-7].c > 0 else None
    if len(d) > config.PS_DAYS:
        ctx["ps_gain"] = (d[-1].c / d[-1 - config.PS_DAYS].c - 1) * 100
        streak = 0
        for i in range(len(d) - 1, 0, -1):
            if d[i].c > d[i - 1].c:
                streak += 1
            else:
                break
        ctx["green_streak"] = streak
    else:
        ctx["ps_gain"], ctx["green_streak"] = None, 0

    # volumen relativo vs la MISMA hora de los últimos días (evita falsas señales en aperturas)
    hour0 = now_ms // H1 * H1
    hod = (now_ms // H1) % 24
    same = [b.q for b in sd.h1.bars if (b.t // H1) % 24 == hod and b.t < hour0][-config.RVOL_DAYS:]
    avg_min = (sum(same) / len(same) / 60) if same else 0
    ctx["rvol_tod"] = forming.q / avg_min if avg_min > 0 else None

    # niveles estructurales para el stop
    ctx["swing_lo"] = st.last_pl
    ctx["swing_hi"] = st.last_ph
    ctx["last_bull_ob"] = st.bull_obs[-1] if st.bull_obs else None
    ctx["last_bear_ob"] = st.bear_obs[-1] if st.bear_obs else None
    return ctx
