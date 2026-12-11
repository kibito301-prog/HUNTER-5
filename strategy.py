"""Estrategia fusionada.

1) GATILLO (rápido, intravela 1m): pico de volumen vs las últimas WINDOW velas + flujo taker dominante +
   cierre en la parte alta de la vela + movimiento acotado (no perseguir velas de +4%).
2) FILTROS de contexto (script Qullamaggie): liquidez, tendencia 5m (EMA), VWAP del día, SMA20 diaria,
   ADR mínimo, no perseguir lo que ya subió en 7 días ni lo que está lejos del mínimo del día,
   volumen relativo a la misma hora.
3) PUNTUACIÓN smart money (script VOB): volumen (+1), CVD a favor (+1), ruptura de estructura / nuevo
   order block (+2), reacción en order block (+2), FVG reciente (+1), zona descuento/premium (+1),
   divergencia de CVD (+2). Se exige MIN_SCORE.
4) STOP estructural (bajo el order block o el último swing) si cabe en [SL_MIN, SL_MAX]; si no, ATR.
"""
import time
from dataclasses import dataclass, field
from typing import List, Optional, Tuple

import config
from market import Bar, SymbolData, context


@dataclass
class Signal:
    symbol: str          # formato BingX (BTC-USDT)
    direction: str       # LONG / SHORT
    mode: str            # MOMENTUM / PARABOLIC
    ratio: float
    move: float
    quote_vol: float
    taker: float
    close_pos: float
    price: float
    lag: float
    score: int
    reasons: List[str]
    sl_pct: float
    sl_kind: str
    rvol_tod: Optional[float] = None
    ts: float = field(default_factory=time.time)

    def summary(self) -> str:
        return (f"vol {self.ratio:.1f}x (hora {self.rvol_tod:.1f}x) " if self.rvol_tod else f"vol {self.ratio:.1f}x ") + \
               (f"taker {self.taker * 100:.0f}% mov {self.move * 100:+.2f}% | score {self.score} "
                f"[{' '.join(self.reasons)}] | SL {self.sl_kind} {self.sl_pct * 100:.2f}%")


def trigger(sd: SymbolData, k: Bar) -> Tuple[Optional[str], dict]:
    """Gatillo de volumen. -> (dirección o None, métricas)."""
    hist = [b.q for b in sd.m1][-config.WINDOW:]
    m = {}
    if len(hist) < config.WINDOW or k.o <= 0 or k.q < config.MIN_QUOTE_VOL:
        return None, m
    avg = sum(hist) / len(hist)
    ratio = k.q / avg if avg > 0 else 0.0
    if ratio < config.VOL_RATIO:
        return None, m
    move = (k.c - k.o) / k.o
    taker = k.tb / k.q if k.q > 0 else 0.5
    rng = k.h - k.l
    pos = (k.c - k.l) / rng if rng > 0 else 0.5
    m = {"ratio": ratio, "move": move, "taker": taker, "pos": pos}
    if config.MIN_MOVE <= move <= config.MAX_MOVE and taker >= config.MIN_TAKER and pos >= config.MIN_CLOSE_POS:
        return "LONG", m
    if -config.MAX_MOVE <= move <= -config.MIN_MOVE and (1 - taker) >= config.MIN_TAKER \
            and pos <= 1 - config.MIN_CLOSE_POS:
        return "SHORT", m
    return None, m


def _ps_setup(sym: str, ctx: dict) -> bool:
    base = sym.split("-")[0]
    thr = config.PS_MAJOR_GAIN_PCT if base in config.PS_MAJORS else config.PS_MIN_GAIN_PCT
    return ctx.get("ps_gain") is not None and ctx["ps_gain"] >= thr and ctx["green_streak"] >= config.PS_MIN_GREEN


def _filters(d: str, ctx: dict, mode: str) -> Optional[str]:
    """Devuelve el motivo de descarte o None si pasa."""
    P, long = ctx["price"], d == "LONG"
    if config.REQUIRE_HISTORY and ctx["days"] < 20:
        return "historial<20d"
    if config.RVOL_TOD_MIN > 0 and ctx["rvol_tod"] is not None and ctx["rvol_tod"] < config.RVOL_TOD_MIN:
        return "rvol_hora"
    adr = ctx["adr"]
    if config.MIN_ADR_PCT > 0 and adr is not None and adr < config.MIN_ADR_PCT:
        return "ADR_bajo"
    if mode == "PARABOLIC":
        return None                       # el parabolic short va contra la tendencia por definición
    if config.TREND_FILTER and ctx["trend"] is not None and ctx["trend"] != (1 if long else -1):
        return "tendencia_5m"
    if config.USE_VWAP and ctx["vwap"] and ((long and P < ctx["vwap"]) or (not long and P > ctx["vwap"])):
        return "VWAP"
    if config.DAILY_TREND and ctx["sma20"] and ((long and P < ctx["sma20"]) or (not long and P > ctx["sma20"])):
        return "SMA20_diaria"
    wk = ctx["wk_chg"]
    if config.WEEKLY_MAX_PCT > 0 and wk is not None and ((long and wk > config.WEEKLY_MAX_PCT)
                                                          or (not long and wk < -config.WEEKLY_MAX_PCT)):
        return "extendido_7d"
    if config.DAY_RANGE_ADR_MULT > 0 and adr:
        ext = ((P - ctx["day_lo"]) / P if long else (ctx["day_hi"] - P) / P) * 100 if ctx["day_lo"] else 0
        if ext > adr * config.DAY_RANGE_ADR_MULT:
            return "lejos_del_extremo_del_dia"
    return None


def _score(d: str, ctx: dict) -> Tuple[int, List[str]]:
    long = d == "LONG"
    s, why = 1, ["vol+1"]
    cs = ctx["cvd_slope"]
    cvd_ok = cs is not None and ((long and cs > 0) or (not long and cs < 0))
    if cvd_ok:
        s += 1
        why.append("CVD+1")
    if (ctx["bos_up"] if long else ctx["bos_dn"]) and cvd_ok:
        s += 2
        why.append("BOS+2")
    if ctx["ob_bull"] if long else ctx["ob_bear"]:
        s += 2
        why.append("OB+2")
    if ctx["fvg_bull"] if long else ctx["fvg_bear"]:
        s += 1
        why.append("FVG+1")
    if ctx["discount"] if long else ctx["premium"]:
        s += 1
        why.append("zona+1")
    if ctx["bull_div"] if long else ctx["bear_div"]:
        s += 2
        why.append("div+2")
    return s, why


def stop_pct(d: str, ctx: dict, mode: str) -> Tuple[float, str]:
    """Stop: estructura (OB/swing/máximo del día) si cabe en [SL_MIN, SL_MAX]; si no, ATR acotado."""
    P, atr = ctx["price"], ctx["atr"] or 0.0
    lo_b, hi_b = config.SL_MIN_PCT / 100, config.SL_MAX_PCT / 100
    if config.SL_MODE == "auto":
        buf = config.SL_BUFFER_ATR * atr
        cands = []
        if d == "LONG":
            for name, z in (("OB", ctx.get("ob_bull")), ("OB", ctx.get("last_bull_ob"))):
                if z and z.btm < P:
                    cands.append((name, z.btm - buf))
            if ctx.get("swing_lo") and ctx["swing_lo"] < P:
                cands.append(("swing", ctx["swing_lo"] - buf))
            pcts = [(n, (P - lvl) / P) for n, lvl in cands]
        else:
            if mode == "PARABOLIC" and ctx.get("day_hi"):
                cands.append(("máx_día", ctx["day_hi"] + buf))
            for name, z in (("OB", ctx.get("ob_bear")), ("OB", ctx.get("last_bear_ob"))):
                if z and z.top > P:
                    cands.append((name, z.top + buf))
            if ctx.get("swing_hi") and ctx["swing_hi"] > P:
                cands.append(("swing", ctx["swing_hi"] + buf))
            pcts = [(n, (lvl - P) / P) for n, lvl in cands]
        ok = sorted((p, n) for n, p in pcts if lo_b <= p <= hi_b)
        if ok:
            return ok[0][0], ok[0][1]
    if atr > 0 and P > 0:
        raw = config.SL_ATR_MULT * atr / P
        return min(max(raw, lo_b), hi_b), "ATR"
    return min(max(config.SL_FALLBACK_PCT / 100, lo_b), hi_b), "fijo"


def evaluate(sd: SymbolData, k: Bar, lag: float, btc_chg: float, liq_ok: bool) -> Tuple[Optional[Signal], str]:
    """-> (señal o None, motivo de descarte ('' si ni siquiera saltó el gatillo))."""
    d, m = trigger(sd, k)
    if not d or (d == "SHORT" and not (config.ALLOW_SHORT or config.PARABOLIC_SHORT)):
        return None, ""
    if not liq_ok:
        return None, "liquidez"
    if lag > config.MAX_SIGNAL_AGE_S:
        return None, "lag"
    if d == "LONG" and btc_chg <= -config.BTC_FILTER_PCT:
        return None, "BTC_cae"
    if d == "SHORT" and btc_chg >= config.BTC_FILTER_PCT:
        return None, "BTC_sube"

    ctx = context(sd, k)
    mode = "MOMENTUM"
    if d == "SHORT":
        if config.PARABOLIC_SHORT and _ps_setup(sd.sym, ctx):
            below_vwap = ctx["vwap"] and k.c < ctx["vwap"]
            below_or = ctx["or_lo"] and k.c < ctx["or_lo"]
            if not (below_vwap or below_or):
                return None, "PS_sin_gatillo"
            mode = "PARABOLIC"
        elif not config.ALLOW_SHORT:
            return None, "short_sin_setup_parabólico"

    why = _filters(d, ctx, mode)
    if why:
        return None, why
    if mode == "PARABOLIC":
        score, reasons = 0, [f"PS {ctx['ps_gain']:.0f}%/{config.PS_DAYS}d racha {ctx['green_streak']}"]
    elif config.SMC_ENABLED:
        score, reasons = _score(d, ctx)
        if score < config.MIN_SCORE:
            return None, f"score{score}<{config.MIN_SCORE}"
    else:
        score, reasons = 1, ["vol+1"]
    sl, kind = stop_pct(d, ctx, mode)
    taker = m["taker"] if d == "LONG" else 1 - m["taker"]
    return Signal(sd.sym, d, mode, m["ratio"], m["move"], k.q, taker, m["pos"], k.c, lag,
                  score, reasons, sl, kind, ctx["rvol_tod"]), "ok"
