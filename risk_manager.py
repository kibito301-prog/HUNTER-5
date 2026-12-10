"""Riesgo: tamaño por % del equity, SL por ATR, trailing por R, kill-switches (persistentes)."""
import json
import math
import os
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, Optional, Tuple

import config


@dataclass
class Position:
    symbol: str                 # formato BingX: BTC-USDT
    direction: str              # LONG / SHORT
    entry: float
    qty: float
    sl: float
    r_dist: float               # distancia de riesgo en precio (1R)
    sl_order_id: Optional[str] = None
    tp_order_id: Optional[str] = None
    extreme: float = 0.0        # máximo (LONG) o mínimo (SHORT) alcanzado
    opened: float = field(default_factory=time.time)
    last_price: float = 0.0
    last_sl_try: float = 0.0
    close_alerted: bool = False
    tp: float = 0.0

    def __post_init__(self):
        if not self.extreme:
            self.extreme = self.entry


def floor_to(x: float, decimals: int) -> float:
    f = 10 ** decimals
    return math.floor(x * f + 1e-9) / f


class RiskManager:
    def __init__(self):
        self.day = datetime.now(timezone.utc).date()
        self.day_start_equity: Optional[float] = None
        self.equity = 0.0
        self.consec_losses = 0
        self.paused_until = 0.0
        self.halted_day = False
        self.last_trade: Dict[str, float] = {}
        self.trades_today = 0
        self.owned: Dict[str, float] = {}     # pares abiertos por ESTE bot (símbolo -> timestamp)
        self._load()

    # ---- persistencia (sobrevive a reinicios/redeploys si STATE_FILE está en un Volume) ----
    def _load(self):
        try:
            with open(config.STATE_FILE) as f:
                s = json.load(f)
        except Exception:
            return
        self.paused_until = float(s.get("paused_until") or 0)
        self.last_trade = {k: float(v) for k, v in (s.get("last_trade") or {}).items()}
        self.owned = {k: float(v) for k, v in (s.get("owned") or {}).items()}
        if s.get("day") == self.day.isoformat():
            self.trades_today = int(s.get("trades_today") or 0)
            dse = s.get("day_start_equity")
            if dse is not None and float(dse) > 0:          # un inicio de día <= 0 es una lectura inválida
                self.day_start_equity = float(dse)
                self.halted_day = bool(s.get("halted_day"))
            self.consec_losses = int(s.get("consec_losses") or 0)

    def _save(self):
        try:
            d = os.path.dirname(config.STATE_FILE)
            if d:
                os.makedirs(d, exist_ok=True)
            cutoff = time.time() - 86400
            tmp = config.STATE_FILE + ".tmp"
            with open(tmp, "w") as f:
                json.dump({"day": self.day.isoformat(), "day_start_equity": self.day_start_equity,
                           "halted_day": self.halted_day, "consec_losses": self.consec_losses,
                           "paused_until": self.paused_until, "trades_today": self.trades_today,
                           "owned": self.owned,
                           "last_trade": {k: v for k, v in self.last_trade.items() if v > cutoff}}, f)
            os.replace(tmp, config.STATE_FILE)
        except Exception:
            pass

    # ---- equity / kill-switches ----
    def update_equity(self, equity: float):
        if equity is None or equity <= 0:                   # lectura inválida de la API: no tocar el estado
            return
        today = datetime.now(timezone.utc).date()
        changed = False
        if today != self.day or not self.day_start_equity or self.day_start_equity <= 0:
            self.day, self.day_start_equity, self.halted_day = today, equity, False
            self.consec_losses = 0
            self.trades_today = 0
            changed = True
        self.equity = equity
        if not self.halted_day and equity <= self.day_start_equity * (1 - config.DAILY_LOSS_PCT / 100):
            self.halted_day = True
            changed = True
        if changed:
            self._save()

    def on_close(self, symbol: str, pnl: float):
        self.last_trade[symbol] = time.time()
        if pnl < 0:
            self.consec_losses += 1
            if self.consec_losses >= config.MAX_CONSEC_LOSSES:
                self.paused_until = time.time() + config.PAUSE_MIN * 60
                self.consec_losses = 0
        else:
            self.consec_losses = 0
        self._save()

    def mark_owned(self, symbol: str):
        self.owned[symbol] = time.time()
        self._save()

    def unmark_owned(self, symbol: str):
        if self.owned.pop(symbol, None) is not None:
            self._save()

    def count_trade(self):
        self.trades_today += 1
        self._save()

    def can_open(self, symbol: str, n_open: int) -> Tuple[bool, str]:
        if self.halted_day:
            return False, "límite pérdida diaria"
        if config.MAX_TRADES_DAY and self.trades_today >= config.MAX_TRADES_DAY:
            return False, "máx operaciones del día"
        if time.time() < self.paused_until:
            return False, "pausa por pérdidas consecutivas"
        if n_open >= config.MAX_OPEN:
            return False, "máx posiciones"
        if time.time() - self.last_trade.get(symbol, 0) < config.TRADE_COOLDOWN_S:
            return False, "cooldown par"
        return True, "ok"

    # ---- cálculo ----
    @staticmethod
    def atr(klines) -> float:
        trs, prev = [], None
        for k in klines:
            h, l, c = float(k["high"]), float(k["low"]), float(k["close"])
            trs.append(h - l if prev is None else max(h - l, abs(h - prev), abs(l - prev)))
            prev = c
        n = config.ATR_PERIOD
        trs = trs[-n:]
        return sum(trs) / len(trs) if trs else 0.0

    @staticmethod
    def sl_pct(atr: float, price: float) -> float:
        raw = (config.SL_ATR_MULT * atr / price) if price > 0 else config.SL_FALLBACK_PCT / 100
        return min(max(raw, config.SL_MIN_PCT / 100), config.SL_MAX_PCT / 100)

    def size(self, equity: float, price: float, sl_pct: float, info: Dict) -> Optional[Tuple[float, float, float]]:
        """-> (qty, notional, riesgo_usdt) o None si no es viable."""
        qprec = int(info.get("quantityPrecision", 0) or 0)
        min_qty = float(info.get("tradeMinQuantity", 0) or 0)
        min_usdt = float(info.get("tradeMinUSDT", 0) or 0)
        risk = equity * config.RISK_PCT / 100
        if config.MAX_RISK_USDT > 0:
            risk = min(risk, config.MAX_RISK_USDT)
        notional = risk / sl_pct
        max_notional = equity * config.MAX_MARGIN_PCT / 100 * config.LEVERAGE
        notional = min(notional, max_notional)
        floor_notional = max(min_usdt, min_qty * price) * 1.05
        if notional < floor_notional:
            if floor_notional > max_notional or floor_notional * sl_pct > risk * 1.5:
                return None
            notional = floor_notional
        qty = floor_to(notional / price, qprec)
        if qty <= 0 or qty < min_qty:
            return None
        notional = qty * price
        return qty, notional, notional * sl_pct

    @staticmethod
    def sl_price(entry: float, direction: str, pct: float) -> float:
        return entry * (1 - pct) if direction == "LONG" else entry * (1 + pct)

    @staticmethod
    def tp_price(entry: float, direction: str, r: float) -> Optional[float]:
        if config.TP_R <= 0:
            return None
        return entry + config.TP_R * r if direction == "LONG" else entry - config.TP_R * r

    @staticmethod
    def next_stop(pos: Position, price: float) -> Optional[float]:
        """Nuevo SL (breakeven / trailing) o None. Solo mueve a favor y con paso >= 0.1R."""
        r, long = pos.r_dist, pos.direction == "LONG"
        pos.extreme = max(pos.extreme, price) if long else min(pos.extreme, price)
        gain = (pos.extreme - pos.entry) if long else (pos.entry - pos.extreme)
        cands = []
        fee = 2 * config.TAKER_FEE_PCT / 100
        if gain >= config.BE_R * r:
            cands.append(pos.entry * (1 + fee) if long else pos.entry * (1 - fee))
        if gain >= config.TRAIL_ACTIVATE_R * r:
            cands.append(pos.extreme - config.TRAIL_CALLBACK_R * r if long
                         else pos.extreme + config.TRAIL_CALLBACK_R * r)
        if not cands:
            return None
        new = max(cands) if long else min(cands)
        step = 0.1 * r
        if long and new > pos.sl + step and new < price * 0.9995:
            return new
        if not long and new < pos.sl - step and new > price * 1.0005:
            return new
        return None


def book_cost(book: Dict, direction: str, notional: float) -> Optional[Tuple[float, float, float]]:
    """-> (spread, slippage_vwap, vwap) o None si el libro no cubre el nocional."""
    bids = sorted(((float(p), float(q)) for p, q in book.get("bids", [])), reverse=True)
    asks = sorted((float(p), float(q)) for p, q in book.get("asks", []))
    if not bids or not asks:
        return None
    bb, ba = bids[0][0], asks[0][0]
    spread = (ba - bb) / ((ba + bb) / 2)
    levels, best = (asks, ba) if direction == "LONG" else (bids, bb)
    rem, spent, qty = notional, 0.0, 0.0
    for p, q in levels:
        take = min(rem, p * q)
        spent += take
        qty += take / p
        rem -= take
        if rem <= 1e-9:
            break
    if rem > 1e-9 or qty <= 0:
        return None
    vwap = spent / qty
    return spread, abs(vwap - best) / best, vwap
