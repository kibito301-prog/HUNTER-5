"""Pegamento: cada actualización de vela 1m (~250 ms con Binance) -> gatillo -> contexto -> señal."""
import asyncio
import collections
import logging
import time
from typing import Callable, Dict, Optional

import config
from market import Bar, Market
from strategy import evaluate

log = logging.getLogger("scanner")


class Scanner:
    def __init__(self, market: Market, feed, on_signal: Callable):
        self.market = market
        self.feed = feed
        self.on_signal = on_signal
        self.fired_candle: Dict[str, int] = {}
        self.last_fire: Dict[str, float] = {}
        self.rej_candle: Dict[str, tuple] = {}
        self.last_ctx_eval: Dict[str, float] = {}
        self.rejects = collections.Counter()
        self.signals = 0
        self._tasks = set()
        feed.on_bar = self.on_bar

    def btc_change(self) -> float:
        sd = self.market.get("BTC-USDT")
        if not sd or len(sd.m1) < 5:
            return 0.0
        last = sd.cur1.c if sd.cur1 else sd.m1[-1].c
        ref = sd.m1[-5].c
        return (last - ref) / ref if ref > 0 else 0.0

    def on_bar(self, sym: str, bar: Bar, closed: bool, event_ms: Optional[int]):
        sd = self.market.get(sym)
        if sd is None:
            return
        if not closed:
            sd.cur1 = bar
        if sd.seeded:
            self._maybe_signal(sd, bar, event_ms)
        if closed:
            sd.add_closed_1m(bar)

    def _maybe_signal(self, sd, bar: Bar, event_ms):
        sym, now = sd.sym, time.time()
        if self.fired_candle.get(sym) == bar.t or now - self.last_fire.get(sym, 0) < config.COOLDOWN:
            return
        # el contexto completo es más caro: como mucho una evaluación por segundo y par
        if now - self.last_ctx_eval.get(sym, 0) < 1.0:
            return
        lag = self.feed.lag(event_ms, now)
        sig, why = evaluate(sd, bar, lag, self.btc_change(), self.market.liq_ok.get(sym, True))
        if not why:
            return
        self.last_ctx_eval[sym] = now
        if sig is None:
            key = (bar.t, why)
            if self.rej_candle.get(sym) != key:          # cuenta una vez por vela y motivo
                self.rej_candle[sym] = key
                self.rejects[why.split("<")[0]] += 1
                log.debug("%s gatillo descartado: %s", sym, why)
            return
        self.fired_candle[sym] = bar.t
        self.last_fire[sym] = now
        self.signals += 1
        log.info("SEÑAL %s %s %s", sig.direction, sym, sig.summary())
        t = asyncio.create_task(self.on_signal(sig))
        self._tasks.add(t)
        t.add_done_callback(self._tasks.discard)
