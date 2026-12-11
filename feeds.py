"""Fuentes de datos de la señal. Todas entregan velas 1m normalizadas con clave de símbolo BingX.

BinanceFeed: Binance USDT-M Futures por WebSocket (kline_1m cada ~250 ms, volumen taker REAL).
BingXFeed:   respaldo si Binance devuelve 451/403 (IP de Railway geolocalizada en EE. UU.). Kline 1m por
             WebSocket comprimido en GZIP; el taker se aproxima por la forma de la vela como en el script.
"""
import asyncio
import gzip
import json
import logging
import time
import uuid
from typing import Callable, Dict, List, Optional

import httpx
import websockets

import config
from market import D1, H1, M5, MIN, Bar, Market, approx_taker

log = logging.getLogger("feed")
OnBar = Callable[[str, Bar, bool, Optional[int]], None]


class Pace:
    """Limitador simple: como mucho `rate` peticiones por segundo."""

    def __init__(self, rate: float):
        self.interval = 1.0 / rate
        self.next = 0.0
        self.lock = asyncio.Lock()

    async def wait(self):
        async with self.lock:
            now = time.monotonic()
            if self.next > now:
                await asyncio.sleep(self.next - now)
            self.next = max(now, self.next) + self.interval


def _closed(bars: List[Bar], tf_ms: int, now_ms: int) -> List[Bar]:
    return [b for b in bars if b.t + tf_ms <= now_ms]


class BinanceFeed:
    name = "Binance Futures"
    taker_real = True

    def __init__(self):
        self.on_bar: Optional[OnBar] = None
        self.map: Dict[str, str] = {}           # BTCUSDT -> BTC-USDT
        self.msgs = 0
        self.clock_off = 0.0
        self.pace = Pace(8)
        self.qv: Dict[str, float] = {}

    def _client(self, timeout=15) -> httpx.AsyncClient:
        kw = {"timeout": timeout, "base_url": config.BINANCE_FAPI}
        if config.BINANCE_PROXY:
            kw["proxy"] = config.BINANCE_PROXY
        return httpx.AsyncClient(**kw)

    async def accessible(self) -> Optional[str]:
        """None si Binance Futures responde; si no, el motivo."""
        try:
            async with self._client(10) as c:
                t0 = time.time()
                r = await c.get("/fapi/v1/time")
                t1 = time.time()
            if r.status_code in (403, 451):
                return f"HTTP {r.status_code} (región/IP restringida por Binance)"
            r.raise_for_status()
            self.clock_off = (t0 + t1) / 2 - r.json()["serverTime"] / 1000
            return None
        except Exception as e:
            return f"{type(e).__name__}: {e}"

    async def _tickers(self, c) -> Dict[str, float]:
        r = await c.get("/fapi/v1/ticker/24hr")
        r.raise_for_status()
        return {t["symbol"]: float(t.get("quoteVolume") or 0) for t in r.json()}

    async def universe(self, contracts: Dict[str, Dict], bx_qv: Dict[str, float]) -> List[str]:
        async with self._client(20) as c:
            r = await c.get("/fapi/v1/exchangeInfo")
            r.raise_for_status()
            perps = [s["symbol"] for s in r.json()["symbols"]
                     if s["status"] == "TRADING" and s["contractType"] == "PERPETUAL" and s["quoteAsset"] == "USDT"]
            self.qv = await self._tickers(c)
        cands = []
        for s in perps:
            bx = f"{s[:-4]}-USDT"
            info = contracts.get(bx)
            if not info or str(info.get("status")) != "1" or bx in config.EXCLUDE:
                continue
            if bx != "BTC-USDT" and (self.qv.get(s, 0) < config.MIN_LIQ_24H_M * 1e6 * 0.5
                                     or bx_qv.get(bx, 0) < config.MIN_BINGX_LIQ_24H_M * 1e6 * 0.5):
                continue
            cands.append((self.qv.get(s, 0), s, bx))
        cands.sort(reverse=True)
        if config.MAX_SYMBOLS > 0:
            keep = cands[:config.MAX_SYMBOLS]
            if not any(bx == "BTC-USDT" for _, _, bx in keep):
                keep += [x for x in cands if x[2] == "BTC-USDT"]
            cands = keep
        self.map = {s: bx for _, s, bx in cands}
        if "BTCUSDT" not in self.map and "BTC-USDT" in contracts:
            self.map["BTCUSDT"] = "BTC-USDT"
        return list(self.map.values())

    def liquidity(self, bx_qv: Dict[str, float]) -> Dict[str, bool]:
        return {bx: self.qv.get(s, 0) >= config.MIN_LIQ_24H_M * 1e6
                and bx_qv.get(bx, 0) >= config.MIN_BINGX_LIQ_24H_M * 1e6 for s, bx in self.map.items()}

    async def refresh_volume(self):
        async with self._client(20) as c:
            self.qv = await self._tickers(c)

    # ---------------------------------------------------------------- histórico
    async def _klines(self, c, sym, interval, limit) -> List[Bar]:
        for attempt in range(4):
            await self.pace.wait()
            try:
                r = await c.get("/fapi/v1/klines", params={"symbol": sym, "interval": interval, "limit": limit})
                if r.status_code in (429, 418):
                    await asyncio.sleep(5 * (attempt + 1))
                    continue
                r.raise_for_status()
                return [Bar(k[0], k[1], k[2], k[3], k[4], k[5], k[7], k[10]) for k in r.json()]
            except httpx.HTTPError:
                await asyncio.sleep(1 + attempt)
        raise RuntimeError(f"klines {sym} {interval}")

    async def seed_all(self, market: Market):
        sem = asyncio.Semaphore(4)
        async with self._client(20) as c:
            async def one(sym, bx):
                sd = market.get(bx)
                async with sem:
                    try:
                        now = int((time.time() - self.clock_off) * 1000)
                        m1 = await self._klines(c, sym, "1m", 60)
                        m5 = await self._klines(c, sym, "5m", 300)
                        h1 = await self._klines(c, sym, "1h", 24 * config.RVOL_DAYS + 4)
                        d1 = await self._klines(c, sym, "1d", 40)
                        sd.seed(_closed(m1, MIN, now), _closed(m5, M5, now), _closed(h1, H1, now),
                                _closed(d1, D1, now))
                    except Exception as e:
                        log.warning("Sin histórico para %s: %s", sym, e)
            await asyncio.gather(*(one(s, bx) for s, bx in self.map.items()))

    # ---------------------------------------------------------------- tiempo real
    async def _watch(self, group: List[str]):
        url = f"{config.BINANCE_FWS}/stream?streams=" + "/".join(f"{s.lower()}@kline_1m" for s in group)
        backoff = 3
        while True:
            try:
                async with websockets.connect(url, ping_interval=20, max_size=2 ** 22,
                                              proxy=config.BINANCE_PROXY or True) as ws:
                    log.info("WS Binance conectado (%d streams)", len(group))
                    backoff = 3
                    async for raw in ws:
                        self.msgs += 1
                        try:
                            data = json.loads(raw).get("data", {})
                            k = data.get("k")
                            if not k:
                                continue
                            bx = self.map.get(k["s"])
                            if bx and self.on_bar:
                                bar = Bar(k["t"], k["o"], k["h"], k["l"], k["c"], k["v"], k["q"], k["Q"])
                                self.on_bar(bx, bar, bool(k["x"]), data.get("E"))
                        except Exception:
                            log.exception("Error procesando mensaje WS Binance (se ignora)")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("WS Binance caído (%s). Reintento en %ds", e, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)

    async def run(self):
        syms = list(self.map)
        n = config.STREAMS_PER_CONN
        await asyncio.gather(*(self._watch(syms[i:i + n]) for i in range(0, len(syms), n)))

    def lag(self, event_ms: Optional[int], now: float) -> float:
        if not event_ms:
            return 0.0
        return max(0.0, now - event_ms / 1000 - self.clock_off)


class BingXFeed:
    name = "BingX (respaldo)"
    taker_real = False

    def __init__(self, client):
        self.c = client
        self.on_bar: Optional[OnBar] = None
        self.syms: List[str] = []
        self.msgs = 0
        self.pace = Pace(5)
        self.last: Dict[str, Bar] = {}
        self.qv: Dict[str, float] = {}

    async def universe(self, contracts: Dict[str, Dict], bx_qv: Dict[str, float]) -> List[str]:
        self.qv = dict(bx_qv)
        thr = max(config.MIN_LIQ_24H_M, config.MIN_BINGX_LIQ_24H_M) * 1e6 * 0.5
        cands = sorted(((bx_qv.get(s, 0), s) for s, info in contracts.items()
                        if s.endswith("-USDT") and str(info.get("status")) == "1" and s not in config.EXCLUDE
                        and (bx_qv.get(s, 0) >= thr or s == "BTC-USDT")), reverse=True)
        if config.MAX_SYMBOLS > 0:
            keep = cands[:config.MAX_SYMBOLS]
            if not any(s == "BTC-USDT" for _, s in keep):
                keep += [x for x in cands if x[1] == "BTC-USDT"]
            cands = keep
        self.syms = [s for _, s in cands]
        return self.syms

    def liquidity(self, bx_qv: Dict[str, float]) -> Dict[str, bool]:
        self.qv = dict(bx_qv)
        thr = max(config.MIN_LIQ_24H_M, config.MIN_BINGX_LIQ_24H_M) * 1e6
        return {s: bx_qv.get(s, 0) >= thr for s in self.syms}

    async def refresh_volume(self):
        pass

    @staticmethod
    def _bar(k: Dict) -> Bar:
        o, h, l, c, v = (float(k[x]) for x in ("open", "high", "low", "close", "volume"))
        q = v * (h + l + c) / 3
        return Bar(int(k["time"]), o, h, l, c, v, q, approx_taker(o, h, l, c, q))

    async def _klines(self, sym, interval, limit) -> List[Bar]:
        for attempt in range(4):
            await self.pace.wait()
            try:
                return [self._bar(k) for k in await self.c.klines(sym, interval, limit)]
            except Exception:
                await asyncio.sleep(2 + 2 * attempt)
        raise RuntimeError(f"klines {sym} {interval}")

    async def seed_all(self, market: Market):
        sem = asyncio.Semaphore(3)

        async def one(sym):
            sd = market.get(sym)
            sd.taker_real = False
            async with sem:
                try:
                    now = int(time.time() * 1000) + self.c.offset
                    m1 = await self._klines(sym, "1m", 60)
                    m5 = await self._klines(sym, "5m", 300)
                    h1 = await self._klines(sym, "1h", 24 * config.RVOL_DAYS + 4)
                    d1 = await self._klines(sym, "1d", 40)
                    sd.seed(_closed(m1, MIN, now), _closed(m5, M5, now), _closed(h1, H1, now), _closed(d1, D1, now))
                except Exception as e:
                    log.warning("Sin histórico para %s: %s", sym, e)
        await asyncio.gather(*(one(s) for s in self.syms))

    def _handle(self, msg: Dict):
        dt = str(msg.get("dataType") or "")
        if "@kline_1m" not in dt:
            return
        sym = dt.split("@")[0]
        d = msg.get("data")
        items = [d.get("K", d)] if isinstance(d, dict) else (d if isinstance(d, list) else [])
        for k in items:
            t = k.get("t") if k.get("t") is not None else k.get("T")
            if t is None:
                continue
            t = int(t) // MIN * MIN
            o, h, l, c, v = (float(k[x]) for x in ("o", "h", "l", "c", "v"))
            q = v * (h + l + c) / 3
            bar = Bar(t, o, h, l, c, v, q, approx_taker(o, h, l, c, q))
            prev = self.last.get(sym)
            if prev is not None and t < prev.t:
                continue
            if prev is not None and t > prev.t and self.on_bar:
                self.on_bar(sym, prev, True, None)          # el minuto anterior ha cerrado
            self.last[sym] = bar
            if self.on_bar:
                self.on_bar(sym, bar, False, None)

    async def _watch(self, group: List[str]):
        backoff = 3
        while True:
            try:
                async with websockets.connect(config.BINGX_WS, ping_interval=None, max_size=2 ** 22) as ws:
                    for s in group:
                        await ws.send(json.dumps({"id": uuid.uuid4().hex, "reqType": "sub",
                                                  "dataType": f"{s}@kline_1m"}))
                        await asyncio.sleep(0.02)
                    log.info("WS BingX conectado (%d suscripciones)", len(group))
                    backoff = 3
                    async for raw in ws:
                        try:
                            text = gzip.decompress(raw).decode() if isinstance(raw, bytes) else raw
                        except Exception:
                            text = raw.decode(errors="ignore") if isinstance(raw, bytes) else str(raw)
                        if text == "Ping" or text.lower() == "ping":
                            await ws.send("Pong")
                            continue
                        self.msgs += 1
                        try:
                            self._handle(json.loads(text))
                        except Exception:
                            log.exception("Error procesando mensaje WS BingX (se ignora)")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("WS BingX caído (%s). Reintento en %ds", e, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)

    async def run(self):
        n = config.BINGX_SUBS_PER_CONN
        await asyncio.gather(*(self._watch(self.syms[i:i + n]) for i in range(0, len(self.syms), n)))

    def lag(self, event_ms: Optional[int], now: float) -> float:
        return 0.0
