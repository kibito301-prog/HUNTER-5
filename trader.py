"""Ejecución y gestión de posiciones en BingX (dinero real solo con LIVE_TRADING=YES).

Flujo de una señal (todo en paralelo para minimizar latencia):
  Binance 1m (scanner) -> [precio BingX | libro BingX | contexto 5m+1h Binance | equity en caché]
  -> filtros (divergencia, confluencia, spread, slippage, riesgo) -> UNA orden MARKET con SL y TP adjuntos
  -> verificación del SL en BingX -> gestión (breakeven, trailing, stall, time stop).
El SL vive en el servidor de BingX: si el bot se cae, la posición sigue protegida.
"""
import asyncio
import collections
import logging
import time
from typing import Dict

import httpx

import config
from bingx_client import BingXClient, BingXError, BingXUnknown
from notifier import Notifier
from risk_manager import Position, RiskManager, book_cost

log = logging.getLogger("trader")


def parse_pos(p: dict):
    amt = float(p.get("positionAmt") or 0)
    if abs(amt) <= 0:
        return None
    side = p.get("positionSide")
    direction = side if side in ("LONG", "SHORT") else ("LONG" if amt > 0 else "SHORT")
    return p["symbol"], direction, abs(amt), float(p.get("avgPrice") or 0)


class Trader:
    def __init__(self, client: BingXClient, notifier: Notifier, binance):
        self.c, self.n, self.bn = client, notifier, binance
        self.risk = RiskManager()
        self.contracts: Dict[str, dict] = {}
        self.hedge = True
        self.positions: Dict[str, Position] = {}
        self.pending = set()
        self.foreign = set()                    # posiciones en la cuenta que NO gestiona el bot
        self.lock = asyncio.Lock()
        self.prepared = set()
        self.stats = collections.Counter()
        self._eq = (0.0, 0.0)                   # (equity, timestamp)
        self._halt_alerted = False
        self._pause_alerted = False

    # ------------------------------------------------------------ utilidades
    def ps(self, direction: str) -> str:
        return direction if self.hedge else "BOTH"

    def _pp(self, sym: str) -> int:
        return int(self.contracts[sym].get("pricePrecision", 4) or 4)

    def rp(self, sym: str, price: float) -> float:
        return round(price, self._pp(sym))

    async def equity(self) -> float:
        b = await self.c.balance()
        eq = float(b.get("equity") or b.get("balance"))
        self._eq = (eq, time.time())
        return eq

    async def equity_cached(self, max_age: float = 12.0) -> float:
        if not config.BINGX_API_KEY:
            return 100.0
        if time.time() - self._eq[1] < max_age and self._eq[0] > 0:
            return self._eq[0]
        return await self.equity()

    def mode_label(self) -> str:
        if config.LIVE_TRADING:
            return "DEMO (dinero virtual)" if config.DEMO_ACCOUNT else "DINERO REAL"
        return "SIMULACIÓN"

    async def startup(self):
        self.contracts = await self.c.contracts()
        if config.BINGX_API_KEY:
            self.hedge = await self.c.hedge_mode()
            eq = await self.equity()
            self.risk.update_equity(eq)
            await self._check_halt()
            await self.sync_positions()
        log.info("Modo posición: %s | equity=%.2f | %s", "HEDGE" if self.hedge else "ONE-WAY",
                 self.risk.equity, self.mode_label())

    def _n_open(self) -> int:
        n = len(self.positions) + len(self.pending)
        return n + len(self.foreign) if config.COUNT_FOREIGN else n

    async def _check_halt(self):
        """Avisa por Telegram (una vez) cuando el kill-switch diario o la pausa se activan."""
        r = self.risk
        if r.halted_day and not self._halt_alerted:
            self._halt_alerted = True
            await self.n.send(
                f"⛔ Límite de pérdida diaria: equity {r.equity:.2f} vs inicio del día {r.day_start_equity:.2f} "
                f"(máx -{config.DAILY_LOSS_PCT}%). Sin nuevas entradas hasta las 00:00 UTC.\n"
                f"Ojo: un retiro/transferencia desde futuros cuenta como pérdida.")
        elif not r.halted_day:
            self._halt_alerted = False
        paused = time.time() < r.paused_until
        if paused and not self._pause_alerted:
            self._pause_alerted = True
            await self.n.send(f"⏸ Pausa de {config.PAUSE_MIN} min por {config.MAX_CONSEC_LOSSES} pérdidas seguidas.")
        elif not paused:
            self._pause_alerted = False

    def _reject_risk(self, sig, why: str):
        self.stats["why_" + why] += 1
        extra = (f" [{len(self.positions)} bot, {len(self.foreign)} ajenas, {len(self.pending)} pendientes]"
                 if why == "máx posiciones" else "")
        return self._reject(sig, "riesgo", why + extra)

    # ------------------------------------------------------------ entrada
    async def on_signal(self, sig):
        self.stats["signals"] += 1
        try:
            await self._handle(sig)
        except Exception as e:
            log.exception("Error procesando señal %s", sig.symbol)
            await self.n.send(f"⚠️ Error en señal {sig.symbol}: {e}")

    def _reject(self, sig, key: str, why: str):
        self.stats["rej_" + key] += 1
        log.info("%s %s descartada [%s]: %s", sig.symbol, sig.direction, key, why)

    async def _handle(self, sig):
        sym = sig.symbol
        if time.time() - sig.ts > config.MAX_QUEUE_AGE_S:
            return self._reject(sig, "obsoleta", "esperó turno demasiado")
        info = self.contracts.get(sym)
        if not info or str(info.get("status")) != "1" or str(info.get("apiStateOpen")).lower() == "false":
            return self._reject(sig, "contrato", "no operable en BingX")
        if sym in self.positions or sym in self.pending or sym in self.foreign:
            return self._reject(sig, "ya_abierta", "ya hay posición/orden en ese par")
        ok, why = self.risk.can_open(sym, self._n_open())
        if not ok:
            return self._reject_risk(sig, why)
        self.pending.add(sym)
        try:
            await self._enter(sig, info)
        finally:
            self.pending.discard(sym)

    async def _enter(self, sig, info):
        sym, d = sig.symbol, sig.direction
        t0 = time.time()
        smart_on = config.SMART_MODE != "off"

        async def _noctx():
            return None

        px, book, ctx, eq = await asyncio.gather(
            self.c.price(sym), self.c.depth(sym, 20),
            self.bn.context(sig.binance_symbol, d) if smart_on else _noctx(),
            self.equity_cached(), return_exceptions=True)
        for name, v in (("precio", px), ("libro", book), ("contexto", ctx), ("equity", eq)):
            if isinstance(v, Exception):
                return self._reject(sig, "datos", f"fallo al obtener {name}: {v}")

        div = abs(px - sig.price) / sig.price
        if div > config.MAX_PRICE_DIVERGENCE:
            return self._reject(sig, "divergencia", f"BingX {px} vs Binance {sig.price} ({div * 100:.2f}%)")
        if time.time() - sig.ts > config.MAX_QUEUE_AGE_S:
            return self._reject(sig, "obsoleta", "tardé demasiado en reunir datos")

        sl_pct = None
        if smart_on:
            if ctx.veto:
                return self._reject(sig, "smart_veto", ctx.veto)
            if ctx.score < config.MIN_SCORE:
                return self._reject(sig, "smart_score", f"{ctx.summary()} < mínimo {config.MIN_SCORE}")
            sl_pct = self.risk.sl_pct(ctx.atr, px)
            sl_pct = min(max(sl_pct, ctx.struct_pct), config.SL_MAX_PCT / 100)   # stop tras estructura, con tope
        else:
            sl_pct = config.SL_FALLBACK_PCT / 100

        self.risk.update_equity(eq)
        await self._check_halt()
        info_sized = self.risk.size(eq, px, sl_pct, info)
        if not info_sized:
            return self._reject(sig, "tamano", "inviable (mínimo del contrato / margen)")
        qty, notional, risk_usdt = info_sized

        cost = book_cost(book, d, notional * 2)
        if not cost:
            return self._reject(sig, "libro", "sin profundidad para el tamaño")
        spread, slip, _ = cost
        if spread > config.MAX_SPREAD:
            return self._reject(sig, "spread", f"{spread * 100:.3f}%")
        if slip > config.MAX_SLIPPAGE:
            return self._reject(sig, "slippage", f"{slip * 100:.3f}%")

        pp = self._pp(sym)
        sl_px = self.risk.sl_price(px, d, sl_pct)
        tp_px = self.risk.tp_price(px, d, px * sl_pct)
        sl_s = f"{sl_px:.{pp}f}"
        tp_s = f"{tp_px:.{pp}f}" if tp_px else None
        slf = float(sl_s)
        valid = (slf < px) if d == "LONG" else (slf > px)
        if not valid or abs(slf - sl_px) > abs(px - sl_px) * 0.25:
            return self._reject(sig, "precision", f"el redondeo del contrato distorsiona el SL ({sl_s})")
        stop_loss = '{"type":"STOP_MARKET","stopPrice":%s,"workingType":"MARK_PRICE"}' % sl_s
        take_profit = ('{"type":"TAKE_PROFIT_MARKET","stopPrice":%s,"workingType":"MARK_PRICE"}' % tp_s) if tp_s else None

        side = "BUY" if d == "LONG" else "SELL"
        plan = (f"{d} {sym} qty={qty} ~{notional:.1f} USDT | riesgo≈{risk_usdt:.2f} | SL {sl_pct * 100:.2f}%"
                + (f" | TP {tp_s}" if tp_s else "") + "\n"
                f"vol {sig.ratio:.1f}x · taker {sig.taker * 100:.0f}% · mov {sig.move * 100:+.2f}% · "
                f"lag Binance {sig.lag * 1000:.0f}ms"
                + (f"\nconfluencia {ctx.summary()}" if smart_on else ""))

        # ---------------- simulación ----------------
        if not config.LIVE_TRADING:
            if config.BINGX_API_KEY:
                try:
                    await self.c.test_order(sym, side, self.ps(d), "MARKET", qty,
                                            stop_loss=stop_loss, take_profit=take_profit)
                    plan += "\n✅ orden de prueba válida en BingX (con SL/TP)"
                except BingXError as e:
                    plan += f"\n❌ orden de prueba rechazada: {e.msg}"
            self.stats["sim"] += 1
            await self.n.send(f"📝 [SIMULACIÓN] {plan}")
            self.risk.last_trade[sym] = time.time()
            return

        # ---------------- ejecución real ----------------
        async with self.lock:
            ok, why = self.risk.can_open(sym, self._n_open() - 1)
            if not ok:
                return self._reject_risk(sig, why)
            if not await self._prepare(sym, d):
                return self._reject(sig, "margen", "no pude fijar margen aislado/apalancamiento")
            self.risk.mark_owned(sym)
            unknown = False
            try:
                await self.c.order(sym, side, self.ps(d), "MARKET", qty, stop_loss=stop_loss, take_profit=take_profit)
            except BingXUnknown as e:
                unknown = True
                log.error("Orden sin respuesta clara %s: %s", sym, e)
            except BingXError as e:
                self.risk.unmark_owned(sym)
                await self.n.send(f"❌ Entrada rechazada {sym}: {e.msg}")
                return
            except httpx.HTTPError as e:
                unknown = True
                log.error("Timeout en entrada %s: %s", sym, e)

            got = await self._await_position(sym, d, tries=24 if unknown else 10)
            if not got:
                await self.n.send(f"⚠️ {sym}: orden enviada pero no veo posición"
                                  f"{' (sin respuesta de BingX)' if unknown else ''}. Revisa BingX; "
                                  f"el sincronizador la adoptará si aparece.")
                return
            self.risk.count_trade()
            entry, real_qty = got
            r = abs(entry - slf)
            if r < entry * 0.002:
                r = entry * sl_pct
            pos = Position(sym, d, entry, real_qty, slf, r, tp=float(tp_s) if tp_s else 0.0)
            self.positions[sym] = pos
            self.stats["entries"] += 1
            if not await self._bind_brackets(pos):
                return
        await self.n.send(f"🚀 {self.mode_label()} · {plan}\nentrada {entry} · señal→orden {time.time() - t0:.2f}s")

    async def _prepare(self, sym: str, d: str) -> bool:
        key = (sym, d)
        if key in self.prepared:
            return True
        maxlev = int(self.contracts[sym].get("maxLongLeverage" if d == "LONG" else "maxShortLeverage", 0) or 0)
        lev = min(config.LEVERAGE, maxlev) if maxlev else config.LEVERAGE
        try:
            await self.c.set_margin_type(sym, "ISOLATED")
        except BingXError as e:
            log.debug("marginType %s: %s (puede estar ya en ISOLATED)", sym, e.msg)
        try:
            mt = await self.c.get_margin_type(sym)
            if mt and mt != "ISOLATED":
                log.error("%s está en margen %s, no ISOLATED: no opero este par", sym, mt)
                return False
        except Exception as e:
            log.debug("get_margin_type %s: %s", sym, e)
        for side in ([d] if self.hedge else ["BOTH", d]):
            try:
                await self.c.set_leverage(sym, side, lev)
                self.prepared.add(key)
                return True
            except BingXError as e:
                log.warning("leverage %s %s: %s", sym, side, e.msg)
        return False

    async def prewarm(self, symbols=None):
        """Fija margen aislado + apalancamiento en segundo plano: la 1ª señal no paga esas llamadas.
        Salta los pares con posición abierta (propia o ajena): no se toca su apalancamiento."""
        for sym in sorted(symbols if symbols else self.contracts):
            if sym in self.positions or sym in self.foreign or sym in self.pending:
                continue
            if sym in self.contracts and sym.endswith("-USDT"):
                for d in (("LONG", "SHORT") if config.ALLOW_SHORT else ("LONG",)):
                    try:
                        await self._prepare(sym, d)
                    except Exception as e:
                        log.debug("prewarm %s: %s", sym, e)
                    await asyncio.sleep(0.4)

    async def _await_position(self, sym: str, d: str, tries: int = 10):
        for _ in range(tries):
            await asyncio.sleep(0.3)
            try:
                for p in await self.c.positions(sym):
                    parsed = parse_pos(p)
                    if parsed and parsed[0] == sym and parsed[1] == d and parsed[3] > 0:
                        return parsed[3], parsed[2]
            except Exception as e:
                log.warning("positions: %s", e)
        return None

    # ------------------------------------------------------------ protección
    async def _stop_order(self, pos: Position, otype: str, price: float) -> str:
        side = "SELL" if pos.direction == "LONG" else "BUY"
        resp = await self.c.order(
            pos.symbol, side, self.ps(pos.direction), otype, pos.qty,
            stop_price=self.rp(pos.symbol, price), working_type="MARK_PRICE",
            reduce_only=None if self.hedge else True)
        return str((resp.get("order") or resp).get("orderId"))

    async def _bind_brackets(self, pos: Position) -> bool:
        """Localiza el SL/TP adjuntos a la orden. Si el SL no existe, lo coloca; si no puede, cierra."""
        for _ in range(5):
            await asyncio.sleep(0.4)
            try:
                orders = await self.c.open_orders(pos.symbol)
            except Exception as e:
                log.warning("open_orders %s: %s", pos.symbol, e)
                continue
            for o in orders:
                if o.get("positionSide") not in (pos.direction, "BOTH"):
                    continue
                t = str(o.get("type", "")).upper()
                if t in ("STOP_MARKET", "STOP"):
                    pos.sl_order_id = str(o.get("orderId"))
                    try:
                        pos.sl = float(o.get("stopPrice") or pos.sl)
                    except (TypeError, ValueError):
                        pass
                elif t.startswith("TAKE_PROFIT"):
                    pos.tp_order_id = str(o.get("orderId"))
            if pos.sl_order_id:
                log.info("SL confirmado en BingX para %s @ %s", pos.symbol, pos.sl)
                return True
        log.error("SL adjunto NO encontrado en %s: coloco uno explícito", pos.symbol)
        for attempt in range(3):
            try:
                pos.sl_order_id = await self._stop_order(pos, "STOP_MARKET", pos.sl)
                break
            except Exception as e:
                log.error("SL explícito %s intento %d: %s", pos.symbol, attempt + 1, e)
                await asyncio.sleep(0.4)
        else:
            await self.n.send(f"🛑 {pos.symbol}: no pude confirmar/colocar el SL. CIERRO la posición por seguridad.")
            await self._close_market(pos, "sin SL")
            return False
        if pos.tp and not pos.tp_order_id:
            try:
                pos.tp_order_id = await self._stop_order(pos, "TAKE_PROFIT_MARKET", pos.tp)
            except Exception as e:
                log.warning("TP no colocado %s: %s (sigue con trailing)", pos.symbol, e)
        return True

    async def _close_market(self, pos: Position, reason: str):
        side = "SELL" if pos.direction == "LONG" else "BUY"
        closed = False
        for _ in range(3):
            try:
                await self.c.order(pos.symbol, side, self.ps(pos.direction), "MARKET", pos.qty,
                                   reduce_only=None if self.hedge else True)
                closed = True
                break
            except Exception as e:
                log.error("Cierre %s: %s", pos.symbol, e)
                await asyncio.sleep(0.5)
        if not closed:
            try:
                still = any((p := parse_pos(x)) and p[0] == pos.symbol and p[1] == pos.direction
                            for x in await self.c.positions(pos.symbol))
            except Exception:
                still = True
            if still:
                if not pos.close_alerted:
                    pos.close_alerted = True
                    await self.n.send(f"🚨 NO pude cerrar {pos.symbol} ({reason}). Sigo reintentando; revisa BingX.")
                return
        try:
            await self.c.cancel_all(pos.symbol)
        except Exception:
            pass
        await self._finish(pos, reason)

    async def _finish(self, pos: Position, reason: str):
        try:
            px = await self.c.price(pos.symbol)
        except Exception:
            px = pos.last_price or pos.entry
        sign = 1 if pos.direction == "LONG" else -1
        fees = pos.qty * pos.entry * config.TAKER_FEE_PCT / 100 * 2
        pnl = (px - pos.entry) * pos.qty * sign - fees
        self.positions.pop(pos.symbol, None)
        self.risk.unmark_owned(pos.symbol)
        self.risk.on_close(pos.symbol, pnl)
        self.stats["closed"] += 1
        try:
            self.risk.update_equity(await self.equity())
            await self._check_halt()
        except Exception:
            pass
        await self.n.send(f"{'✅' if pnl >= 0 else '🔻'} Cerrada {pos.direction} {pos.symbol} ({reason})\n"
                          f"entrada {pos.entry} → ~{px} | PnL≈{pnl:+.2f} USDT | equity {self.risk.equity:.2f}")

    # ------------------------------------------------------------ gestión
    async def sync_positions(self):
        exch = {}
        for p in await self.c.positions():
            parsed = parse_pos(p)
            if parsed:
                exch[parsed[0]] = parsed
        for sym, pos in list(self.positions.items()):
            if sym not in exch:
                try:
                    await self.c.cancel_all(sym)
                except Exception:
                    pass
                await self._finish(pos, "SL/TP ejecutado")
            else:
                pos.qty = exch[sym][2]
        foreign = set()
        for sym, (s, d, qty, avg) in exch.items():
            if sym in self.positions or sym in self.pending:
                continue
            owned = sym in self.risk.owned
            if avg <= 0 or sym not in self.contracts:
                continue
            if config.ADOPT_MODE == "all" or (config.ADOPT_MODE == "bot" and owned):
                await self._adopt(sym, d, qty, avg, self.risk.owned.get(sym))
            else:
                foreign.add(sym)
        self.foreign = foreign
        now = time.time()
        for sym, ts in list(self.risk.owned.items()):       # órdenes que nunca llegaron a abrirse
            if sym not in exch and sym not in self.positions and sym not in self.pending and now - ts > 120:
                self.risk.unmark_owned(sym)

    async def _adopt(self, sym: str, d: str, qty: float, avg: float, opened=None):
        sl_id = tp_id = None
        sl = None
        try:
            for o in await self.c.open_orders(sym):
                if o.get("positionSide") not in (d, "BOTH"):
                    continue
                t = str(o.get("type", "")).upper()
                if t in ("STOP_MARKET", "STOP"):
                    sl, sl_id = float(o.get("stopPrice")), str(o.get("orderId"))
                elif t.startswith("TAKE_PROFIT"):
                    tp_id = str(o.get("orderId"))
        except Exception as e:
            log.warning("open_orders %s: %s", sym, e)
        pct = config.SL_FALLBACK_PCT / 100
        loss_side = sl is not None and ((d == "LONG" and sl < avg) or (d == "SHORT" and sl > avg))
        r = abs(avg - sl) if loss_side else avg * pct
        pos = Position(sym, d, avg, qty, sl or self.risk.sl_price(avg, d, pct), r, sl_id, tp_id)
        if opened:
            pos.opened = opened
        self.positions[sym] = pos
        await self.n.send(f"🔁 Posición adoptada: {d} {sym} qty {qty} @ {avg}")
        if not sl_id:
            for attempt in range(3):
                try:
                    pos.sl_order_id = await self._stop_order(pos, "STOP_MARKET", pos.sl)
                    break
                except Exception as e:
                    log.error("SL adopción %s: %s", sym, e)
                    await asyncio.sleep(0.4)
            else:
                await self.n.send(f"🛑 {sym}: adoptada sin SL y no pude ponerlo. CIERRO por seguridad.")
                await self._close_market(pos, "adoptada sin SL")

    async def _move_sl(self, pos: Position, new_sl: float):
        if time.time() - pos.last_sl_try < config.SL_RETRY_S:
            return
        pos.last_sl_try = time.time()
        old, saved = pos.sl_order_id, pos.sl
        try:
            new_id = await self._stop_order(pos, "STOP_MARKET", new_sl)        # primero el nuevo...
        except Exception as e:
            log.warning("SL nuevo %s rechazado (%s). Pruebo cancelar el viejo primero", pos.symbol, e)
            if not old:
                return
            try:
                await self.c.cancel_order(pos.symbol, old)
            except Exception as e2:
                log.warning("cancel SL viejo %s: %s", pos.symbol, e2)
                return
            try:
                pos.sl_order_id = await self._stop_order(pos, "STOP_MARKET", new_sl)
                pos.sl = new_sl
            except Exception as e3:
                log.error("SL %s: no pude colocar el nuevo; restauro el anterior (%s)", pos.symbol, e3)
                try:
                    pos.sl_order_id = await self._stop_order(pos, "STOP_MARKET", saved)
                except Exception:
                    pos.sl_order_id = None
            return
        pos.sl, pos.sl_order_id = new_sl, new_id
        if old:                                                                  # ...luego cancelo el viejo
            try:
                await self.c.cancel_order(pos.symbol, old)
            except Exception as e:
                log.warning("cancel SL viejo %s: %s", pos.symbol, e)
        log.info("SL %s -> %s", pos.symbol, self.rp(pos.symbol, new_sl))

    async def _ensure_sl(self, pos: Position):
        if pos.sl_order_id or time.time() - pos.last_sl_try < config.SL_RETRY_S:
            return
        pos.last_sl_try = time.time()
        try:
            pos.sl_order_id = await self._stop_order(pos, "STOP_MARKET", pos.sl)
            log.info("SL recolocado %s @ %s", pos.symbol, self.rp(pos.symbol, pos.sl))
        except Exception as e:
            log.error("No pude recolocar SL %s: %s (el SL por software sigue activo)", pos.symbol, e)

    async def manage_loop(self):
        last_sync = 0.0
        while True:
            await asyncio.sleep(config.MANAGE_INTERVAL)
            try:
                async with self.lock:
                    now = time.time()
                    if now - last_sync >= (5 if self.positions else 30):
                        last_sync = now
                        await self.sync_positions()
                        if not self.positions and config.BINGX_API_KEY:
                            self.risk.update_equity(await self.equity())
                            await self._check_halt()
                    for pos in list(self.positions.values()):
                        px = await self.c.price(pos.symbol)
                        pos.last_price = px
                        long = pos.direction == "LONG"
                        if (long and px <= pos.sl * 0.997) or (not long and px >= pos.sl * 1.003):
                            await self._close_market(pos, "SL por software")
                            continue
                        age = now - pos.opened
                        if config.TIME_STOP_MIN and age > config.TIME_STOP_MIN * 60:
                            await self._close_market(pos, "time stop")
                            continue
                        if config.STALL_EXIT_MIN and age > config.STALL_EXIT_MIN * 60:
                            pos.extreme = max(pos.extreme, px) if long else min(pos.extreme, px)
                            gain = (pos.extreme - pos.entry) if long else (pos.entry - pos.extreme)
                            if gain < config.STALL_MIN_R * pos.r_dist:
                                await self._close_market(pos, f"sin continuidad ({config.STALL_EXIT_MIN} min)")
                                continue
                        await self._ensure_sl(pos)
                        new_sl = self.risk.next_stop(pos, px)
                        if new_sl:
                            await self._move_sl(pos, new_sl)
            except Exception as e:
                log.error("manage_loop: %s", e)
