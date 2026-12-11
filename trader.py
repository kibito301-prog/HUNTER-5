"""Ejecución y gestión de posiciones en BingX (dinero real solo con LIVE_TRADING=YES)."""
import asyncio
import collections
import logging
import secrets
import time
from typing import Dict, Optional, Tuple

import httpx

import config
from bingx_client import BingXClient, BingXError, order_id_of
from notifier import Notifier
from risk_manager import Position, RiskManager, book_cost, mid_price

log = logging.getLogger("trader")


def parse_pos(p: dict):
    amt = float(p.get("positionAmt") or 0)
    if abs(amt) <= 0:
        return None
    side = p.get("positionSide")
    direction = side if side in ("LONG", "SHORT") else ("LONG" if amt > 0 else "SHORT")
    return p["symbol"], direction, abs(amt), float(p.get("avgPrice") or 0)


class Trader:
    def __init__(self, client: BingXClient, notifier: Notifier):
        self.c, self.n = client, notifier
        self.risk = RiskManager()
        self.contracts: Dict[str, dict] = {}
        self.hedge = True
        self.positions: Dict[str, Position] = {}
        self.lock = asyncio.Lock()
        self.prepared = set()
        self.margin_set = set()
        self.stats = collections.Counter()
        self.equity_ts = 0.0
        self.avail_margin: Optional[float] = None
        self.lat = collections.deque(maxlen=50)
        self.missing = collections.Counter()
        self.has_keys = bool(config.BINGX_API_KEY and config.BINGX_API_SECRET)
        self.live = config.LIVE_TRADING and self.has_keys
        self.own_entries: Dict[str, float] = {}     # entradas enviadas por el bot (se adoptan siempre)

    # ------------------------------------------------------------ utilidades
    def ps(self, direction: str) -> str:
        return direction if self.hedge else "BOTH"

    def ro(self):
        return None if self.hedge else True          # reduceOnly no se envía en modo hedge

    def rp(self, sym: str, price: float) -> float:
        return round(price, int(float(self.contracts[sym].get("pricePrecision", 4) or 4)))

    @staticmethod
    def _cid() -> str:
        return f"rh{int(time.time() * 1000):x}{secrets.token_hex(3)}"

    async def refresh_equity(self) -> float:
        b = await self.c.balance()
        eq = float(b.get("equity") or b.get("balance") or 0)
        am = b.get("availableMargin")
        self.avail_margin = float(am) if am not in (None, "") else None
        was = self.risk.halted_day
        self.risk.update_equity(eq)
        self.equity_ts = time.time()
        if self.risk.halted_day and not was:
            await self.n.send(f"⛔ Límite de pérdida diaria ({config.DAILY_LOSS_PCT}%) alcanzado: equity {eq:.2f}. "
                              f"No abro más operaciones hasta mañana (00:00 UTC). Las abiertas siguen con su SL.")
        return eq

    def equity(self) -> float:
        return self.risk.equity if self.has_keys else config.SIM_EQUITY

    async def startup(self):
        self.contracts = await self.c.contracts()
        if not self.has_keys:
            self.risk.equity = config.SIM_EQUITY
            return
        self.hedge = await self.c.hedge_mode()
        await self.refresh_equity()
        try:
            fee = await self.c.commission_rate()
            if fee and 0 < fee < 0.01:
                config.TAKER_FEE_PCT = fee * 100
        except Exception as e:
            log.warning("No pude leer la comisión real (%s); uso %.3f%%", e, config.TAKER_FEE_PCT)
        if self.live:
            await self.sync_positions()
        log.info("Modo posición: %s | equity=%.2f | taker %.3f%%", "HEDGE" if self.hedge else "ONE-WAY",
                 self.risk.equity, config.TAKER_FEE_PCT)

    async def warmup(self, symbols):
        """Fija margen aislado + apalancamiento por adelantado: la primera entrada no paga 2 llamadas extra."""
        if not (self.live and config.WARMUP_LEVERAGE):
            return
        dirs = ["LONG"] + (["SHORT"] if (config.ALLOW_SHORT or config.PARABOLIC_SHORT) else [])
        done = 0
        for sym in symbols:
            if sym not in self.contracts:
                continue
            for d in dirs:
                if (sym, self.ps(d)) not in self.prepared:
                    try:
                        if await self._prepare(sym, d):
                            done += 1
                    except Exception as e:
                        log.debug("warmup %s: %s", sym, e)
                    await asyncio.sleep(0.6)
        log.info("Warmup de apalancamiento completado (%d ajustes)", done)

    async def _prepare(self, sym: str, d: str) -> bool:
        side = self.ps(d)
        if (sym, side) in self.prepared:
            return True
        lev = self.risk.leverage_for(self.contracts[sym], d)
        if sym not in self.margin_set:
            try:
                await self.c.set_margin_type(sym, "ISOLATED")
            except BingXError as e:
                log.info("marginType %s: %s (puede estar ya en ISOLATED)", sym, e.msg)
            self.margin_set.add(sym)
        for s in ([side] if self.hedge else ["BOTH", d]):
            try:
                await self.c.set_leverage(sym, s, lev)
                self.prepared.add((sym, side))
                return True
            except BingXError as e:
                log.warning("leverage %s %s: %s", sym, s, e.msg)
        return False

    # ------------------------------------------------------------ entrada
    async def on_signal(self, sig):
        self.stats["signals"] += 1
        async with self.lock:
            try:
                await self._handle(sig)
            except Exception as e:
                log.exception("Error procesando señal %s", sig.symbol)
                await self.n.send(f"⚠️ Error en señal {sig.symbol}: {e}")

    def _reject(self, sig, why: str):
        self.stats["rej_" + why.split(" ")[0]] += 1
        log.info("%s %s descartada: %s", sig.symbol, sig.direction, why)

    async def _handle(self, sig):
        sym, d = sig.symbol, sig.direction
        if time.time() - sig.ts > config.MAX_QUEUE_AGE_S:
            return self._reject(sig, "obsoleta (esperó turno demasiado)")
        info = self.contracts.get(sym)
        if not info or str(info.get("status")) != "1" or str(info.get("apiStateOpen")).lower() == "false":
            return self._reject(sig, "contrato no operable")
        if sym in self.positions:
            return self._reject(sig, "ya abierta")
        ok, why = self.risk.can_open(sym, len(self.positions))
        if not ok:
            return self._reject(sig, why)

        t0 = time.time()
        if self.has_keys and t0 - self.equity_ts > config.EQUITY_MAX_AGE_S:
            book, _ = await asyncio.gather(self.c.depth(sym, 20), self.refresh_equity())
        else:
            book = await self.c.depth(sym, 20)
        mid = mid_price(book or {})
        if not mid:
            return self._reject(sig, "libro vacío")
        div = abs(mid - sig.price) / sig.price
        if div > config.MAX_PRICE_DIVERGENCE:
            return self._reject(sig, f"divergencia {div * 100:.2f}% (¿se movió ya o contrato x1000?)")
        ok, why = self.risk.can_open(sym, len(self.positions))
        if not ok:
            return self._reject(sig, why)

        lev = self.risk.leverage_for(info, d)
        sized = self.risk.size(self.equity(), mid, sig.sl_pct, info, lev,
                               self.avail_margin if self.has_keys else None)
        if not sized:
            return self._reject(sig, "tamaño inviable (mínimo del contrato / margen)")
        qty, notional, risk_usdt = sized
        cost = book_cost(book, d, notional * 2)
        if not cost:
            return self._reject(sig, "libro sin profundidad")
        spread, slip, _ = cost
        if spread > config.MAX_SPREAD:
            return self._reject(sig, f"spread {spread * 100:.3f}%")
        if slip > config.MAX_SLIPPAGE:
            return self._reject(sig, f"slippage {slip * 100:.3f}%")

        exp = book_cost(book, d, notional)[2]                       # precio medio esperado
        sl = self.risk.sl_price(exp, d, sig.sl_pct)
        r = abs(exp - sl)
        tp = self.risk.tp_price(exp, d, r)
        side = "BUY" if d == "LONG" else "SELL"
        att_sl = {"type": "STOP_MARKET", "stopPrice": self.rp(sym, sl), "workingType": "MARK_PRICE"}
        att_tp = ({"type": "TAKE_PROFIT_MARKET", "stopPrice": self.rp(sym, tp), "workingType": "MARK_PRICE"}
                  if tp else None)
        tag = "📉 PARABOLIC SHORT" if sig.mode == "PARABOLIC" else d
        plan = (f"{tag} {sym} qty={qty} ~{notional:.1f} USDT x{lev} | riesgo≈{risk_usdt:.2f} USDT | "
                f"SL {self.rp(sym, sl)} TP {self.rp(sym, tp) if tp else '-'}\n{sig.summary()}\n"
                f"spread {spread * 100:.3f}% slip {slip * 100:.3f}% | lag fuente {sig.lag * 1000:.0f}ms")

        if not config.LIVE_TRADING:
            if self.has_keys:
                try:
                    await self.c.test_order(sym, side, self.ps(d), "MARKET", qty, client_order_id=self._cid(),
                                            stop_loss=att_sl if config.ATTACH_SLTP else None,
                                            take_profit=att_tp if config.ATTACH_SLTP else None)
                    plan += "\n✅ orden de prueba válida (con SL/TP adjuntos)"
                except BingXError as e:
                    plan += f"\n❌ orden de prueba: {e.msg}"
            self.stats["sim"] += 1
            self.risk.last_trade[sym] = time.time()
            await self.n.send(f"📝 [SIMULACIÓN] {plan}")
            return

        if not await self._prepare(sym, d):
            return self._reject(sig, "no pude fijar margen aislado/apalancamiento")

        attached = config.ATTACH_SLTP
        cid = self._cid()
        self.own_entries[sym] = time.time()
        try:
            await self.c.order(sym, side, self.ps(d), "MARKET", qty, client_order_id=cid,
                               stop_loss=att_sl if attached else None, take_profit=att_tp if attached else None)
        except BingXError as e:
            if not attached or e.code in (429, 418, 100410):
                await self.n.send(f"❌ Entrada rechazada {sym}: {e.msg}")
                return
            # respuesta con error = la orden NO se ejecutó: reintento sin adjuntos y protejo después
            log.warning("Entrada con SL/TP adjuntos rechazada (%s). Reintento sin adjuntos", e.msg)
            attached, cid = False, self._cid()
            try:
                await self.c.order(sym, side, self.ps(d), "MARKET", qty, client_order_id=cid)
            except BingXError as e2:
                await self.n.send(f"❌ Entrada rechazada {sym}: {e2.msg} (antes: {e.msg})")
                return
            except httpx.HTTPError:
                log.warning("Timeout en entrada %s: verifico posición", sym)
        except httpx.HTTPError:
            log.warning("Timeout en entrada %s: verifico posición y orden %s", sym, cid)

        got = await self._await_position(sym, d, cid)
        if not got:
            await self.n.send(f"⚠️ {sym}: orden enviada pero no veo posición. Revisa BingX; "
                              f"si existe, el sincronizador la adoptará y protegerá.")
            return
        entry, real_qty = got
        r = (entry - sl) if d == "LONG" else (sl - entry)
        pos = Position(sym, d, entry, real_qty, sl, max(r, 0.0), info=sig.summary())
        self.positions[sym] = pos
        self.stats["entries"] += 1
        self.lat.append(time.time() - sig.ts)
        self.risk.last_trade[sym] = time.time()
        if r <= 0:
            await self.n.send(f"🛑 {sym}: la entrada ({entry}) cruzó el SL previsto ({self.rp(sym, sl)}). Cierro.")
            await self._close_market(pos, "deslizamiento atravesó el SL")
            return
        self.risk.remember(pos)
        if attached:
            await self._link_orders(pos)
            if pos.sl_order_id and abs(real_qty - qty) > 1e-12:      # llenado parcial: SL a la cantidad real
                await self._move_sl(pos, pos.sl, force=True)
        if not pos.sl_order_id:
            if not await self._protect(pos):
                return
        elif tp and not pos.tp_order_id:
            try:
                pos.tp_order_id = await self._stop_order(pos, "TAKE_PROFIT_MARKET", tp)
            except Exception as e:
                log.warning("TP no colocado %s: %s (sigue con trailing)", sym, e)
        slip_real = abs(entry - mid) / mid * 100
        await self.n.send(
            f"🚀 {tag} {sym} @ {entry} (desliz. {slip_real:.3f}%)\nqty {real_qty} | SL {self.rp(sym, pos.sl)}"
            + (f" | TP {self.rp(sym, tp)}" if tp else "")
            + f" | SL {'adjunto' if attached and pos.sl_order_id else 'colocado aparte'}\n{plan}\n"
              f"latencia señal→posición {time.time() - sig.ts:.2f}s (BingX RTT {self.c.rtt():.0f}ms)")

    async def _await_position(self, sym: str, d: str, cid: Optional[str] = None):
        for i in range(14):
            await asyncio.sleep(0.25 if i < 4 else 0.4)
            try:
                for p in await self.c.positions(sym):
                    parsed = parse_pos(p)
                    if parsed and parsed[0] == sym and parsed[1] == d and parsed[3] > 0:
                        return parsed[3], parsed[2]
            except Exception as e:
                log.warning("positions: %s", e)
            if cid and i == 4:
                try:
                    o = await self.c.query_order(sym, client_order_id=cid)
                    if str(o.get("status", "")).upper() in ("FAILED", "CANCELLED", "CANCELED", "EXPIRED"):
                        log.warning("Orden %s %s: %s", cid, sym, o.get("status"))
                        return None
                except Exception as e:
                    log.info("query_order %s: %s", cid, e)
        return None

    # ------------------------------------------------------------ protección
    async def _stop_order(self, pos: Position, otype: str, price: float) -> str:
        side = "SELL" if pos.direction == "LONG" else "BUY"
        resp = await self.c.order(pos.symbol, side, self.ps(pos.direction), otype, pos.qty,
                                  stop_price=self.rp(pos.symbol, price), working_type="MARK_PRICE",
                                  reduce_only=self.ro())
        oid = order_id_of(resp)
        if not oid:
            raise BingXError("noid", f"respuesta sin orderId: {str(resp)[:100]}", "order")
        return oid

    def _my_orders(self, pos: Position, orders):
        ps = self.ps(pos.direction)
        sls, tps = [], []
        for o in orders:
            if o.get("symbol", pos.symbol) != pos.symbol or o.get("positionSide") not in (ps, "BOTH"):
                continue
            close_side = "SELL" if pos.direction == "LONG" else "BUY"
            if o.get("side") and o.get("side") != close_side:
                continue
            if o.get("type") == "STOP_MARKET":
                sls.append(o)
            elif o.get("type") == "TAKE_PROFIT_MARKET":
                tps.append(o)
        return sls, tps

    async def _link_orders(self, pos: Position):
        """Localiza los SL/TP adjuntos a la entrada."""
        for _ in range(4):
            try:
                sls, tps = self._my_orders(pos, await self.c.open_orders(pos.symbol))
                if sls:
                    best = min(sls, key=lambda o: abs(float(o.get("stopPrice") or 0) - pos.sl))
                    pos.sl_order_id = order_id_of(best)
                    pos.sl = float(best.get("stopPrice") or pos.sl)
                if tps:
                    pos.tp_order_id = order_id_of(tps[0])
                if pos.sl_order_id:
                    return
            except Exception as e:
                log.warning("open_orders %s: %s", pos.symbol, e)
            await asyncio.sleep(0.4)

    async def _protect(self, pos: Position) -> bool:
        """SL obligatorio (si falla 3 veces, cierra la posición). TP opcional."""
        for attempt in range(3):
            try:
                pos.sl_order_id = await self._stop_order(pos, "STOP_MARKET", pos.sl)
                break
            except Exception as e:
                log.error("SL fallo %s intento %d: %s", pos.symbol, attempt + 1, e)
                await asyncio.sleep(0.4)
        else:
            await self.n.send(f"🛑 No pude colocar SL en {pos.symbol}: CIERRO la posición por seguridad")
            await self._close_market(pos, "sin SL")
            return False
        tp = self.risk.tp_price(pos.entry, pos.direction, pos.r_dist)
        if tp and not pos.tp_order_id:
            try:
                pos.tp_order_id = await self._stop_order(pos, "TAKE_PROFIT_MARKET", tp)
            except Exception as e:
                log.warning("TP no colocado %s: %s (sigue con trailing)", pos.symbol, e)
        return True

    async def _close_market(self, pos: Position, reason: str):
        side = "SELL" if pos.direction == "LONG" else "BUY"
        closed = False
        for _ in range(3):
            try:
                await self.c.order(pos.symbol, side, self.ps(pos.direction), "MARKET", pos.qty,
                                   reduce_only=self.ro(), client_order_id=self._cid())
                closed = True
                break
            except Exception as e:
                log.error("Cierre %s: %s", pos.symbol, e)
                await asyncio.sleep(0.5)
        if not closed:
            # ¿sigue abierta de verdad? (puede haberla cerrado ya el SL/TP del exchange)
            try:
                still = any((p := parse_pos(x)) and p[0] == pos.symbol and p[1] == pos.direction
                            for x in await self.c.positions(pos.symbol))
            except Exception:
                still = True
            if still:
                if not pos.close_alerted:
                    pos.close_alerted = True
                    await self.n.send(f"🚨 NO pude cerrar {pos.symbol} ({reason}). Sigo reintentando; "
                                      f"revisa BingX por si acaso.")
                return                                   # se queda en self.positions y se reintenta
        try:
            await self.c.cancel_all(pos.symbol)
        except Exception:
            pass
        await self._finish(pos, reason)

    async def _realized(self, pos: Position) -> Tuple[float, bool]:
        """PnL real (PnL realizado + comisiones + funding) desde el historial de BingX."""
        start = int(pos.opened * 1000) - 60_000
        for i in range(3):
            await asyncio.sleep(1.0 + i)
            try:
                rows = await self.c.income(pos.symbol, start)
                rows = [x for x in rows if int(x.get("time") or 0) >= start]
                if any(x.get("incomeType") == "REALIZED_PNL" for x in rows):
                    tot = sum(float(x.get("income") or 0) for x in rows
                              if x.get("incomeType") in ("REALIZED_PNL", "TRADING_FEE", "FUNDING_FEE"))
                    return tot, True
            except Exception as e:
                log.info("income %s: %s", pos.symbol, e)
        try:
            px = await self.c.price(pos.symbol)
        except Exception:
            px = pos.last_price or pos.entry
        sign = 1 if pos.direction == "LONG" else -1
        fees = 2 * config.TAKER_FEE_PCT / 100 * pos.entry * pos.qty
        return (px - pos.entry) * pos.qty * sign - fees, False

    async def _finish(self, pos: Position, reason: str):
        self.positions.pop(pos.symbol, None)
        pnl, exact = await self._realized(pos)
        self.risk.on_close(pos.symbol, pnl)
        self.stats["closed"] += 1
        self.stats["wins" if pnl >= 0 else "losses"] += 1
        try:
            await self.refresh_equity()
        except Exception:
            pass
        paused = (f"\n⏸ {config.MAX_CONSEC_LOSSES} pérdidas seguidas: pausa de {config.PAUSE_MIN} min"
                  if self.risk.paused_until > time.time() and pnl < 0 else "")
        r_usdt = pos.r_dist * pos.qty
        rm = f" ({pnl / r_usdt:+.2f}R)" if r_usdt > 0 else ""
        mins = (time.time() - pos.opened) / 60
        await self.n.send(f"{'✅' if pnl >= 0 else '🔻'} Cerrada {pos.direction} {pos.symbol} ({reason}) tras {mins:.0f} min\n"
                          f"entrada {pos.entry} | PnL{'' if exact else '≈'} {pnl:+.2f} USDT{rm} "
                          f"| hoy {self.risk.day_pnl:+.2f} ({self.risk.day_trades} trades) | equity {self.risk.equity:.2f}{paused}")

    # ------------------------------------------------------------ sincronización
    async def sync_positions(self):
        exch = {}
        for p in await self.c.positions():
            parsed = parse_pos(p)
            if parsed:
                exch[(parsed[0], parsed[1])] = parsed
        for sym, pos in list(self.positions.items()):
            key = (sym, pos.direction)
            if key not in exch:
                self.missing[sym] += 1
                if self.missing[sym] < 2:              # exige 2 lecturas seguidas antes de darla por cerrada
                    continue
                try:
                    still = any((p := parse_pos(x)) and p[0] == sym and p[1] == pos.direction
                                for x in await self.c.positions(sym))
                except Exception:
                    continue
                if still:
                    self.missing.pop(sym, None)
                    continue
                self.missing.pop(sym, None)
                try:
                    await self.c.cancel_all(sym)
                except Exception:
                    pass
                await self._finish(pos, "SL/TP ejecutado en BingX")
            else:
                self.missing.pop(sym, None)
                qty = exch[key][2]
                if abs(qty - pos.qty) > 1e-12:
                    log.warning("%s: cantidad cambió %s -> %s; reajusto el SL", sym, pos.qty, qty)
                    pos.qty = qty
                    await self._move_sl(pos, pos.sl, force=True)
        for (sym, d), (_, _, qty, avg) in exch.items():
            if sym in self.positions or avg <= 0 or sym not in self.contracts:
                continue
            # una entrada propia que no se vio a tiempo se adopta SIEMPRE (si no, quedaría sin gestionar)
            if not config.ADOPT_EXISTING and time.time() - self.own_entries.get(sym, 0) > 900:
                continue
            await self._adopt(sym, d, qty, avg)

    async def _adopt(self, sym: str, d: str, qty: float, avg: float):
        pos_meta = self.risk.pos_meta.get(sym) or {}
        meta_ok = pos_meta.get("d") == d and abs(float(pos_meta.get("entry") or 0) - avg) / avg < 0.01
        pct = config.SL_FALLBACK_PCT / 100
        pos = Position(sym, d, avg, qty, self.risk.sl_price(avg, d, pct), avg * pct)
        if meta_ok:
            pos.sl, pos.r_dist = float(pos_meta["sl"]), float(pos_meta["r"])
            pos.opened = float(pos_meta.get("opened") or time.time())
            pos.extreme = float(pos_meta.get("extreme") or avg)
            pos.reached_be = bool(pos_meta.get("be"))
        try:
            sls, tps = self._my_orders(pos, await self.c.open_orders(sym))
            if sls:
                pos.sl_order_id = order_id_of(sls[0])
                pos.sl = float(sls[0].get("stopPrice") or pos.sl)
                for extra in sls[1:]:
                    await self.c.cancel_order(sym, order_id_of(extra))
            if tps:
                pos.tp_order_id = order_id_of(tps[0])
        except Exception as e:
            log.warning("open_orders %s: %s", sym, e)
        if not meta_ok:
            loss_side = (d == "LONG" and pos.sl < avg) or (d == "SHORT" and pos.sl > avg)
            pos.r_dist = abs(avg - pos.sl) if loss_side else avg * pct
            pos.reached_be = not loss_side
        self.positions[sym] = pos
        self.risk.remember(pos)
        await self.n.send(f"🔁 Posición adoptada: {d} {sym} qty {qty} @ {avg} | SL {self.rp(sym, pos.sl)}"
                          + ("" if pos.sl_order_id else " (sin SL en BingX: lo coloco ahora)"))
        if not pos.sl_order_id:
            await self._protect(pos)

    # ------------------------------------------------------------ gestión
    async def _move_sl(self, pos: Position, new_sl: float, force: bool = False):
        if not force and time.time() - pos.last_sl_try < config.SL_RETRY_S:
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
                    pos.sl_order_id = None                   # _ensure_sl lo reintenta
            return
        pos.sl, pos.sl_order_id = new_sl, new_id
        if old and old != new_id:                                               # ...luego cancelo el viejo
            try:
                await self.c.cancel_order(pos.symbol, old)
            except Exception as e:
                log.warning("cancel SL viejo %s: %s", pos.symbol, e)
        log.info("SL %s -> %s", pos.symbol, self.rp(pos.symbol, new_sl))

    async def _ensure_sl(self, pos: Position):
        """Si la posición se quedó sin orden SL en el exchange, la recoloca."""
        if pos.sl_order_id or time.time() - pos.last_sl_try < config.SL_RETRY_S:
            return
        pos.last_sl_try = time.time()
        try:
            pos.sl_order_id = await self._stop_order(pos, "STOP_MARKET", pos.sl)
            log.info("SL recolocado %s @ %s", pos.symbol, self.rp(pos.symbol, pos.sl))
        except Exception as e:
            log.error("No pude recolocar SL %s: %s (el SL por software sigue activo)", pos.symbol, e)

    async def _reconcile(self, pos: Position):
        """Comprueba que nuestro SL sigue vivo y elimina SL duplicados."""
        try:
            sls, tps = self._my_orders(pos, await self.c.open_orders(pos.symbol))
        except Exception as e:
            log.info("reconcile %s: %s", pos.symbol, e)
            return
        ids = {order_id_of(o) for o in sls}
        if pos.sl_order_id and pos.sl_order_id not in ids:
            log.warning("%s: el SL %s ya no está en BingX; lo recoloco", pos.symbol, pos.sl_order_id)
            pos.sl_order_id = None
            pos.last_sl_try = 0
        elif pos.sl_order_id:
            for o in sls:
                if order_id_of(o) != pos.sl_order_id:
                    try:
                        await self.c.cancel_order(pos.symbol, order_id_of(o))
                    except Exception:
                        pass
        tp_ids = {order_id_of(o) for o in tps}
        if pos.tp_order_id and pos.tp_order_id not in tp_ids:
            pos.tp_order_id = None

    async def _manage_one(self, pos: Position, px: float, now: float):
        pos.last_price = px
        long = pos.direction == "LONG"
        if (long and px <= pos.sl * 0.997) or (not long and px >= pos.sl * 1.003):
            return await self._close_market(pos, "SL por software")
        if config.MAX_HOLD_MIN and now - pos.opened > config.MAX_HOLD_MIN * 60:
            return await self._close_market(pos, "tiempo máximo")
        if config.TIME_STOP_MIN and not pos.reached_be and now - pos.opened > config.TIME_STOP_MIN * 60:
            return await self._close_market(pos, f"time stop: {config.TIME_STOP_MIN} min sin llegar a breakeven")
        if now - pos.last_reconcile > 30:
            pos.last_reconcile = now
            await self._reconcile(pos)
        await self._ensure_sl(pos)
        new_sl = self.risk.next_stop(pos, px)
        if new_sl:
            await self._move_sl(pos, new_sl)
            self.risk.remember(pos)

    async def manage_loop(self):
        last_sync = 0.0
        while True:
            await asyncio.sleep(config.MANAGE_INTERVAL)
            if not self.has_keys:
                continue
            try:
                async with self.lock:
                    now = time.time()
                    if now - self.equity_ts >= (15 if self.positions else 60):
                        await self.refresh_equity()
                    if not self.live:
                        continue
                    if now - last_sync >= (5 if self.positions else 30):
                        last_sync = now
                        await self.sync_positions()
                    if not self.positions:
                        continue
                    plist = list(self.positions.values())
                    prices = await asyncio.gather(*(self.c.price(p.symbol) for p in plist), return_exceptions=True)
                    for pos, px in zip(plist, prices):
                        if isinstance(px, Exception) or pos.symbol not in self.positions:
                            continue
                        await self._manage_one(pos, px, now)
            except Exception as e:
                log.error("manage_loop: %s", e)

    def avg_latency(self) -> float:
        return sum(self.lat) / len(self.lat) if self.lat else 0.0
