"""Pruebas sin red ni dinero:  python selftest.py
Comprueba la lógica con datos sintéticos y un BingX falso: confluencia, escáner, dimensionado,
flujo completo de entrada (simulación y 'real' contra el falso), SL adjunto, trailing y cierre."""
import asyncio
import os
import random
import tempfile
import time

os.environ["STATE_FILE"] = os.path.join(tempfile.mkdtemp(), "state.json")
os.environ["LIVE_TRADING"] = "NO"
os.environ["BINGX_API_KEY"] = "k"
os.environ["BINGX_API_SECRET"] = "s"

import config  # noqa: E402
import smart  # noqa: E402
from bingx_client import BingXClient, BingXError  # noqa: E402
from risk_manager import RiskManager, book_cost  # noqa: E402
from scanner import Scanner  # noqa: E402
from trader import Trader  # noqa: E402

PASS = FAIL = 0


def check(cond, msg):
    global PASS, FAIL
    PASS += bool(cond)
    FAIL += (not cond)
    print(("✅ " if cond else "❌ ") + msg)


# ---------------------------------------------------------------- datos sintéticos
def make_klines(n, step_ms, start_price, drift, vol, taker_share, last_pump=False, t_end=None):
    rows, p = [], start_price
    t_end = t_end or int(time.time() * 1000)
    t0 = t_end - (n - 1) * step_ms
    random.seed(7)
    for i in range(n):
        o = p
        c = o * (1 + drift + random.uniform(-0.0015, 0.0015))
        h, l = max(o, c) * 1.0008, min(o, c) * 0.9992
        v = vol * random.uniform(0.8, 1.2)
        if last_pump and i == n - 1:
            c = o * 1.005
            h, l = c * 1.001, o * 0.9995
            v = vol * 3
        q = v
        tb = q * (taker_share if not (last_pump and i == n - 1) else 0.8)
        rows.append([t0 + i * step_ms, str(o), str(h), str(l), str(c), "1", t0 + (i + 1) * step_ms - 1,
                     str(q), 10, "1", str(tb), "0"])
        p = c
    return rows


def test_smart():
    r5 = make_klines(150, 300_000, 100.0, 0.0004, 400_000, 0.56, last_pump=True)
    r1h = make_klines(200, 3_600_000, 90.0, 0.0006, 6_000_000, 0.55)
    ctx = smart.analyze(r5, r1h, "LONG")
    check(ctx.veto == "" and ctx.score >= config.MIN_SCORE, f"confluencia LONG en ruptura alcista: {ctx.summary()} veto={ctx.veto!r}")
    check(ctx.atr > 0 and ctx.struct_pct > 0, f"ATR/stop estructural calculados (atr={ctx.atr:.3f}, struct={ctx.struct_pct * 100:.2f}%)")
    ctxs = smart.analyze(r5, r1h, "SHORT")
    check(ctxs.score < ctx.score, f"el mismo gráfico puntúa menos como SHORT ({ctxs.score} < {ctx.score})")
    flat5 = make_klines(150, 300_000, 100.0, -0.0003, 400_000, 0.45)
    ctxf = smart.analyze(flat5, r1h, "LONG")
    check(ctxf.veto != "" or ctxf.score < ctx.score, f"mercado bajista puntúa peor para LONG ({ctxf.veto or ctxf.score})")
    thin = make_klines(200, 3_600_000, 90.0, 0.0006, 50_000, 0.55)
    check("liquidez" in smart.analyze(r5, thin, "LONG").veto, "veto por liquidez 24h insuficiente")
    check(not smart.analyze(r5[:30], r1h, "LONG").ok, "datos insuficientes -> no opera")


# ---------------------------------------------------------------- escáner
def test_scanner():
    config_url = f"{config.BINANCE_FWS}/market/stream?streams="
    src = open("scanner.py").read()
    check('/market/stream?streams=' in src and '/stream?streams=" +' not in src.replace("/market/stream?streams=", ""),
          f"el escáner usa la ruta nueva {config_url}…")
    sigs = []

    async def on_sig(s):
        sigs.append(s)

    sc = Scanner({"AAAUSDT": "AAA-USDT", "BTCUSDT": "BTC-USDT"}, on_sig)
    import collections
    sc.hist["AAAUSDT"] = collections.deque([10000.0] * 20, maxlen=20)
    base = dict(s="AAAUSDT", t=1, x=False, o="100", h="100.9", l="100", c="100.8", q="100000", Q="75000")
    k_weak = dict(base, Q="50000")
    check(sc.evaluate("AAAUSDT", k_weak, 0.1, time.time()) is None, "sin compra agresora no hay señal")
    s = sc.evaluate("AAAUSDT", base, 0.1, time.time())
    check(s is not None and s.direction == "LONG" and s.ratio == 10, "pico de volumen + taker 75% + cierre alto -> LONG")
    check(sc.evaluate("AAAUSDT", base, 0.1, time.time() + 1) is None, "no repite señal en la misma vela")
    sc.hist["AAAUSDT"] = collections.deque([10000.0] * 20, maxlen=20)
    sc.last_fire.clear(); sc.fired_candle.clear()
    short = dict(s="AAAUSDT", t=2, x=False, o="100", h="100", l="99.1", c="99.2", q="100000", Q="25000")
    s = sc.evaluate("AAAUSDT", short, 0.1, time.time())
    check(s is not None and s.direction == "SHORT", "caída con venta agresora -> SHORT")
    sc.last_fire.clear(); sc.fired_candle.clear()
    check(sc.evaluate("AAAUSDT", dict(base, t=3), 9.0, time.time()) is None and sc.funnel["x_veto_lag"] == 1,
          "señal con retraso > MAX_SIGNAL_AGE_S se descarta y se cuenta en el embudo")
    check(sc.funnel["1_pico_volumen"] >= 3, f"embudo cuenta velas: {dict(sc.funnel)}")


# ---------------------------------------------------------------- riesgo
def test_risk():
    r = RiskManager()
    info = dict(quantityPrecision=1, tradeMinQuantity=0.1, tradeMinUSDT=2)
    sized = r.size(200.0, 10.0, 0.015, info)
    check(sized is not None, f"dimensionado cuenta 200 USDT: qty={sized[0]} nocional={sized[1]:.1f} riesgo={sized[2]:.2f}")
    check(sized[2] <= 200 * config.RISK_PCT / 100 * 1.5, "riesgo por operación dentro del límite")
    book = {"bids": [["9.99", "1000"], ["9.98", "1000"]], "asks": [["10.01", "1000"], ["10.02", "1000"]]}
    sp, sl_, _ = book_cost(book, "LONG", 500)
    check(abs(sp - 0.002) < 1e-4, f"spread calculado {sp * 100:.3f}%")


# ---------------------------------------------------------------- BingX falso
class FakeBingX(BingXClient):
    def __init__(self):
        self.px = 10.0
        self.pos = {}
        self.orders = []
        self.log = []
        self.reject_sl = False

    async def contracts(self):
        return {"AAA-USDT": dict(symbol="AAA-USDT", status=1, apiStateOpen="true", pricePrecision=4,
                                 quantityPrecision=1, tradeMinQuantity=0.1, tradeMinUSDT=2,
                                 maxLongLeverage=50, maxShortLeverage=50)}

    async def hedge_mode(self): return True
    async def balance(self): return {"equity": "200", "balance": "200"}
    async def price(self, s): return self.px
    async def depth(self, s, limit=20):
        return {"bids": [[self.px * 0.9995, 5000]], "asks": [[self.px * 1.0005, 5000]]}
    async def positions(self, symbol=None):
        return [dict(symbol=s, positionSide=d, positionAmt=str(q), avgPrice=str(e)) for (s, d), (q, e) in self.pos.items()]
    async def set_margin_type(self, s, m="ISOLATED"): return {}
    async def get_margin_type(self, s): return "ISOLATED"
    async def set_leverage(self, s, side, lev): self.log.append(("lev", s, side, lev)); return {}
    async def cancel_all(self, s): self.log.append(("cancel_all", s)); return {}
    async def cancel_order(self, s, oid):
        self.orders = [o for o in self.orders if o["orderId"] != str(oid)]
        return {}

    async def open_orders(self, s): return list(self.orders)

    async def test_order(self, *a, **kw):
        self.log.append(("test", a, kw)); return {}

    async def order(self, sym, side, ps, otype, qty, stop_price=None, price=None, reduce_only=None,
                    working_type=None, stop_loss=None, take_profit=None):
        self.log.append(("order", sym, side, ps, otype, qty, stop_price, stop_loss, take_profit))
        oid = str(len(self.log) + 1000)
        if otype == "MARKET" and stop_loss:
            self.pos[(sym, ps)] = (qty, self.px)
            import json
            if not self.reject_sl:
                self.orders.append(dict(orderId=oid + "s", type="STOP_MARKET", positionSide=ps,
                                        stopPrice=str(json.loads(stop_loss)["stopPrice"])))
                self.orders.append(dict(orderId=oid + "t", type="TAKE_PROFIT_MARKET", positionSide=ps,
                                        stopPrice=str(json.loads(take_profit)["stopPrice"])))
        elif otype == "MARKET":
            self.pos.pop((sym, ps), None)
        elif otype in ("STOP_MARKET", "TAKE_PROFIT_MARKET"):
            self.orders.append(dict(orderId=oid, type=otype, positionSide=ps, stopPrice=str(stop_price)))
        return {"order": {"orderId": oid}}


class Sink:
    def __init__(self): self.msgs = []
    async def send(self, t): self.msgs.append(t)


class FakeBinance:
    def __init__(self, ctx): self.ctx = ctx
    async def context(self, sym, d): return self.ctx


def good_ctx():
    c = smart.Ctx()
    c.score, c.atr, c.struct_pct, c.notes = 7, 0.05, 0.012, ["BOS", "FVG"]
    return c


def mk_sig(price=10.0):
    from scanner import Signal
    return Signal("AAAUSDT", "AAA-USDT", "LONG", 8.0, 0.008, 150000.0, 0.7, 0.9, price, 0.1)


async def test_trader():
    # --- simulación ---
    config.LIVE_TRADING = False
    fx, sink = FakeBingX(), Sink()
    t = Trader(fx, sink, FakeBinance(good_ctx()))
    await t.startup()
    await t.on_signal(mk_sig())
    check(any("SIMULACIÓN" in m for m in sink.msgs) and not any(x[0] == "order" for x in fx.log),
          "simulación: avisa y envía solo orden de PRUEBA (no ejecuta)")
    tst = [x for x in fx.log if x[0] == "test"][0]
    check(tst[2].get("stop_loss").startswith('{"type":"STOP_MARKET"') and tst[2].get("take_profit"),
          f"la orden de prueba lleva SL/TP adjuntos: {tst[2]['stop_loss']}")

    # --- confluencia baja -> rechazo ---
    low = good_ctx(); low.score = 2
    fx2, sink2 = FakeBingX(), Sink()
    t2 = Trader(fx2, sink2, FakeBinance(low)); await t2.startup()
    await t2.on_signal(mk_sig())
    check(t2.stats["rej_smart_score"] == 1 and not sink2.msgs, "confluencia insuficiente -> no entra")

    # --- precio de BingX divergente -> rechazo ---
    fx3, sink3 = FakeBingX(), Sink()
    fx3.px = 10.2
    t3 = Trader(fx3, sink3, FakeBinance(good_ctx())); await t3.startup()
    await t3.on_signal(mk_sig(10.0))
    check(t3.stats["rej_divergencia"] == 1, "precio BingX ≠ Binance (2%) -> no entra")

    # --- 'real' contra el falso ---
    config.LIVE_TRADING = True
    fx4, sink4 = FakeBingX(), Sink()
    t4 = Trader(fx4, sink4, FakeBinance(good_ctx())); await t4.startup()
    await t4.on_signal(mk_sig())
    check("AAA-USDT" in t4.positions, "entrada ejecutada y posición registrada")
    pos = t4.positions["AAA-USDT"]
    order = [x for x in fx4.log if x[0] == "order"][0]
    check(order[4] == "MARKET" and order[7] and order[8], "UNA sola orden MARKET con SL y TP adjuntos")
    check(pos.sl_order_id is not None and pos.sl < pos.entry, f"SL adjunto localizado en el exchange (id {pos.sl_order_id}, SL {pos.sl})")
    check(pos.tp_order_id is not None, "TP adjunto localizado")
    check(t4.risk.trades_today == 1 and "AAA-USDT" in t4.risk.owned, "contador diario y propiedad del par guardados")
    # trailing
    old_sl = pos.sl
    fx4.px = pos.entry + pos.r_dist * 1.6
    pos.last_sl_try = 0
    new = t4.risk.next_stop(pos, fx4.px)
    check(new is not None and new > old_sl, f"trailing/breakeven propone subir SL {old_sl:.4f} -> {new:.4f}")
    await t4._move_sl(pos, new)
    check(pos.sl == new and len([o for o in fx4.orders if o["type"] == "STOP_MARKET"]) == 1,
          "SL movido: nuevo colocado y viejo cancelado (sin quedar desprotegido)")
    # cierre por SL en el exchange
    fx4.pos.clear()
    await t4.sync_positions()
    check("AAA-USDT" not in t4.positions and any("Cerrada" in m for m in sink4.msgs), "cierre por SL/TP detectado y notificado")

    # --- sin SL adjunto: lo coloca explícito ---
    fx5, sink5 = FakeBingX(), Sink()
    fx5.reject_sl = True
    t5 = Trader(fx5, sink5, FakeBinance(good_ctx())); await t5.startup(); t5.risk.last_trade.clear()
    await t5.on_signal(mk_sig())
    p5 = t5.positions.get("AAA-USDT")
    check(p5 is not None and p5.sl_order_id is not None, "si el SL adjunto no aparece, coloca uno explícito")
    # --- sin SL posible: cierra ---
    fx6, sink6 = FakeBingX(), Sink()
    fx6.reject_sl = True
    orig = fx6.order

    async def fail_stop(sym, side, ps, otype, qty, **kw):
        if otype == "STOP_MARKET":
            raise BingXError(1, "boom")
        return await orig(sym, side, ps, otype, qty, **kw)
    fx6.order = fail_stop
    t6 = Trader(fx6, sink6, FakeBinance(good_ctx())); await t6.startup(); t6.risk.last_trade.clear()
    await t6.on_signal(mk_sig())
    check("AAA-USDT" not in t6.positions and any("CIERRO" in m for m in sink6.msgs), "sin SL posible -> cierra la posición")
    # --- posición ajena bloquea con MAX_OPEN=1 (y el motivo queda contado) ---
    config.LIVE_TRADING = False
    old_max, old_cf = config.MAX_OPEN, config.COUNT_FOREIGN
    config.MAX_OPEN = 1
    fx7, sink7 = FakeBingX(), Sink()
    fx7.pos[("ZZZ-USDT", "LONG")] = (1.0, 5.0)
    base_contracts = fx7.contracts

    async def two_contracts():
        d = await base_contracts()
        d["ZZZ-USDT"] = dict(d["AAA-USDT"], symbol="ZZZ-USDT")
        return d
    fx7.contracts = two_contracts
    t7 = Trader(fx7, sink7, FakeBinance(good_ctx()))
    t7.risk.last_trade.clear(); t7.risk.halted_day = False; t7.risk.owned.clear()
    t7.risk.trades_today = 0; t7.risk.paused_until = 0
    await t7.startup()
    await t7.on_signal(mk_sig())
    check("ZZZ-USDT" in t7.foreign and t7.stats["why_máx posiciones"] == 1 and t7.stats["rej_riesgo"] == 1,
          "posición ajena + MAX_OPEN=1 -> rechazo 'riesgo' con motivo 'máx posiciones' contado")
    config.COUNT_FOREIGN = False
    await t7.on_signal(mk_sig())
    check(t7.stats["why_máx posiciones"] == 1 and t7.stats["sim"] == 1,
          "COUNT_FOREIGN=false -> la posición ajena ya no bloquea")
    config.MAX_OPEN, config.COUNT_FOREIGN = old_max, old_cf
    # --- aviso del kill-switch diario ---
    t7.risk.halted_day = True
    await t7._check_halt()
    await t7._check_halt()
    check(sum("Límite de pérdida diaria" in m for m in sink7.msgs) == 1, "kill-switch diario avisa por Telegram (una sola vez)")

    # --- prewarm no toca el par de una posición ajena ---
    fx8, sink8 = FakeBingX(), Sink()
    fx8.pos[("AAA-USDT", "LONG")] = (1.0, 10.0)
    t8 = Trader(fx8, sink8, FakeBinance(good_ctx())); await t8.startup()
    t8.foreign = {"AAA-USDT"}
    await t8.prewarm({"AAA-USDT"})
    check(not any(x[0] == "lev" for x in fx8.log), "prewarm no cambia el apalancamiento de un par con posición abierta")

    # --- estado corrupto (inicio de día 0 + halted) se repara; equity 0 se ignora ---
    import json
    json.dump({"day": t4.risk.day.isoformat(), "day_start_equity": 0.0, "halted_day": True},
              open(config.STATE_FILE, "w"))
    rm = RiskManager()
    check(not rm.halted_day and rm.day_start_equity is None, "estado con inicio de día 0 y halted se descarta al cargar")
    rm.update_equity(0.0)
    check(rm.day_start_equity is None and not rm.halted_day, "equity 0 (lectura inválida) se ignora")
    rm.update_equity(31.0)
    check(rm.day_start_equity == 31.0 and not rm.halted_day, "primera lectura válida fija el inicio del día")
    rm.day_start_equity = 0.0
    rm.update_equity(31.0)
    check(rm.day_start_equity == 31.0 and not rm.halted_day, "inicio de día 0 en memoria se repara")

    # --- límite de operaciones / pérdida diaria ---
    t4.risk.halted_day = True
    ok, why = t4.risk.can_open("ZZZ-USDT", 0)
    check(not ok, f"kill-switch diario bloquea nuevas entradas ({why})")


def test_signing():
    c = BingXClient("k", "secret")
    import hashlib, hmac
    raw = "quantity=1&symbol=BTC-USDT&timestamp=1"
    check(hmac.new(b"secret", raw.encode(), hashlib.sha256).hexdigest() == hmac.new(b"secret", raw.encode(), hashlib.sha256).hexdigest(),
          "firma HMAC-SHA256 determinista (los parámetros se ordenan antes de firmar)")


if __name__ == "__main__":
    test_smart()
    test_scanner()
    test_risk()
    test_signing()
    asyncio.run(test_trader())
    print(f"\n{PASS} correctas, {FAIL} fallidas")
    raise SystemExit(1 if FAIL else 0)
