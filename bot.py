"""
REAL-HUNTER: señal de volumen + smart money -> ejecución en BingX perpetuos (solo futuros USDT-M, nunca spot).
Dinero real únicamente con LIVE_TRADING=YES.
"""
import asyncio
import logging
import signal
import statistics
import time

import config
from bingx_client import BingXClient
from feeds import BinanceFeed, BingXFeed
from market import Market
from notifier import Notifier
from scanner import Scanner
from trader import Trader

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
# httpx/websockets en INFO imprimen URLs completas (token de Telegram, firmas de BingX)
for _n in ("httpx", "httpcore", "websockets"):
    logging.getLogger(_n).setLevel(logging.WARNING)
log = logging.getLogger("bot")


def validate():
    if config.LIVE_TRADING and not (config.BINGX_API_KEY and config.BINGX_API_SECRET):
        raise SystemExit("LIVE_TRADING=YES requiere BINGX_API_KEY y BINGX_API_SECRET")
    liq = 1 / max(config.LEVERAGE, 1) - 0.01           # distancia aprox. a liquidación en margen aislado
    if config.SL_MAX_PCT / 100 > liq * 0.8:
        raise SystemExit(f"LEVERAGE={config.LEVERAGE} es demasiado alto para SL_MAX_PCT={config.SL_MAX_PCT}%: "
                         f"la liquidación (~{liq * 100:.1f}%) quedaría antes o muy cerca del stop.")
    if config.SIGNAL_SOURCE not in ("auto", "binance", "bingx"):
        raise SystemExit("SIGNAL_SOURCE debe ser auto, binance o bingx")


def bingx_volumes(tickers) -> dict:
    out = {}
    for s, t in tickers.items():
        qv = t.get("quoteVolume")
        if qv in (None, ""):
            qv = float(t.get("volume") or 0) * float(t.get("lastPrice") or 0)
        out[s] = float(qv or 0)
    return out


async def pick_feed(client):
    src = config.SIGNAL_SOURCE
    if src in ("auto", "binance"):
        bf = BinanceFeed()
        err = await bf.accessible()
        if err is None:
            return bf, ""
        if src == "binance":
            raise RuntimeError(f"Binance Futures no accesible: {err}. Prueba otra región de Railway, "
                               f"BINANCE_PROXY o SIGNAL_SOURCE=auto/bingx.")
        return BingXFeed(client), f"⚠️ Binance Futures no accesible ({err}). Uso BingX como fuente de señal."
    return BingXFeed(client), ""


async def probe(client: BingXClient, feed) -> str:
    bx = []
    for _ in range(5):
        t0 = time.perf_counter()
        try:
            await client.server_time()
            bx.append((time.perf_counter() - t0) * 1000)
        except Exception:
            pass
    out = f"RTT BingX {statistics.median(bx):.0f}ms" if bx else "RTT BingX ?"
    if isinstance(feed, BinanceFeed):
        bn = []
        try:
            async with feed._client(10) as c:
                for _ in range(5):
                    t0 = time.perf_counter()
                    await c.get("/fapi/v1/time")
                    bn.append((time.perf_counter() - t0) * 1000)
        except Exception:
            pass
        out += f" | RTT Binance {statistics.median(bn):.0f}ms" if bn else ""
    return out


async def heartbeat(trader: Trader, scanner: Scanner, feed, market: Market, notifier: Notifier):
    while True:
        await asyncio.sleep(3600)
        s = trader.stats
        rej_s = ", ".join(f"{k}={v}" for k, v in scanner.rejects.most_common(8)) or "-"
        rej_t = ", ".join(f"{k[4:]}={v}" for k, v in s.items() if k.startswith("rej_")) or "-"
        await notifier.send(
            f"💓 equity {trader.equity():.2f} | hoy {trader.risk.day_pnl:+.2f} ({trader.risk.day_trades} trades) "
            f"| abiertas {len(trader.positions)}\nseñales {scanner.signals} | entradas {s['entries']} "
            f"| sim {s['sim']} | cerradas {s['closed']} (✅{s['wins']} 🔻{s['losses']})\n"
            f"pares listos {market.ready()}/{len(market.data)} | msgs {feed.name} {feed.msgs} "
            f"| latencia media señal→posición {trader.avg_latency():.2f}s | RTT BingX {trader.c.rtt():.0f}ms\n"
            f"filtros: {rej_s}\nejecución: {rej_t}"
            + (" | ⛔ límite diario alcanzado" if trader.risk.halted_day else ""))


async def upkeep(client: BingXClient, feed, market: Market):
    """Mantiene caliente la conexión HTTPS con BingX (evita un handshake TLS en la entrada),
    resincroniza el reloj y refresca la liquidez 24h."""
    last_slow = time.time()
    while True:
        await asyncio.sleep(20)
        try:
            await client.server_time()
        except Exception:
            pass
        if time.time() - last_slow > 1800:
            last_slow = time.time()
            try:
                await client.sync_time()
                await feed.refresh_volume()
                market.liq_ok.update(feed.liquidity(bingx_volumes(await client.tickers())))
            except Exception as e:
                log.warning("upkeep: %s", e)


async def main(notifier: Notifier):
    validate()
    client = BingXClient(config.BINGX_API_KEY, config.BINGX_API_SECRET)
    await client.sync_time()
    trader = Trader(client, notifier)
    await trader.startup()

    bx_qv = bingx_volumes(await client.tickers())
    feed, note = await pick_feed(client)
    if note:
        await notifier.send(note)
    syms = await feed.universe(trader.contracts, bx_qv)
    if not syms:
        raise RuntimeError("Ningún par cumple los filtros de liquidez. Revisa MIN_LIQ_24H_M / MIN_BINGX_LIQ_24H_M.")
    market = Market(syms)
    market.liq_ok = feed.liquidity(bx_qv)
    scanner = Scanner(market, feed, trader.on_signal)
    lat = await probe(client, feed)
    log.info("Fuente %s | %d pares | %s", feed.name, len(syms), lat)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sg in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sg, stop.set)
        except NotImplementedError:
            pass

    # WS primero (las velas que cierren durante la carga se guardan y se aplican después)
    tasks = [asyncio.create_task(feed.run())]
    waiter = asyncio.create_task(stop.wait())
    t0 = time.time()
    seeding = asyncio.create_task(feed.seed_all(market))
    await asyncio.wait([seeding, waiter], return_when=asyncio.FIRST_COMPLETED)
    if waiter.done():
        seeding.cancel()
        for t in tasks:
            t.cancel()
        await notifier.send("⏹ Bot detenido durante la carga inicial.")
        await notifier.flush()
        return
    log.info("Histórico cargado: %d/%d pares en %.0fs", market.ready(), len(syms), time.time() - t0)

    if config.LIVE_TRADING:
        mode = "🧪 DEMO VST (fondos virtuales)" if config.IS_VST else "💰 REAL"
    else:
        mode = "📝 SIMULACIÓN (sin órdenes reales)"
    shorts = ("ON" if config.ALLOW_SHORT else "OFF") + (" + parabolic" if config.PARABOLIC_SHORT else "")
    await notifier.send(
        f"Bot iniciado — {mode}\nFuente señal: {feed.name}"
        f"{'' if feed.taker_real else ' (taker aproximado)'} | {market.ready()}/{len(syms)} pares | {lat}\n"
        f"Gatillo vol≥{config.VOL_RATIO}x taker≥{config.MIN_TAKER * 100:.0f}% | "
        f"SMC {'score≥' + str(config.MIN_SCORE) if config.SMC_ENABLED else 'OFF'} | shorts {shorts}\n"
        f"Riesgo {config.RISK_PCT}%/trade | lev {config.LEVERAGE}x | máx {config.MAX_OPEN} pos | "
        f"pérdida diaria máx {config.DAILY_LOSS_PCT}% | taker {config.TAKER_FEE_PCT:.3f}%\n"
        f"{'HEDGE' if trader.hedge else 'ONE-WAY'} | equity {trader.equity():.2f} | "
        f"posiciones adoptadas {len(trader.positions)}"
        + ("\n⛔ límite de pérdida diaria ya alcanzado hoy" if trader.risk.halted_day else ""))

    tasks += [asyncio.create_task(c) for c in (
        trader.manage_loop(), heartbeat(trader, scanner, feed, market, notifier),
        upkeep(client, feed, market), trader.warmup(syms))]
    done, _ = await asyncio.wait([*tasks, waiter], return_when=asyncio.FIRST_COMPLETED)
    # la tarea de warmup termina sola: si fue esa, seguimos esperando
    while waiter not in done and all(t.exception() is None for t in done if t is not waiter and t.done()):
        pending = [t for t in [*tasks, waiter] if not t.done()]
        done, _ = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
    for t in tasks:
        t.cancel()
    if waiter in done:
        await notifier.send(f"⏹ Bot detenido (apagado/redeploy). Posiciones abiertas: {len(trader.positions)} "
                            f"— conservan su SL/TP en BingX.")
        await notifier.flush()
        return
    for t in done:
        if t is not waiter and t.exception():
            raise t.exception()


async def run():
    notifier = Notifier()
    try:
        await main(notifier)
    except SystemExit as e:
        await notifier.send(f"⛔ Configuración inválida: {e}")
        await notifier.flush()
        raise
    except Exception as e:
        log.exception("Fallo fatal")
        await notifier.send(f"💥 Bot caído: {e!r}. Railway lo reiniciará; revisa los logs.")
        await notifier.flush()
        raise


if __name__ == "__main__":
    asyncio.run(run())
