"""Punto de entrada: Binance Futures (señal) -> BingX Futures (ejecución).  Procfile: worker: python main.py"""
import asyncio
import logging
import time

import httpx

import config
from bingx_client import BingXClient
from notifier import Notifier
from scanner import Scanner
from smart import BinanceREST
from trader import Trader

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
for _n in ("httpx", "httpcore", "websockets"):
    logging.getLogger(_n).setLevel(logging.WARNING)   # sin ruido ni URLs firmadas en los logs
log = logging.getLogger("main")

STABLES = {"USDC", "FDUSD", "TUSD", "USDP", "BUSD", "DAI", "EUR", "AEUR", "USD1", "XUSD"}


async def build_mapping(client: BingXClient, contracts: dict) -> dict:
    """BTCUSDT (Binance) -> BTC-USDT (BingX), solo pares perpetuos que existen en ambos y con la misma escala de precio."""
    async with httpx.AsyncClient(timeout=20, base_url=config.BINANCE_FAPI) as c:
        r = await c.get("/fapi/v1/exchangeInfo")
        if r.status_code in (403, 451):
            raise RuntimeError(f"Binance Futures bloqueado desde esta región (HTTP {r.status_code}). "
                               "Cambia la región del servicio en Railway (Singapur/UE).")
        r.raise_for_status()
        bn_prices = {}
        try:
            rp = await c.get("/fapi/v1/ticker/price")
            bn_prices = {x["symbol"]: float(x["price"]) for x in rp.json()}
        except Exception as e:
            log.warning("No pude leer precios de Binance para validar escalas: %s", e)
    try:
        bx_prices = await client.all_prices()
    except Exception as e:
        log.warning("No pude leer precios de BingX para validar escalas: %s", e)
        bx_prices = {}
    mapping, skipped = {}, []
    for s in r.json()["symbols"]:
        if s.get("contractType") != "PERPETUAL" or s.get("status") != "TRADING" or s.get("quoteAsset") != "USDT":
            continue
        base = s["baseAsset"]
        if base in STABLES or base.upper() in config.EXCLUDE:
            continue
        bx = f"{base}-USDT"
        info = contracts.get(bx)
        if not info or str(info.get("status")) != "1" or str(info.get("apiStateOpen")).lower() == "false":
            continue
        pb, px = bn_prices.get(s["symbol"]), bx_prices.get(bx)
        if pb and px and abs(px - pb) / pb > 0.05:       # p.ej. 1000PEPE vs PEPE: escala distinta
            skipped.append(f"{s['symbol']}({pb:g} vs {px:g})")
            continue
        mapping[s["symbol"]] = bx
    if skipped:
        log.warning("Pares descartados por escala/precio distinto: %s", ", ".join(skipped[:15]))
    return mapping


async def heartbeat(scanner: Scanner, trader: Trader, notifier: Notifier):
    await asyncio.sleep(75)
    first, prev_msgs, prev_t = True, 0, time.time()
    while True:
        now = time.time()
        rate = (scanner.msgs - prev_msgs) / max(1.0, now - prev_t)
        prev_msgs, prev_t = scanner.msgs, now
        warn = ""
        if scanner.msgs == 0 or rate == 0:
            warn = ("\n🚨 NO LLEGAN DATOS de Binance (0 mensajes/s). Sin datos no hay señales ni entradas. "
                    "Revisa región/URL (BINANCE_FWS) y los logs.")
        f, st = scanner.funnel, trader.stats
        rk = trader.risk
        why = ", ".join(f"{k[4:]} {v}" for k, v in st.items() if k.startswith("why_")) or "—"
        pause = max(0, int((rk.paused_until - now) / 60))
        state = (f"día: inicio {rk.day_start_equity or 0:.2f} · {'⛔ PARADO' if rk.halted_day else 'ok'} · "
                 f"operaciones hoy {rk.trades_today}/{config.MAX_TRADES_DAY} · pausa {pause} min")
        txt = (f"💓 {trader.mode_label()} · WS {scanner.connected} conex · {rate:.0f} msg/s · "
               f"{len(scanner.hist)} pares\n"
               f"Embudo desde el arranque:\n"
               f" 1 picos de volumen: {f['1_pico_volumen']}\n"
               f" 2 con dirección válida: {f['2_direccion_ok']} (vetos BTC {f['x_veto_btc']}, lag {f['x_veto_lag']})\n"
               f" 3 señales: {f['3_senal']}\n"
               f" rechazos: confluencia {st['rej_smart_score'] + st['rej_smart_veto']}, "
               f"spread/slippage/libro {st['rej_spread'] + st['rej_slippage'] + st['rej_libro']}, "
               f"divergencia {st['rej_divergencia']}, riesgo {st['rej_riesgo']}, otros "
               f"{st['rej_datos'] + st['rej_tamano'] + st['rej_obsoleta'] + st['rej_precision'] + st['rej_margen']}\n"
               f" entradas reales: {st['entries']} · simuladas: {st['sim']} · cerradas: {st['closed']}\n"
               f"equity {trader.risk.equity:.2f} · abiertas bot {len(trader.positions)} · "
               f"ajenas {len(trader.foreign)} (MAX_OPEN {config.MAX_OPEN}"
               f"{', cuentan' if config.COUNT_FOREIGN else ', no cuentan'})\n"
               f"{state}\n"
               f"motivos de 'riesgo': {why}" + warn)
        if first and not warn:
            txt = "✅ Datos de Binance llegando correctamente.\n" + txt
        first = False
        await notifier.send(txt)
        await asyncio.sleep(max(1, config.HEARTBEAT_MIN) * 60)


async def main():
    notifier = Notifier()
    client = BingXClient(config.BINGX_API_KEY, config.BINGX_API_SECRET)
    binance = BinanceREST()
    if config.LIVE_TRADING and not (config.BINGX_API_KEY and config.BINGX_API_SECRET):
        raise SystemExit("LIVE_TRADING=YES pero faltan BINGX_API_KEY / BINGX_API_SECRET")
    try:
        await client.sync_time()
    except Exception as e:
        log.warning("No pude sincronizar el reloj con BingX: %s", e)

    trader = Trader(client, notifier, binance)
    await trader.startup()
    mapping = await build_mapping(client, trader.contracts)
    if not mapping:
        raise SystemExit("No hay pares comunes Binance/BingX: revisa conectividad")
    scanner = Scanner(mapping, trader.on_signal)
    await scanner.sync_clock()
    await scanner.seed()

    await notifier.send(
        f"🤖 Bot iniciado · {trader.mode_label()}\n"
        f"{len(mapping)} pares Binance→BingX · {'HEDGE' if trader.hedge else 'ONE-WAY'} · "
        f"{config.LEVERAGE}x aislado · riesgo {config.RISK_PCT}%/op · máx {config.MAX_OPEN} abiertas · "
        f"pérdida diaria máx {config.DAILY_LOSS_PCT}% · "
        f"{'LONG+SHORT' if config.ALLOW_SHORT else 'solo LONG'} · confluencia ≥{config.MIN_SCORE}"
        f"{' (off)' if config.SMART_MODE == 'off' else ''}\n"
        f"equity {trader.risk.equity:.2f} USDT")

    tasks = [scanner.run(), trader.manage_loop(), client.keepalive(), binance.keepalive(),
             heartbeat(scanner, trader, notifier)]
    if config.LIVE_TRADING and config.PREWARM:
        tasks.append(trader.prewarm(set(mapping.values())))
    await asyncio.gather(*tasks)


if __name__ == "__main__":
    asyncio.run(main())
