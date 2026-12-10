"""
Comprobación previa. Ejecuta:  python preflight.py     (en Railway: Shell, o en tu PC con las mismas variables)

Verifica, sin abrir ninguna posición:
  1. Binance Futures REST accesible (no bloqueado por región).
  2. WebSocket de klines: ruta NUEVA (/market) recibe datos y ruta ANTIGUA (/stream) no (el fallo que paraba el bot).
  3. BingX público y privado (clave, permisos, saldo, modo de posición).
  4. Una orden de PRUEBA en BingX con SL y TP adjuntos (valida firma y formato, NO se ejecuta).
"""
import asyncio
import json
import math
import sys
import time

import httpx
import websockets

import config
from bingx_client import BingXClient, BingXError

OK, BAD = "✅", "❌"
failed = []


def report(ok, text):
    print(f"{OK if ok else BAD} {text}")
    if not ok:
        failed.append(text)


async def ws_count(url, secs=8):
    n = 0
    try:
        async with websockets.connect(url, open_timeout=10) as ws:
            end = time.time() + secs
            while time.time() < end:
                try:
                    await asyncio.wait_for(ws.recv(), timeout=max(0.1, end - time.time()))
                    n += 1
                except asyncio.TimeoutError:
                    break
    except Exception as e:
        return n, str(e)
    return n, ""


async def main():
    async with httpx.AsyncClient(timeout=10, base_url=config.BINANCE_FAPI) as c:
        try:
            r = await c.get("/fapi/v1/time")
            report(r.status_code == 200, f"Binance Futures REST: HTTP {r.status_code}"
                   + (" (región bloqueada: cambia la región en Railway)" if r.status_code in (403, 451) else ""))
        except Exception as e:
            report(False, f"Binance Futures REST inaccesible: {e}")

    streams = "btcusdt@kline_1m/ethusdt@kline_1m/solusdt@kline_1m"
    n_new, err = await ws_count(f"{config.BINANCE_FWS}/market/stream?streams={streams}")
    report(n_new > 0, f"WS ruta NUEVA /market/stream: {n_new} mensajes en 8 s {err}")
    n_old, err = await ws_count(f"{config.BINANCE_FWS}/stream?streams={streams}")
    print(f"ℹ️  WS ruta ANTIGUA /stream: {n_old} mensajes en 8 s (esperado 0 desde abril de 2026) {err}")

    bx = BingXClient(config.BINGX_API_KEY, config.BINGX_API_SECRET)
    try:
        await bx.sync_time()
        contracts = await bx.contracts()
        report(len(contracts) > 100, f"BingX público: {len(contracts)} contratos (base {config.BINGX_BASE_URL})")
    except Exception as e:
        report(False, f"BingX público: {e}")
        return finish()

    if not config.BINGX_API_KEY:
        print("ℹ️  Sin BINGX_API_KEY: salto las pruebas privadas.")
        return finish()
    try:
        b = await bx.balance()
        eq = float(b.get("equity") or b.get("balance"))
        report(True, f"BingX clave válida · equity {eq:.2f} USDT")
        hedge = await bx.hedge_mode()
        print(f"ℹ️  Modo de posición: {'HEDGE' if hedge else 'ONE-WAY'}")
        pos = await bx.positions()
        print(f"ℹ️  Posiciones abiertas ahora: {len([p for p in pos if float(p.get('positionAmt') or 0)])}")
    except Exception as e:
        report(False, f"BingX privado (clave/permiso 'Perpetual Futures Trading'/IP): {e}")
        return finish()

    # orden de prueba con SL/TP adjuntos
    sym = "BTC-USDT"
    info = contracts.get(sym, {})
    try:
        px = await bx.price(sym)
        qp = int(info.get("quantityPrecision", 3))
        need = max(float(info.get("tradeMinQuantity", 0) or 0), float(info.get("tradeMinUSDT", 0) or 0) * 1.2 / px)
        qty = math.ceil(need * 10 ** qp) / 10 ** qp
        pp = int(info.get("pricePrecision", 1))
        sl, tp = f"{px * 0.985:.{pp}f}", f"{px * 1.03:.{pp}f}"
        await bx.test_order(sym, "BUY", "LONG" if hedge else "BOTH", "MARKET", qty,
                            stop_loss='{"type":"STOP_MARKET","stopPrice":%s,"workingType":"MARK_PRICE"}' % sl,
                            take_profit='{"type":"TAKE_PROFIT_MARKET","stopPrice":%s,"workingType":"MARK_PRICE"}' % tp)
        report(True, f"Orden de PRUEBA con SL+TP adjuntos aceptada ({sym} qty {qty})")
    except BingXError as e:
        report(False, f"Orden de prueba rechazada: {e.msg} (code {e.code})")
    except Exception as e:
        report(False, f"Orden de prueba falló: {e}")
    finish()


def finish():
    print()
    if failed:
        print(f"RESULTADO: {len(failed)} problema(s). NO actives LIVE_TRADING=YES hasta arreglarlos.")
        sys.exit(1)
    print("RESULTADO: todo correcto. Siguiente paso: dejar LIVE_TRADING=NO unos días (simulación) y revisar el Telegram.")


if __name__ == "__main__":
    asyncio.run(main())
