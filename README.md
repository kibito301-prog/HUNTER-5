# Binance → BingX · futuros perpetuos (señal por volumen + confluencia smart money)

Escanea los perpetuos USDT-M de **Binance Futures** (la señal) y ejecuta en **BingX Futures** (la orden).
Nada de spot. Una orden `MARKET` con **SL y TP adjuntos** en el servidor de BingX, gestión de breakeven/trailing,
kill-switches de riesgo y avisos por Telegram.

## Por qué no abría ningún trade (diagnóstico de tu repo)

1. **`Procfile` ejecutaba `bot.py`**, que es el escáner antiguo de **spot** que solo avisa por Telegram
   ("NO ejecuta órdenes"). Nunca importaba `trader.py`, `scanner.py` ni `risk_manager.py`. Además **no existía
   ningún archivo que uniera escáner + trader**. Aunque todo lo demás estuviera bien, ese proceso no puede operar.
2. **WebSocket de Binance Futures obsoleto.** `scanner.py` se conectaba a `…/stream?streams=…`. Binance retiró esa
   ruta el 23-04-2026 (ahora es `/market/stream`, `/public`, `/private`). La conexión antigua se abre ("WS conectado")
   pero **no llega ningún mensaje**: 0 velas → 0 señales → 0 trades, sin ningún error. Corregido, con *watchdog*
   (si pasan 30 s sin datos, reconecta y avisa por Telegram).
3. **Seguridad por defecto:** `LIVE_TRADING` ≠ `YES` (o `TRADE_MODE=off` en `bingx_trader.py`) solo simula.
   `bingx_trader.py` además esperaba un `bot.py` distinto (con "tiers") que no tienes: es código de otra versión.
4. **Filtros muy apilados:** 5× volumen + 62 % taker + cierre en el 25 % superior + 0,4–4 % de movimiento, solo LONG,
   filtro BTC, retraso < 3 s, spread < 0,15 %… en una sola vela de 1 min. Y un rechazo bloqueaba el par 15 min.
   Ahora: etapa 1 algo más abierta, etapa 2 (confluencia) decide, y el **embudo** te dice dónde se cae cada señal.
5. Posible bloqueo regional (HTTP 451/403 de Binance en Railway). Se detecta y se avisa con el motivo.

## ¿Señal de Binance o de BingX? → Binance (con comprobación en BingX)

- Binance Futures es donde se forma el precio; BingX suele seguirlo. Una anomalía de volumen aparece antes y con
  mucha más profundidad en Binance, y el kline de Binance **trae el volumen taker comprador (`Q`)**, base del filtro
  de agresión compradora/vendedora y del delta/CVD reales.
- El kline de futuros de Binance se actualiza **cada 250 ms** y el bot evalúa en cada actualización, sin esperar al cierre.
- Riesgo: cuando llega la señal, BingX puede haberse movido ya. Por eso antes de entrar compara el precio de BingX con
  el de la señal (`MAX_PRICE_DIVERGENCE`), mira spread y slippage del libro de BingX, y mide el retraso Binance→bot
  (`MAX_SIGNAL_AGE_S`). El Telegram de cada entrada muestra la latencia real; ajusta la región de Railway según eso
  (Singapur o Tokio suelen ir mejor para Binance; compruébalo con tus propios números).
- Mejoras de velocidad incluidas: conexiones HTTPS persistentes a Binance y BingX (keep-alive), margen aislado y
  apalancamiento fijados en segundo plano antes de la primera señal, equity en caché, y todas las consultas
  (precio BingX, libro BingX, velas 5m+1h de Binance) lanzadas **en paralelo**.

## Qué se ha fusionado de tus scripts de TradingView

| Script | Aportación al bot |
|---|---|
| VOB 5m Pro + CVD + Fib | Ruptura de estructura (BOS), FVG sin mitigar, Order Block de la ruptura, EMA 21/55, Delta/CVD (con volumen taker **real**), zona premium/descuento (como filtro anti-persecución), caída brutal → SHORT, sistema de **score** con mínimo |
| Cripto 5m · Qullamaggie | Volumen relativo a la **misma hora** de días previos, liquidez 24 h, tope de variación semanal, VWAP, stop estructural, **Parabolic Short** (subida 5 d ≥ 60 %) |
| Short Volume Stamper | No aplicable: usa datos FINRA de *acciones*, no existen para cripto |
| Fibonacci y cajas | Solo visuales; no aportan a un bot |

Score LONG/SHORT (máx. 11, +3 parabolic short): EMA 5m, EMA50 1h, BOS (2), FVG, OB, Δ, CVD, rvol 5m, rvol misma hora, VWAP.
Entra con `MIN_SCORE` (5 por defecto). Vetos duros: liquidez 24 h < 15 M, ya +35 % en 7 d, precio a > 3,5 ATR de la EMA21.

## Arquitectura

```
Binance WS /market (kline 1m, 250 ms) ─ etapa 1: pico de volumen + agresión taker + cierre ─┐
                                                                                            ▼
        BingX: precio · libro  ‖  Binance REST: velas 5m + 1h → confluencia (etapa 2)  ‖ equity
                                                                                            ▼
        divergencia · score · spread · slippage · riesgo (% equity, stop estructural/ATR) → MARKET + SL + TP
                                                                                            ▼
        verificación del SL en BingX → breakeven → trailing → salida por falta de continuidad → time stop
```
Archivos: `main.py` (arranque y latido), `scanner.py`, `smart.py`, `trader.py`, `risk_manager.py`, `bingx_client.py`,
`notifier.py`, `config.py`, `preflight.py` (comprobación previa), `selftest.py` (pruebas sin red).
Ya no se usan: `bot.py` (spot) y `bingx_trader.py` (versión antigua): bórralos del repo.

## Puesta en marcha (en este orden)

1. **Prueba local sin red:** `python selftest.py` → todo ✅.
2. **API de BingX:** permisos *Read* + *Perpetual Futures Trading*, **sin** retiro; restringe por IP si puedes.
   Idealmente usa una **subcuenta solo para el bot**.
3. **Railway:** sube el repo, añade las variables de `.env.example`, monta un **Volume en `/data`** y pon
   `STATE_FILE=/data/state.json`. Elige región **Singapur** (o UE); evita EE. UU. (Binance Futures bloquea).
4. **`python preflight.py`** (Railway → Shell). Debe dar ✅ en WS ruta nueva, clave BingX y orden de prueba con SL+TP.
5. **Simulación** (`LIVE_TRADING=NO`) 3–7 días. Lee los 💓 de Telegram (embudo) y las 📝 de simulación.
   Ajusta `MIN_SCORE`, `VOL_RATIO`, etc. según dónde se pierdan las señales.
6. **Cuenta DEMO de BingX** (`BINGX_BASE_URL=https://open-api-vst.bingx.com`, `LIVE_TRADING=YES`): ejecución real con dinero virtual.
   Comprueba que cada entrada muestra "SL confirmado", que el trailing mueve el SL y que los cierres se notifican.
7. **Dinero real** solo con una cantidad que puedas perder entera: `LIVE_TRADING=YES`, `RISK_PCT=0.5–1`, `MAX_OPEN=1–2`.
   Sube poco a poco, no de golpe.

## Cómo leer el latido de Telegram (cada 15 min)

`WS … msg/s` debe ser > 0 siempre. Si el embudo muestra muchos *picos de volumen* pero 0 *señales*, mira los vetos
BTC/lag; si hay señales pero 0 entradas, mira "rechazos": confluencia, spread/slippage (monedas finas), divergencia…

## Diagnóstico: "rechazos: riesgo" en el latido

`riesgo` agrupa los motivos de `risk.can_open()`: `límite pérdida diaria`, `máx operaciones del día`,
`pausa por pérdidas consecutivas`, `máx posiciones` y `cooldown par`. El latido ahora muestra el desglose
(`motivos de 'riesgo'`), las posiciones **ajenas** (abiertas a mano en la cuenta; cuentan para `MAX_OPEN` salvo que
pongas `COUNT_FOREIGN=false`) y el estado del día (equity de inicio, parado/ok, operaciones, pausa).
El bot también avisa por Telegram cuando salta el límite diario o la pausa. Un retiro o transferencia desde la
cuenta de futuros cuenta como pérdida en el límite diario: usa una subcuenta dedicada al bot.

## Límites y avisos honestos

- **No hay forma de garantizar beneficios.** Los picos de volumen de 1 min son una estrategia de momentum de muy corto
  plazo: comisiones (~0,1 % ida y vuelta) y deslizamiento se comen una parte del recorrido; muchas rupturas fallan.
  Esta versión no está backtesteada con datos históricos: los umbrales son puntos de partida razonables, no óptimos.
  Valida con simulación y DEMO antes de arriesgar dinero.
- No he podido probarlo contra las APIs reales desde aquí (sin acceso a Binance/BingX). Lo probado: lógica y flujo con
  datos sintéticos y un BingX simulado (`selftest.py`), y el WebSocket contra un servidor local. `preflight.py` valida
  lo que depende de los servidores reales (incluida la orden con SL/TP adjuntos, sin ejecutarla).
- Apalancamiento bajo (3x aislado) y pérdida máxima diaria (5 %) por defecto. Los SHORT en monedas disparadas pueden
  sufrir *squeezes*: si no los quieres, `ALLOW_SHORT=false`.
- El PnL de las operaciones cerradas por SL/TP es una estimación (precio al detectar el cierre); el límite diario usa el
  equity real de BingX.
