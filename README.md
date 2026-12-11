# REAL-HUNTER v2 — volumen + smart money → BingX Perpetuos (solo futuros)

El bot vigila todos los perpetuos USDT con liquidez real, detecta picos de volumen comprador en la vela de 1 minuto
(en tiempo real, sin esperar al cierre), los filtra con contexto smart money y diario, y ejecuta en **BingX
Perpetual Futures USDT-M** con riesgo fijo por operación, stop obligatorio en el exchange, TP, breakeven y trailing.
Nunca opera spot.

## Cómo decide una entrada

1. **Gatillo de volumen (1m, intravela):** volumen ≥ `VOL_RATIO`× la media de las últimas 20 velas, mínimo
   `MIN_QUOTE_VOL` USDT, flujo taker comprador ≥ `MIN_TAKER`, cierre en el 25 % alto de la vela, subida entre
   0,4 % y 4 % (no persigue velas ya disparadas), BTC sin caer >0,6 % en 5 min, y volumen relativo a la **misma
   hora** de los últimos 7 días ≥ `RVOL_TOD_MIN` (evita falsas señales cuando abre Asia o EE. UU.).
2. **Filtros de contexto (script Qullamaggie):** liquidez 24 h en la fuente y en BingX, EMA 21 > EMA 55 en 5m,
   precio sobre el VWAP del día (00:00 UTC), sobre la SMA20 diaria, ADR ≥ 2,5 %, no más de +20 % en 7 días y no
   más de 1 ADR por encima del mínimo del día.
3. **Puntuación smart money (script VOB):** volumen +1, CVD a favor +1, ruptura de estructura / nuevo order block
   +2, reacción en un order block +2, FVG reciente +1, zona de descuento +1, divergencia de CVD +2. Se exige
   `MIN_SCORE` (4 por defecto: por ejemplo volumen + CVD + ruptura).
4. **Stop estructural:** bajo el order block o el último swing si queda entre `SL_MIN_PCT` y `SL_MAX_PCT`; si no,
   1,5 × ATR de 5m. El tamaño se calcula para que tocar el stop cueste `RISK_PCT` del equity **incluyendo
   comisiones y un colchón de slippage**.

### Qué se tomó de cada script
| Script | Usado en el bot | Descartado y por qué |
|---|---|---|
| VOB + CVD + Fib | order blocks por ruptura de pivote, FVG, premium/descuento (= Fib 50 %), CVD y su pendiente, divergencias, filtro EMA 21/55, puntuación mínima | el delta por forma de vela se sustituye por el **taker real** de Binance; los niveles Fib eran solo dibujo, no intervenían en las señales |
| Cripto 5m QM | VWAP de sesión, ADR, SMA20 diaria, variación 7 días, volumen relativo misma hora, distancia al mínimo del día, **parabolic short** opcional (subida 5 días + racha verde + pérdida del VWAP / opening range) | cruces RSI 5/14 y EMA 8: en 1m llegan tarde frente al pico de volumen |

## ¿Señal desde Binance o desde BingX?

**Binance Futures es mejor fuente de señal**, por tres motivos: concentra mucho más volumen y suele mover el precio
primero; su kline trae el volumen **taker comprador real** (BingX no lo publica en sus velas, así que con BingX el
CVD es una aproximación); y su WebSocket actualiza la vela cada ~250 ms. La ejecución siempre es en BingX, y el
filtro `MAX_PRICE_DIVERGENCE` descarta la entrada si BingX ya se ha movido demasiado.

La ventaja de velocidad es de cientos de milisegundos, no de alta frecuencia: lo que más pesa en la latencia
total es la distancia de tu servidor a BingX. Por eso el bot ahora: calcula todo (ATR, estructura, stop) con datos
locales, hace **una sola llamada** a BingX (libro de órdenes) antes de la orden, mantiene la conexión HTTPS
caliente, fija apalancamiento/margen por adelantado y adjunta SL/TP en la misma orden de entrada. El mensaje de
inicio y el heartbeat muestran el RTT real a BingX y a Binance para que compares regiones.

### Railway y el error 451 de Binance
Binance bloquea IPs que geolocaliza en EE. UU. En los foros de Railway hay casos recientes de IPs de la región de
Singapur y de Ámsterdam clasificadas como estadounidenses, con el mismo HTTP 451. Por eso `SIGNAL_SOURCE=auto`:
si Binance responde, se usa; si devuelve 451/403, el bot **pasa solo a la fuente BingX** y te avisa por Telegram.
Opciones si quieres Binance: cambiar la región del servicio (prueba Europe West y Southeast Asia), redeployar
para obtener otra IP de salida, o poner un proxy HTTP solo para Binance en `BINANCE_PROXY`.

## Despliegue (Railway)
1. Sube todos los archivos. `.gitignore` y `.env.example` deben llamarse así, con punto.
2. Variables: copia las de `.env.example`.
3. Volume montado en `/data` y `STATE_FILE=/data/state.json` (pérdida diaria, pausas y datos de posiciones
   sobreviven a redeploys).
4. Arranque: `Procfile` → `worker: python bot.py`. Python 3.10 o superior.
5. La carga inicial del histórico (1m, 5m, 1h, 1d de cada par) tarda 2–4 minutos; el WebSocket ya está escuchando
   durante la carga, así que no se pierden velas.

## Antes de usar dinero real (en este orden)
1. **API de BingX:** solo permiso de Futuros/Trade, **sin retiros**, mejor una subcuenta dedicada. Si tu plan de
   Railway tiene IP de salida fija, añádela a la lista blanca de la API.
2. **Simulación** (`LIVE_TRADING=NO`, con claves): cada señal llega como `📝 [SIMULACIÓN]` con
   `✅ orden de prueba válida (con SL/TP adjuntos)`. Deja correr varios días y mira cuántas señales salen y qué
   filtros descartan (heartbeat horario).
3. **Demo VST:** `BINGX_BASE_URL=https://open-api-vst.bingx.com`, claves de la cuenta demo y `LIVE_TRADING=YES`.
   Órdenes de verdad con fondos virtuales: comprueba SL adjunto, breakeven, trailing, cierres y PnL.
4. **Real:** vuelve a `https://open-api.bingx.com` con `RISK_PCT=0.5` las primeras semanas.

Pruebas offline incluidas (sin red): `python tests/test_core.py`.

## Protecciones
- SL y TP **adjuntos a la orden de entrada** (no hay ni un instante sin stop). Si BingX rechaza el formato
  adjunto, reintenta sin adjuntos y coloca el SL aparte; si no puede tras 3 intentos, cierra la posición.
- `clientOrderId` en cada orden y consulta por ID si la entrada da timeout (sin órdenes duplicadas).
- Una respuesta rara de BingX al pedir posiciones ya **no** se interpreta como "no hay posiciones" (antes podía
  cancelar los SL de posiciones abiertas). Se exigen dos lecturas para dar una posición por cerrada.
- Reconciliación cada 30 s: si el SL desapareció lo recoloca; si hay SL duplicados, los elimina.
- SL por software como red de seguridad; time stop solo si en 45 min no llegó a breakeven.
- PnL real (realizado + comisiones + funding) leído de BingX; pérdida diaria persistente con aviso; pausa tras
  pérdidas seguidas; margen aislado; comprueba margen disponible; rechaza apalancamientos cuya liquidación
  quede cerca del stop; comisión taker real leída de tu cuenta.
- En simulación nunca toca posiciones reales de la cuenta.

## Aviso
Ningún código garantiza beneficios y estos filtros no se han validado con un backtest sobre tus pares. Puedes
perder todo el capital que operes. Haz las tres fases anteriores y no arriesgues dinero que no puedas perder.
