"""Configuración 100% por variables de entorno (Railway -> Variables).
Tolera comentarios '# ...', comillas pegadas y variables vacías."""
import os


def _s(n, d=""):
    """Texto crudo (claves/secretos/URLs): solo quita espacios y comillas."""
    v = os.environ.get(n)
    return d if v is None else v.strip().strip('"').strip("'")


def _raw(n, d):
    v = os.environ.get(n)
    if v is None:
        return str(d)
    v = v.split("#", 1)[0].strip().strip('"').strip("'")
    return v if v else str(d)


def _f(n, d): return float(_raw(n, d))
def _i(n, d): return int(float(_raw(n, d)))
def _b(n, d): return _raw(n, d).lower() in ("1", "true", "yes", "si", "sí")
def _list(n, d=""): return [x.strip().upper() for x in _raw(n, d).split(",") if x.strip()]


# ===================== SEGURIDAD =====================
# Dinero real SOLO con LIVE_TRADING=YES. Cualquier otro valor = simulación (alertas + orden de prueba en BingX).
LIVE_TRADING = _raw("LIVE_TRADING", "").upper() == "YES"
BINGX_API_KEY = _s("BINGX_API_KEY")
BINGX_API_SECRET = _s("BINGX_API_SECRET")
# Demo con fondos virtuales: https://open-api-vst.bingx.com  (recomendado antes de dinero real)
BINGX_BASE_URL = _s("BINGX_BASE_URL", "https://open-api.bingx.com").rstrip("/")
IS_VST = "vst" in BINGX_BASE_URL.lower()
SIM_EQUITY = _f("SIM_EQUITY", 100)            # equity ficticio si no hay claves

TELEGRAM_TOKEN = _s("TELEGRAM_TOKEN")
TELEGRAM_CHAT_ID = _s("TELEGRAM_CHAT_ID")

# Estado persistente. En Railway: Volume montado en /data y STATE_FILE=/data/state.json
STATE_FILE = _s("STATE_FILE", "state.json")

# ===================== FUENTE DE LA SEÑAL =====================
# auto = Binance Futures si es accesible (más rápido y con flujo taker REAL); si devuelve 451/403, BingX.
SIGNAL_SOURCE = _raw("SIGNAL_SOURCE", "auto").lower()      # auto | binance | bingx
BINANCE_FAPI = _s("BINANCE_FAPI", "https://fapi.binance.com").rstrip("/")
BINANCE_FWS = _s("BINANCE_FWS", "wss://fstream.binance.com").rstrip("/")
BINANCE_PROXY = _s("BINANCE_PROXY")           # opcional: http://user:pass@host:port solo para Binance
STREAMS_PER_CONN = _i("STREAMS_PER_CONN", 100)
BINGX_WS = _s("BINGX_WS", "wss://open-api-swap.bingx.com/swap-market")
BINGX_SUBS_PER_CONN = _i("BINGX_SUBS_PER_CONN", 80)

# ===================== UNIVERSO (solo perpetuos USDT) =====================
MIN_LIQ_24H_M = _f("MIN_LIQ_24H_M", 5)        # volumen 24h mínimo en la fuente de señal (millones USDT)
MIN_BINGX_LIQ_24H_M = _f("MIN_BINGX_LIQ_24H_M", 2)   # volumen 24h mínimo en BingX (donde se ejecuta)
MAX_SYMBOLS = _i("MAX_SYMBOLS", 0)            # 0 = todos los que pasen el filtro; si no, top-N por volumen
EXCLUDE = _list("EXCLUDE", "USDC-USDT,FDUSD-USDT,TUSD-USDT")

# ===================== GATILLO (vela 1m, intravela) =====================
WINDOW = _i("WINDOW", 20)
VOL_RATIO = _f("VOL_RATIO", 5)
MIN_QUOTE_VOL = _f("MIN_QUOTE_VOL", 80000)
MIN_MOVE = _f("MIN_MOVE", 0.004)
MAX_MOVE = _f("MAX_MOVE", 0.04)
MIN_TAKER = _f("MIN_TAKER", 0.62)
MIN_CLOSE_POS = _f("MIN_CLOSE_POS", 0.75)
ALLOW_SHORT = _b("ALLOW_SHORT", False)
COOLDOWN = _i("COOLDOWN", 900)
BTC_FILTER_PCT = _f("BTC_FILTER_PCT", 0.006)
MAX_SIGNAL_AGE_S = _f("MAX_SIGNAL_AGE_S", 3)
MAX_QUEUE_AGE_S = _f("MAX_QUEUE_AGE_S", 8)
RVOL_TOD_MIN = _f("RVOL_TOD_MIN", 2.0)         # vol relativo vs MISMA HORA de los últimos días (0 = off)
RVOL_DAYS = _i("RVOL_DAYS", 7)

# ===================== SMART MONEY (VOB + CVD + FVG + Premium/Descuento) =====================
SMC_ENABLED = _b("SMC_ENABLED", True)
MIN_SCORE = _i("MIN_SCORE", 4)                # el volumen del gatillo ya suma 1
TREND_FILTER = _b("TREND_FILTER", True)       # EMA rápida > lenta en 5m para LONG
EMA_FAST = _i("EMA_FAST", 21)
EMA_SLOW = _i("EMA_SLOW", 55)
OB_PIVOT_LEN = _i("OB_PIVOT_LEN", 5)
OB_MAX = _i("OB_MAX", 6)
BOS_RECENT_BARS = _i("BOS_RECENT_BARS", 3)    # BOS en las últimas N velas de 5m también puntúa
FVG_MIN_ATR = _f("FVG_MIN_ATR", 0.15)
FVG_RECENT_BARS = _i("FVG_RECENT_BARS", 6)
PD_LEN = _i("PD_LEN", 30)
CVD_SMOOTH = _i("CVD_SMOOTH", 4)

# ===================== FILTROS "QULLAMAGGIE" (contexto diario/intradía) =====================
USE_VWAP = _b("USE_VWAP", True)               # LONG solo por encima del VWAP del día (00:00 UTC)
DAILY_TREND = _b("DAILY_TREND", True)         # LONG solo sobre la SMA20 diaria
MIN_ADR_PCT = _f("MIN_ADR_PCT", 2.5)          # ADR(20) mínimo; 0 = off
WEEKLY_MAX_PCT = _f("WEEKLY_MAX_PCT", 20)     # no perseguir lo que ya subió >X% en 7 días; 0 = off
DAY_RANGE_ADR_MULT = _f("DAY_RANGE_ADR_MULT", 1.0)   # (precio - mínimo del día) <= ADR*mult; 0 = off
REQUIRE_HISTORY = _b("REQUIRE_HISTORY", True) # descarta pares con <20 días de historial

# Parabolic short (Qullamaggie): solo si lo activas
PARABOLIC_SHORT = _b("PARABOLIC_SHORT", False)
PS_MIN_GAIN_PCT = _f("PS_MIN_GAIN_PCT", 100)
PS_MAJOR_GAIN_PCT = _f("PS_MAJOR_GAIN_PCT", 30)
PS_MAJORS = _list("PS_MAJORS", "BTC,ETH,SOL,BNB,XRP,DOGE,ADA,TRX,LTC,LINK,AVAX,DOT,BCH")
PS_DAYS = _i("PS_DAYS", 5)
PS_MIN_GREEN = _i("PS_MIN_GREEN", 3)
OR_MINUTES = _i("OR_MINUTES", 15)

# ===================== FILTROS DE EJECUCIÓN EN BINGX =====================
MAX_SPREAD = _f("MAX_SPREAD", 0.0015)
MAX_SLIPPAGE = _f("MAX_SLIPPAGE", 0.002)
MAX_PRICE_DIVERGENCE = _f("MAX_PRICE_DIVERGENCE", 0.004)

# ===================== RIESGO =====================
RISK_PCT = _f("RISK_PCT", 1.0)
MAX_RISK_USDT = _f("MAX_RISK_USDT", 0)
LEVERAGE = _i("LEVERAGE", 3)
MAX_OPEN = _i("MAX_OPEN", 2)
MAX_MARGIN_PCT = _f("MAX_MARGIN_PCT", 45)
DAILY_LOSS_PCT = _f("DAILY_LOSS_PCT", 6)
MAX_CONSEC_LOSSES = _i("MAX_CONSEC_LOSSES", 3)
PAUSE_MIN = _i("PAUSE_MIN", 60)
TRADE_COOLDOWN_S = _i("TRADE_COOLDOWN_S", 900)
SLIPPAGE_BUFFER_PCT = _f("SLIPPAGE_BUFFER_PCT", 0.05)   # se suma al riesgo al dimensionar
ADOPT_EXISTING = _b("ADOPT_EXISTING", True)
EQUITY_MAX_AGE_S = _f("EQUITY_MAX_AGE_S", 20)

# ===================== SALIDAS =====================
SL_MODE = _raw("SL_MODE", "auto").lower()     # auto = estructura (OB / swing) si cabe en [MIN,MAX], si no ATR
ATR_PERIOD = _i("ATR_PERIOD", 14)
SL_ATR_MULT = _f("SL_ATR_MULT", 1.5)
SL_BUFFER_ATR = _f("SL_BUFFER_ATR", 0.2)
SL_MIN_PCT = _f("SL_MIN_PCT", 0.8)
SL_MAX_PCT = _f("SL_MAX_PCT", 3.0)
SL_FALLBACK_PCT = _f("SL_FALLBACK_PCT", 1.5)
TP_R = _f("TP_R", 2.5)
BE_R = _f("BE_R", 0.8)
TRAIL_ACTIVATE_R = _f("TRAIL_ACTIVATE_R", 1.0)
TRAIL_CALLBACK_R = _f("TRAIL_CALLBACK_R", 0.6)
TIME_STOP_MIN = _i("TIME_STOP_MIN", 45)       # cierra si en X min no llegó a breakeven (0 = off)
MAX_HOLD_MIN = _i("MAX_HOLD_MIN", 0)          # cierre forzoso tras X min aunque vaya bien (0 = off)
TAKER_FEE_PCT = _f("TAKER_FEE_PCT", 0.05)     # se actualiza solo con tu comisión real de BingX
ATTACH_SLTP = _b("ATTACH_SLTP", True)         # SL/TP adjuntos a la orden de entrada (atómico)
MANAGE_INTERVAL = _f("MANAGE_INTERVAL", 2)
SL_RETRY_S = _f("SL_RETRY_S", 8)
WARMUP_LEVERAGE = _b("WARMUP_LEVERAGE", True) # fija aislado+apalancamiento por adelantado (menos latencia)
