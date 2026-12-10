"""Configuración 100% por variables de entorno (Railway -> Variables).
Tolera comentarios '# ...', comillas pegadas y variables vacías."""
import os


def _s(n, d=""):
    """Texto crudo (claves/secretos): solo quita espacios y comillas."""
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
def _l(n, d=""): return {x.strip().upper() for x in _raw(n, d).split(",") if x.strip()}


# --- Seguridad: dinero real solo con LIVE_TRADING=YES ---
LIVE_TRADING = _raw("LIVE_TRADING", "").upper() == "YES"
BINGX_API_KEY = _s("BINGX_API_KEY")
BINGX_API_SECRET = _s("BINGX_API_SECRET")
# Cuenta DEMO de BingX (dinero virtual): https://open-api-vst.bingx.com
BINGX_BASE_URL = _s("BINGX_BASE_URL", "https://open-api.bingx.com")
DEMO_ACCOUNT = "vst" in BINGX_BASE_URL

TELEGRAM_TOKEN = _s("TELEGRAM_TOKEN")
TELEGRAM_CHAT_ID = _s("TELEGRAM_CHAT_ID")

# Binance USDT-M Futures. IMPORTANTE: desde el 23/04/2026 las rutas WS antiguas (/ws, /stream)
# ya no envían datos; los klines van por /market. El código añade /market solo.
BINANCE_FAPI = _s("BINANCE_FAPI", "https://fapi.binance.com")
BINANCE_FWS = _s("BINANCE_FWS", "wss://fstream.binance.com").rstrip("/")
STREAMS_PER_CONN = _i("STREAMS_PER_CONN", 100)
WS_SILENCE_S = _f("WS_SILENCE_S", 30)          # sin mensajes en N s -> reconecta y avisa
EXCLUDE = _l("EXCLUDE", "")                    # bases a ignorar, ej: "LUNA,FTT"

# Estado persistente. En Railway: monta un Volume en /data y pon STATE_FILE=/data/state.json
STATE_FILE = _s("STATE_FILE", "state.json")

# --- Señal rápida (etapa 1: vela 1m de Binance, evaluada cada ~250 ms) ---
WINDOW = _i("WINDOW", 20)
VOL_RATIO = _f("VOL_RATIO", 4)                 # volumen de la vela vs media de 20 velas
MIN_QUOTE_VOL = _f("MIN_QUOTE_VOL", 80000)     # USDT mínimos ya negociados en la vela 1m
MIN_AVG_QUOTE_VOL = _f("MIN_AVG_QUOTE_VOL", 4000)  # media 1m mínima (descarta monedas muertas)
MIN_MOVE = _f("MIN_MOVE", 0.004)
MAX_MOVE = _f("MAX_MOVE", 0.035)
MIN_TAKER = _f("MIN_TAKER", 0.60)              # % del volumen que es agresor comprador (LONG) / vendedor (SHORT)
MIN_CLOSE_POS = _f("MIN_CLOSE_POS", 0.70)
ALLOW_SHORT = _b("ALLOW_SHORT", True)
COOLDOWN = _i("COOLDOWN", 120)                 # s entre señales del mismo par (no bloquea 15 min por un rechazo)
BTC_FILTER_PCT = _f("BTC_FILTER_PCT", 0.006)
MAX_SIGNAL_AGE_S = _f("MAX_SIGNAL_AGE_S", 3)   # retraso máx. Binance -> bot
MAX_QUEUE_AGE_S = _f("MAX_QUEUE_AGE_S", 8)     # señal más vieja que esto = obsoleta

# --- Confluencia smart money (etapa 2: velas 5m + 1h de Binance) ---
SMART_MODE = _raw("SMART_MODE", "score").lower()   # score | off
MIN_SCORE = _i("MIN_SCORE", 5)                 # máx. teórico 11 (+3 parabolic short)
MIN_24H_QUOTE = _f("MIN_24H_QUOTE", 15_000_000)  # liquidez 24h mínima en Binance (USDT)
WEEKLY_MAX = _f("WEEKLY_MAX", 0.35)            # no perseguir monedas ya +35% en 7 días (ni dumps -35%)
EXT_ATR_MAX = _f("EXT_ATR_MAX", 3.5)           # máx. distancia a EMA21(5m) en ATRs (anti-persecución)
FVG_MIN_ATR = _f("FVG_MIN_ATR", 0.15)
PS_MIN_GAIN = _f("PS_MIN_GAIN", 0.60)          # parabolic short: subida mínima en 5 días

# --- Filtros en BingX (donde se ejecuta) ---
MAX_SPREAD = _f("MAX_SPREAD", 0.0015)
MAX_SLIPPAGE = _f("MAX_SLIPPAGE", 0.002)
MAX_PRICE_DIVERGENCE = _f("MAX_PRICE_DIVERGENCE", 0.004)

# --- Riesgo (valores prudentes para empezar con dinero real) ---
RISK_PCT = _f("RISK_PCT", 1.0)
MAX_RISK_USDT = _f("MAX_RISK_USDT", 0)
LEVERAGE = _i("LEVERAGE", 3)
MAX_OPEN = _i("MAX_OPEN", 2)
MAX_MARGIN_PCT = _f("MAX_MARGIN_PCT", 30)
DAILY_LOSS_PCT = _f("DAILY_LOSS_PCT", 5)
MAX_TRADES_DAY = _i("MAX_TRADES_DAY", 12)
MAX_CONSEC_LOSSES = _i("MAX_CONSEC_LOSSES", 3)
PAUSE_MIN = _i("PAUSE_MIN", 60)
TRADE_COOLDOWN_S = _i("TRADE_COOLDOWN_S", 900)
# bot  = adopta tras un reinicio solo lo que abrió el propio bot (recomendado)
# all  = adopta cualquier posición de la cuenta     none = no adopta nada
ADOPT_MODE = _raw("ADOPT_MODE", "bot").lower()
# true = las posiciones abiertas a mano en la cuenta cuentan para MAX_OPEN (más prudente).
# false = MAX_OPEN solo cuenta las posiciones del propio bot.
COUNT_FOREIGN = _b("COUNT_FOREIGN", True)

# --- Salidas ---
ATR_PERIOD = _i("ATR_PERIOD", 14)
SL_ATR_MULT = _f("SL_ATR_MULT", 1.5)
SL_MIN_PCT = _f("SL_MIN_PCT", 0.8)
SL_MAX_PCT = _f("SL_MAX_PCT", 3.0)
SL_FALLBACK_PCT = _f("SL_FALLBACK_PCT", 1.5)
TP_R = _f("TP_R", 2.5)
BE_R = _f("BE_R", 0.8)
TRAIL_ACTIVATE_R = _f("TRAIL_ACTIVATE_R", 1.0)
TRAIL_CALLBACK_R = _f("TRAIL_CALLBACK_R", 0.6)
TIME_STOP_MIN = _i("TIME_STOP_MIN", 45)
STALL_EXIT_MIN = _i("STALL_EXIT_MIN", 8)       # si a los N min no avanzó ni STALL_MIN_R, sale (0 = off)
STALL_MIN_R = _f("STALL_MIN_R", 0.25)
TAKER_FEE_PCT = _f("TAKER_FEE_PCT", 0.05)
MANAGE_INTERVAL = _f("MANAGE_INTERVAL", 2)
SL_RETRY_S = _f("SL_RETRY_S", 8)

HEARTBEAT_MIN = _i("HEARTBEAT_MIN", 15)
PREWARM = _b("PREWARM", True)                  # fija margen aislado + apalancamiento antes de la 1ª señal
