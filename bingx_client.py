"""Cliente asíncrono BingX Perpetual Futures (USDT-M).

Firma según la guía oficial: parámetros ordenados por clave (ASCII), firma HMAC-SHA256 sobre la cadena SIN
codificar, y en la URL se codifican solo los valores que contienen '{' o '[' (SL/TP adjuntos en JSON).
"""
import asyncio
import hashlib
import hmac
import logging
import time
from typing import Dict, List, Optional
from urllib.parse import quote

import httpx

import config

log = logging.getLogger("bingx")


class BingXError(Exception):
    def __init__(self, code, msg, path=""):
        super().__init__(f"BingX {path} code={code} msg={msg}")
        self.code = code
        self.msg = str(msg)


def fmt(x) -> str:
    """Número/valor -> texto sin notación científica (BingX rechaza 1e-05)."""
    if isinstance(x, bool):
        return "true" if x else "false"
    if isinstance(x, float):
        return f"{x:.12f}".rstrip("0").rstrip(".") or "0"
    if isinstance(x, dict):
        return to_json(x)
    return str(x)


def to_json(d: Dict) -> str:
    """JSON compacto con números como números JSON (no strings) y sin exponentes."""
    parts = []
    for k, v in d.items():
        if v is None:
            continue
        if isinstance(v, bool):
            js = "true" if v else "false"
        elif isinstance(v, (int, float)):
            js = fmt(float(v)) if isinstance(v, float) else str(v)
        else:
            js = '"' + str(v).replace('"', "") + '"'
        parts.append(f'"{k}":{js}')
    return "{" + ",".join(parts) + "}"


def build_query(params: Dict, secret: Optional[str]) -> str:
    """Cadena canónica ordenada -> firma -> query con valores JSON codificados."""
    items = sorted((k, fmt(v)) for k, v in params.items() if v is not None)
    canonical = "&".join(f"{k}={v}" for k, v in items)
    if secret is None:
        return canonical
    sig = hmac.new(secret.encode(), canonical.encode(), hashlib.sha256).hexdigest()
    enc = "&".join(f"{k}={quote(v, safe='') if ('{' in v or '[' in v) else v}" for k, v in items)
    return (enc + "&" if enc else "") + f"signature={sig}"


class BingXClient:
    def __init__(self, key: str, secret: str, base_url: Optional[str] = None):
        self.key, self.secret = key, secret
        self.http = httpx.AsyncClient(
            base_url=base_url or config.BINGX_BASE_URL,
            timeout=httpx.Timeout(8.0, connect=5.0),
            limits=httpx.Limits(max_connections=20, max_keepalive_connections=10, keepalive_expiry=90),
            headers={"X-BX-APIKEY": key} if key else {},
        )
        self.offset = 0
        self.sem = asyncio.Semaphore(8)
        self.rtt_ms: List[float] = []

    async def _req(self, method: str, path: str, params: Optional[Dict] = None,
                   signed: bool = False, retries: int = 0):
        last = None
        for attempt in range(retries + 1):
            p = {k: v for k, v in (params or {}).items() if v is not None}
            if signed:
                p["timestamp"] = int(time.time() * 1000) + self.offset
                p["recvWindow"] = 5000
            qs = build_query(p, self.secret if signed else None)
            try:
                async with self.sem:
                    t0 = time.perf_counter()
                    r = await self.http.request(method, f"{path}?{qs}" if qs else path)
                    self.rtt_ms.append((time.perf_counter() - t0) * 1000)
                    if len(self.rtt_ms) > 200:
                        del self.rtt_ms[:100]
                if r.status_code in (429, 418):
                    raise BingXError(r.status_code, "rate limit", path)
                try:
                    j = r.json()
                except Exception:
                    r.raise_for_status()
                    raise
                code = j.get("code", 0)
                if str(code) != "0":
                    raise BingXError(code, j.get("msg"), path)
                return j.get("data")
            except BingXError as e:
                # solo reintentos de lectura ante rate limit
                if e.code in (429, 418, 100410) and attempt < retries:
                    last = e
                    await asyncio.sleep(1.0 * (attempt + 1))
                    continue
                raise
            except (httpx.TimeoutException, httpx.TransportError) as e:
                last = e
                if attempt >= retries:
                    raise
                await asyncio.sleep(0.4 * (attempt + 1))
        raise last  # pragma: no cover

    # ------------------------------------------------------------------ público
    async def server_time(self) -> int:
        d = await self._req("GET", "/openApi/swap/v2/server/time", retries=2)
        return int(d["serverTime"])

    async def sync_time(self):
        t0 = time.time()
        st = await self.server_time()
        t1 = time.time()
        self.offset = int(st - (t0 + t1) / 2 * 1000)

    async def contracts(self) -> Dict[str, Dict]:
        d = await self._req("GET", "/openApi/swap/v2/quote/contracts", retries=2)
        return {c["symbol"]: c for c in d}

    async def tickers(self) -> Dict[str, Dict]:
        d = await self._req("GET", "/openApi/swap/v2/quote/ticker", retries=2)
        if isinstance(d, dict):
            d = [d]
        return {t["symbol"]: t for t in (d or []) if "symbol" in t}

    async def price(self, symbol: str) -> float:
        d = await self._req("GET", "/openApi/swap/v2/quote/price", {"symbol": symbol}, retries=1)
        if isinstance(d, list):
            d = d[0]
        return float(d["price"])

    async def depth(self, symbol: str, limit: int = 20) -> Dict:
        return await self._req("GET", "/openApi/swap/v2/quote/depth",
                               {"symbol": symbol, "limit": limit}, retries=1)

    async def klines(self, symbol: str, interval: str, limit: int) -> List[Dict]:
        d = await self._req("GET", "/openApi/swap/v3/quote/klines",
                            {"symbol": symbol, "interval": interval, "limit": limit}, retries=2)
        return sorted(d or [], key=lambda k: int(k["time"]))

    # ------------------------------------------------------------------ cuenta
    async def balance(self) -> Dict:
        try:
            d = await self._req("GET", "/openApi/swap/v3/user/balance", signed=True, retries=1)
            if isinstance(d, list):
                for b in d:
                    if str(b.get("asset", "")).upper() == "USDT":
                        return b
                if d:
                    return d[0]
        except BingXError as e:
            log.debug("balance v3 no disponible (%s); uso v2", e)
        d = await self._req("GET", "/openApi/swap/v2/user/balance", signed=True, retries=1)
        return d["balance"] if isinstance(d, dict) and "balance" in d else d

    async def commission_rate(self) -> Optional[float]:
        d = await self._req("GET", "/openApi/swap/v2/user/commissionRate", signed=True, retries=1)
        c = (d or {}).get("commission", d) or {}
        v = c.get("takerCommissionRate")
        return float(v) if v is not None else None

    async def positions(self, symbol: Optional[str] = None) -> List[Dict]:
        d = await self._req("GET", "/openApi/swap/v2/user/positions",
                            {"symbol": symbol}, signed=True, retries=1)
        if d is None:
            return []
        if not isinstance(d, list):
            # nunca devolver [] ante una respuesta rara: el bot creería que no hay posiciones
            raise BingXError("format", f"respuesta inesperada de positions: {str(d)[:120]}", "positions")
        return d

    async def open_orders(self, symbol: Optional[str] = None) -> List[Dict]:
        d = await self._req("GET", "/openApi/swap/v2/trade/openOrders",
                            {"symbol": symbol}, signed=True, retries=1)
        if isinstance(d, dict):
            return d.get("orders") or []
        return d if isinstance(d, list) else []

    async def query_order(self, symbol: str, order_id=None, client_order_id: Optional[str] = None) -> Dict:
        d = await self._req("GET", "/openApi/swap/v2/trade/order",
                            {"symbol": symbol, "orderId": order_id, "clientOrderId": client_order_id},
                            signed=True, retries=1)
        return (d or {}).get("order", d) or {}

    async def income(self, symbol: str, start_ms: int, end_ms: Optional[int] = None) -> List[Dict]:
        d = await self._req("GET", "/openApi/swap/v2/user/income",
                            {"symbol": symbol, "startTime": start_ms, "endTime": end_ms, "limit": 200},
                            signed=True, retries=1)
        return d if isinstance(d, list) else []

    async def hedge_mode(self) -> bool:
        d = await self._req("GET", "/openApi/swap/v1/positionSide/dual", signed=True, retries=1)
        return str((d or {}).get("dualSidePosition")).lower() == "true"

    async def set_margin_type(self, symbol: str, mtype: str = "ISOLATED"):
        return await self._req("POST", "/openApi/swap/v2/trade/marginType",
                               {"symbol": symbol, "marginType": mtype}, signed=True)

    async def set_leverage(self, symbol: str, side: str, leverage: int):
        return await self._req("POST", "/openApi/swap/v2/trade/leverage",
                               {"symbol": symbol, "side": side, "leverage": leverage}, signed=True)

    # ---------------------------------------------- órdenes (SIN reintento automático: evita duplicados)
    @staticmethod
    def _order_params(symbol, side, position_side, otype, quantity, stop_price=None, price=None,
                      reduce_only=None, working_type=None, client_order_id=None,
                      stop_loss: Optional[Dict] = None, take_profit: Optional[Dict] = None):
        return {
            "symbol": symbol, "side": side, "positionSide": position_side, "type": otype,
            "quantity": quantity, "stopPrice": stop_price, "price": price,
            "reduceOnly": reduce_only, "workingType": working_type,
            "clientOrderId": client_order_id,
            "stopLoss": to_json(stop_loss) if stop_loss else None,
            "takeProfit": to_json(take_profit) if take_profit else None,
        }

    async def order(self, *a, **kw) -> Dict:
        d = await self._req("POST", "/openApi/swap/v2/trade/order", self._order_params(*a, **kw), signed=True)
        return (d or {}).get("order", d) or {}

    async def test_order(self, *a, **kw) -> Dict:
        d = await self._req("POST", "/openApi/swap/v2/trade/order/test",
                            self._order_params(*a, **kw), signed=True)
        return (d or {}).get("order", d) or {}

    async def cancel_order(self, symbol: str, order_id) -> Dict:
        return await self._req("DELETE", "/openApi/swap/v2/trade/order",
                               {"symbol": symbol, "orderId": order_id}, signed=True)

    async def cancel_all(self, symbol: str) -> Dict:
        return await self._req("DELETE", "/openApi/swap/v2/trade/allOpenOrders",
                               {"symbol": symbol}, signed=True)

    def rtt(self) -> float:
        xs = sorted(self.rtt_ms[-50:])
        return xs[len(xs) // 2] if xs else 0.0


def order_id_of(o: Dict) -> Optional[str]:
    v = o.get("orderID") or o.get("orderId")
    return str(v) if v not in (None, "", 0) else None
