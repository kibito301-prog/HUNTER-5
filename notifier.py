"""Telegram en segundo plano: enviar un aviso nunca retrasa una orden (la cola se vacía aparte)."""
import asyncio
import logging
import time

import httpx

import config

log = logging.getLogger("notify")


def _clean(s: str) -> str:
    """Nunca dejar el token de Telegram en logs ni mensajes de error."""
    if config.TELEGRAM_TOKEN:
        s = s.replace(config.TELEGRAM_TOKEN, "***")
    return s


class Notifier:
    def __init__(self):
        self.enabled = bool(config.TELEGRAM_TOKEN and config.TELEGRAM_CHAT_ID)
        self.http = httpx.AsyncClient(timeout=10) if self.enabled else None
        self.q = None
        self.worker = None
        self.last = 0.0

    async def send(self, text: str):
        log.info(text.replace("\n", " | "))
        if not self.enabled:
            return
        if self.q is None:
            self.q = asyncio.Queue()
        if self.worker is None or self.worker.done():
            self.worker = asyncio.create_task(self._run())
        self.q.put_nowait(text)

    async def _run(self):
        while True:
            text = await self.q.get()
            try:
                await self._post(text)
            finally:
                self.q.task_done()

    async def _post(self, text: str):
        wait = 1.05 - (time.monotonic() - self.last)       # Telegram limita ~1 msg/s por chat
        if wait > 0:
            await asyncio.sleep(wait)
        for attempt in range(3):
            try:
                r = await self.http.post(
                    f"https://api.telegram.org/bot{config.TELEGRAM_TOKEN}/sendMessage",
                    json={"chat_id": config.TELEGRAM_CHAT_ID, "text": text[:4000],
                          "disable_web_page_preview": True})
                if r.status_code == 429:
                    retry = float(((r.json() or {}).get("parameters") or {}).get("retry_after", 3))
                    await asyncio.sleep(min(retry, 30))
                    continue
                r.raise_for_status()
                break
            except Exception as e:
                log.error("Telegram: %s", _clean(str(e)))
                await asyncio.sleep(1 + attempt)
        self.last = time.monotonic()

    async def flush(self, timeout: float = 15):
        """Espera a que salgan los avisos pendientes (apagado / caída)."""
        if self.q is None:
            return
        try:
            await asyncio.wait_for(self.q.join(), timeout)
        except asyncio.TimeoutError:
            pass
