import asyncio
import json
import logging
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from typing import Any

import websockets
from websockets.exceptions import WebSocketException

from src.config import Settings, settings
from src.models import MarketTick

logger = logging.getLogger(__name__)


class BinanceStreamClient:
    """Асинхронный клиент WebSocket-потока фьючерсов Binance.

    Подключается к комбинированному потоку по целевому и опорному
    инструментам и отдаёт нормализованные объекты `MarketTick`.
    """

    def __init__(self, config: Settings = settings) -> None:
        """Инициализирует клиент с переданной конфигурацией."""
        self.config: Settings = config

    def build_stream_url(self) -> str:
        """Формирует URL комбинированного WebSocket-потока."""
        streams = "/".join(
            f"{symbol.lower()}@aggTrade"
            for symbol in (self.config.target_symbol, self.config.anchor_symbol)
        )
        base = self.config.ws_base_url.rstrip("/")
        return f"{base}?streams={streams}"

    @staticmethod
    def parse_tick(payload: dict[str, Any]) -> MarketTick | None:
        """Преобразует сырое сообщение биржи в `MarketTick`.

        Возвращает `None`, если сообщение не содержит ожидаемых полей сделки.
        """
        data = payload.get("data")
        if not isinstance(data, dict):
            return None

        symbol = data.get("s")
        price_raw = data.get("p")
        event_time_ms = data.get("T")
        volume_raw = data.get("q")

        if symbol is None or price_raw is None:
            return None

        timestamp = (
            datetime.fromtimestamp(float(event_time_ms) / 1000.0, tz=timezone.utc)
            if event_time_ms is not None
            else datetime.now(timezone.utc)
        )
        volume = float(volume_raw) if volume_raw is not None else None

        return MarketTick(
            symbol=str(symbol),
            price=float(price_raw),
            timestamp=timestamp,
            volume=volume,
        )

    async def stream_ticks(self) -> AsyncIterator[MarketTick]:
        """Непрерывно читает тики из WebSocket с автопереподключением."""
        url = self.build_stream_url()

        while True:
            try:
                logger.info("Подключение к потоку: %s", url)
                async with websockets.connect(
                    url, ping_interval=20, ping_timeout=20
                ) as ws:
                    logger.info("Соединение с WebSocket установлено")
                    async for raw_message in ws:
                        try:
                            message = json.loads(raw_message)
                        except json.JSONDecodeError:
                            logger.warning("Получен некорректный JSON: %s", raw_message)
                            continue

                        if not isinstance(message, dict):
                            continue

                        tick = self.parse_tick(message)
                        if tick is not None:
                            yield tick

            except (WebSocketException, OSError, asyncio.TimeoutError) as exc:
                logger.warning(
                    "Поток прерван (%s). Повторное подключение через %.1f сек.",
                    exc,
                    self.config.ws_reconnect_delay_sec,
                )
                await asyncio.sleep(self.config.ws_reconnect_delay_sec)
