from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from websockets.exceptions import WebSocketException

from src.config import Settings
from src.models import MarketTick
from src.stream import BinanceStreamClient


def _make_config(*, reconnect_delay: float = 0.5) -> Settings:
    """Создаёт изолированную конфигурацию для тестов BinanceStreamClient."""
    return Settings.model_construct(
        _env_file=None,
        target_symbol="ethusdt",
        anchor_symbol="btcusdt",
        ws_base_url="wss://stream.binance.com:9443/stream/",
        ws_reconnect_delay_sec=reconnect_delay,
        database_url=None,
    )


def test_build_stream_url() -> None:
    """Проверяет сборку комбинированного URL потока в нижнем регистре."""
    client = BinanceStreamClient(config=_make_config())
    url = client.build_stream_url()

    assert url == "wss://stream.binance.com:9443/stream?streams=ethusdt@aggTrade/btcusdt@aggTrade"


def test_parse_tick_valid_and_optional_fields() -> None:
    """Проверяет парсинг валидного aggTrade сообщения и опциональных полей."""
    ts_ms = 1_765_731_600_500  # 2025-12-14 17:00:00.500 UTC
    payload: dict[str, Any] = {
        "stream": "ethusdt@aggTrade",
        "data": {
            "s": "ethusdt",
            "p": "3125.5",
            "T": ts_ms,
            "q": "1.25",
        },
    }

    tick = BinanceStreamClient.parse_tick(payload)

    assert isinstance(tick, MarketTick)
    assert tick.symbol == "ETHUSDT"
    assert tick.price == pytest.approx(3125.5)
    assert tick.volume == pytest.approx(1.25)
    assert tick.timestamp == datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)


def test_parse_tick_without_event_time_uses_utc_now() -> None:
    """Проверяет подстановку UTC timestamp при отсутствии поля T."""
    payload: dict[str, Any] = {
        "data": {
            "s": "BTCUSDT",
            "p": "65000.0",
            "q": None,
        }
    }

    tick = BinanceStreamClient.parse_tick(payload)

    assert tick is not None
    assert tick.symbol == "BTCUSDT"
    assert tick.price == pytest.approx(65000.0)
    assert tick.volume is None
    assert tick.timestamp.tzinfo == timezone.utc


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"data": "not-a-dict"},
        {"data": {"p": "3000.0"}},
        {"data": {"s": "ETHUSDT"}},
    ],
)
def test_parse_tick_returns_none_for_incomplete_payload(payload: dict[str, Any]) -> None:
    """Проверяет возврат None при отсутствии data или обязательных полей s/p."""
    assert BinanceStreamClient.parse_tick(payload) is None


@pytest.mark.asyncio
async def test_stream_ticks_skips_invalid_json_and_yields_valid_tick() -> None:
    """Проверяет пропуск невалидного JSON и выдачу распарсенного MarketTick."""
    valid_msg = json.dumps(
        {
            "stream": "ethusdt@aggTrade",
            "data": {"s": "ETHUSDT", "p": "3200.0", "T": 1_765_731_600_000, "q": "2.5"},
        }
    )

    class _FakeWS:
        def __init__(self, messages: list[str]) -> None:
            self._messages = iter(messages)

        def __aiter__(self) -> _FakeWS:
            return self

        async def __anext__(self) -> str:
            try:
                return next(self._messages)
            except StopIteration as exc:
                raise StopAsyncIteration from exc

    class _FakeConnectCM:
        def __init__(self, ws: _FakeWS) -> None:
            self._ws = ws

        async def __aenter__(self) -> _FakeWS:
            return self._ws

        async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
            return None

    fake_ws = _FakeWS(["not-json{{{", valid_msg])
    client = BinanceStreamClient(config=_make_config())

    collected: list[MarketTick] = []
    with patch("src.stream.websockets.connect", return_value=_FakeConnectCM(fake_ws)):
        async for tick in client.stream_ticks():
            collected.append(tick)
            break

    assert len(collected) == 1
    assert collected[0].symbol == "ETHUSDT"
    assert collected[0].price == pytest.approx(3200.0)
    assert collected[0].volume == pytest.approx(2.5)


@pytest.mark.asyncio
async def test_stream_ticks_reconnects_after_websocket_error() -> None:
    """Проверяет паузу перед реконнектом и повторное подключение после ошибки сокета."""
    valid_msg = json.dumps(
        {
            "stream": "btcusdt@aggTrade",
            "data": {"s": "BTCUSDT", "p": "64000.0", "T": 1_765_731_600_000, "q": "0.5"},
        }
    )

    class _SecondWS:
        def __init__(self) -> None:
            self._sent = False

        def __aiter__(self) -> _SecondWS:
            return self

        async def __anext__(self) -> str:
            if self._sent:
                raise StopAsyncIteration
            self._sent = True
            return valid_msg

    class _FailOnceConnectCM:
        async def __aenter__(self) -> Any:
            raise WebSocketException("connection reset")

        async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
            return None

    class _SuccessConnectCM:
        def __init__(self, ws: _SecondWS) -> None:
            self._ws = ws

        async def __aenter__(self) -> _SecondWS:
            return self._ws

        async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
            return None

    client = BinanceStreamClient(config=_make_config(reconnect_delay=0.5))
    sleep_mock = AsyncMock()
    connect_calls = [_FailOnceConnectCM(), _SuccessConnectCM(_SecondWS())]

    with (
        patch("src.stream.websockets.connect", side_effect=connect_calls),
        patch("src.stream.asyncio.sleep", new=sleep_mock),
    ):
        async for tick in client.stream_ticks():
            assert tick.symbol == "BTCUSDT"
            assert tick.price == pytest.approx(64000.0)
            break

    sleep_mock.assert_awaited_once_with(0.5)
