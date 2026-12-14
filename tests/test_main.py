from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from main import _consume_stream, configure_logging, emit_alert, main, run_pipeline
from src.config import Settings
from src.models import MarketTick, SignalEvent, StreamMetrics


def _make_config() -> Settings:
    """Создаёт изолированную конфигурацию для тестов main.py."""
    return Settings.model_construct(
        _env_file=None,
        target_symbol="ETHUSDT",
        anchor_symbol="BTCUSDT",
        log_level="DEBUG",
        database_url=None,
    )


def _make_event(*, pure_move_pct: float = 2.5) -> SignalEvent:
    """Формирует тестовое событие SignalEvent."""
    return SignalEvent(
        triggered_at=datetime(2026, 12, 14, 17, 0, 0, tzinfo=timezone.utc),
        target_symbol="ETHUSDT",
        anchor_symbol="BTCUSDT",
        beta=0.5,
        pure_move_pct=pure_move_pct,
        threshold_pct=1.0,
    )


def test_configure_logging_sets_level_and_fallback() -> None:
    """Проверяет применение уровня логирования и откат к INFO при неизвестном значении."""
    cfg_debug = Settings.model_construct(_env_file=None, log_level="debug")
    configure_logging(cfg_debug)
    assert logging.getLogger("pure_eth_stream").level == logging.DEBUG

    cfg_unknown = Settings.model_construct(_env_file=None, log_level="UNKNOWN_LEVEL")
    configure_logging(cfg_unknown)
    assert logging.getLogger("pure_eth_stream").level == logging.INFO


@pytest.mark.asyncio
async def test_emit_alert_saves_event_and_swallows_repository_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Проверяет сохранение события и устойчивость при ошибке репозитория."""
    repo = MagicMock()
    repo.save_event = AsyncMock()
    event = _make_event(pure_move_pct=-1.8)

    with caplog.at_level(logging.WARNING, logger="pure_eth_stream"):
        await emit_alert(event, repo)

    repo.save_event.assert_awaited_once_with(event)
    assert any("PURE MOVE ALERT [DOWN]" in rec.message for rec in caplog.records)

    failing_repo = MagicMock()
    failing_repo.save_event = AsyncMock(side_effect=RuntimeError("db down"))

    with caplog.at_level(logging.ERROR, logger="pure_eth_stream"):
        await emit_alert(event, failing_repo)

    assert any("Не удалось сохранить SignalEvent в хранилище" in rec.message for rec in caplog.records)


@pytest.mark.asyncio
async def test_consume_stream_emits_alert_and_stops_on_event() -> None:
    """Проверяет передачу тиков в анализатор, вызов emit_alert и остановку по stop_event."""
    ts = datetime(2026, 12, 14, 17, 0, 0, tzinfo=timezone.utc)
    tick1 = MarketTick(symbol="ETHUSDT", price=3000.0, timestamp=ts)
    tick2 = MarketTick(symbol="BTCUSDT", price=60000.0, timestamp=ts)
    event = _make_event(pure_move_pct=1.5)
    metrics = StreamMetrics(
        calculated_at=ts,
        window_minutes=60,
        sample_count=10,
        beta=0.5,
        pure_move_pct=1.5,
    )

    stop_event = asyncio.Event()

    async def _fake_stream() -> AsyncIterator[MarketTick]:
        yield tick1
        stop_event.set()
        yield tick2

    stream_client = MagicMock()
    stream_client.stream_ticks = _fake_stream

    analyzer = MagicMock()
    analyzer.process_tick.side_effect = [(metrics, event)]

    repo = MagicMock()
    repo.save_event = AsyncMock()

    with patch("main.emit_alert", new=AsyncMock()) as alert_mock:
        await _consume_stream(stream_client, analyzer, repo, stop_event)

    assert analyzer.process_tick.call_count == 1
    analyzer.process_tick.assert_called_once_with(tick1)
    alert_mock.assert_awaited_once_with(event, repo)


@pytest.mark.asyncio
async def test_run_pipeline_initializes_and_disposes_resources() -> None:
    """Проверяет создание таблиц, запуск стрима и освобождение ресурсов в finally."""
    cfg = _make_config()
    ts = datetime(2026, 12, 14, 17, 0, 0, tzinfo=timezone.utc)
    tick = MarketTick(symbol="ETHUSDT", price=3100.0, timestamp=ts)

    async def _one_tick_stream() -> AsyncIterator[MarketTick]:
        yield tick

    mock_stream = MagicMock()
    mock_stream.stream_ticks = _one_tick_stream

    mock_analyzer = MagicMock()
    mock_analyzer.process_tick.return_value = (
        StreamMetrics(
            calculated_at=ts,
            window_minutes=60,
            sample_count=1,
            beta=None,
            pure_move_pct=None,
        ),
        None,
    )

    mock_repo = MagicMock()
    mock_repo.create_tables = AsyncMock()
    mock_repo.dispose = AsyncMock()

    with (
        patch("main.BinanceStreamClient", return_value=mock_stream),
        patch("main.PureMoveAnalyzer", return_value=mock_analyzer),
        patch("main.SignalRepository", return_value=mock_repo),
    ):
        await run_pipeline(config=cfg)

    mock_repo.create_tables.assert_awaited_once()
    mock_repo.dispose.assert_awaited_once()


def test_main_exits_cleanly_on_keyboard_interrupt() -> None:
    """Проверяет штатный выход с кодом 0 при KeyboardInterrupt в main()."""

    def _raise_keyboard_interrupt(coro: object) -> None:
        close = getattr(coro, "close", None)
        if callable(close):
            close()
        raise KeyboardInterrupt

    with (
        patch("main.asyncio.run", side_effect=_raise_keyboard_interrupt),
        pytest.raises(SystemExit) as exc_info,
    ):
        main()

    assert exc_info.value.code == 0
