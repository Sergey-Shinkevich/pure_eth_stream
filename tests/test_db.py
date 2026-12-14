from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.config import Settings
from src.db import Base, SignalEventRecord, SignalRepository, _normalize_async_pg_url
from src.models import SignalEvent


def _make_settings(*, database_url: str | None = None) -> Settings:
    """Создаёт конфигурацию для тестов SignalRepository."""
    return Settings(
        target_symbol="ETHUSDT",
        anchor_symbol="BTCUSDT",
        database_url=database_url,
    )


def _make_event() -> SignalEvent:
    """Формирует тестовое событие SignalEvent."""
    return SignalEvent(
        triggered_at=datetime(2026, 12, 14, 17, 0, 0, tzinfo=timezone.utc),
        target_symbol="ETHUSDT",
        anchor_symbol="BTCUSDT",
        beta=0.45,
        pure_move_pct=2.35,
        threshold_pct=1.0,
    )


def test_normalize_async_pg_url() -> None:
    """Проверяет нормализацию строки подключения для asyncpg."""
    assert (
        _normalize_async_pg_url("  postgresql://user:pass@localhost:5432/stream  ")
        == "postgresql+asyncpg://user:pass@localhost:5432/stream"
    )
    assert (
        _normalize_async_pg_url("postgresql+asyncpg://user:pass@localhost:5432/stream")
        == "postgresql+asyncpg://user:pass@localhost:5432/stream"
    )


@pytest.mark.asyncio
async def test_repository_noop_when_disabled() -> None:
    """Проверяет работу репозитория в режиме no-op при выключенной БД."""
    repo = SignalRepository(config=_make_settings(database_url=None))

    assert repo.enabled is False
    assert repo._engine is None
    assert repo._session_factory is None

    await repo.create_tables()
    await repo.save_event(_make_event())
    await repo.dispose()


@pytest.mark.asyncio
async def test_create_tables_and_dispose_when_enabled() -> None:
    """Проверяет создание схемы и освобождение движка при включённой БД."""
    mock_conn = MagicMock()
    mock_conn.run_sync = AsyncMock()

    mock_begin_cm = MagicMock()
    mock_begin_cm.__aenter__ = AsyncMock(return_value=mock_conn)
    mock_begin_cm.__aexit__ = AsyncMock(return_value=None)

    mock_engine = MagicMock()
    mock_engine.begin.return_value = mock_begin_cm
    mock_engine.dispose = AsyncMock()

    cfg = _make_settings(database_url="postgresql://user:pass@localhost:5432/pure_eth")

    with patch("src.db.create_async_engine", return_value=mock_engine) as create_engine_mock:
        repo = SignalRepository(config=cfg)
        assert repo.enabled is True
        create_engine_mock.assert_called_once_with(
            "postgresql+asyncpg://user:pass@localhost:5432/pure_eth",
            pool_pre_ping=True,
        )

        await repo.create_tables()
        mock_conn.run_sync.assert_awaited_once_with(Base.metadata.create_all)

        await repo.dispose()
        mock_engine.dispose.assert_awaited_once()


@pytest.mark.asyncio
async def test_save_event_persists_signal_record() -> None:
    """Проверяет сохранение SignalEvent в сессии SQLAlchemy и коммит."""
    saved_objects: list[Any] = []

    mock_session = MagicMock()
    mock_session.add.side_effect = saved_objects.append
    mock_session.commit = AsyncMock()

    mock_session_cm = MagicMock()
    mock_session_cm.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session_cm.__aexit__ = AsyncMock(return_value=None)

    mock_session_factory = MagicMock(return_value=mock_session_cm)
    mock_engine = MagicMock()
    mock_engine.dispose = AsyncMock()

    event = _make_event()
    cfg = _make_settings(database_url="postgresql://user:pass@localhost:5432/pure_eth")

    with (
        patch("src.db.create_async_engine", return_value=mock_engine),
        patch("src.db.async_sessionmaker", return_value=mock_session_factory),
    ):
        repo = SignalRepository(config=cfg)
        await repo.save_event(event)

    assert len(saved_objects) == 1
    record = saved_objects[0]
    assert isinstance(record, SignalEventRecord)
    assert record.triggered_at == event.triggered_at
    assert record.target_symbol == event.target_symbol
    assert record.anchor_symbol == event.anchor_symbol
    assert record.beta == pytest.approx(event.beta)
    assert record.pure_move_pct == pytest.approx(event.pure_move_pct)
    assert record.threshold_pct == pytest.approx(event.threshold_pct)
    mock_session.commit.assert_awaited_once()
