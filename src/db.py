from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING

from sqlalchemy import DateTime, Float, Integer, String, func
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

if TYPE_CHECKING:
    from src.config import Settings
    from src.models import SignalEvent


class Base(DeclarativeBase):
    """Базовый класс декларативных моделей SQLAlchemy."""


class SignalEventRecord(Base):
    """ORM-модель таблицы сохранённых событий алертов."""

    __tablename__ = "signal_events"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    triggered_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )
    target_symbol: Mapped[str] = mapped_column(String(20), nullable=False, index=True)
    anchor_symbol: Mapped[str] = mapped_column(String(20), nullable=False)
    beta: Mapped[float] = mapped_column(Float, nullable=False)
    pure_move_pct: Mapped[float] = mapped_column(Float, nullable=False)
    threshold_pct: Mapped[float] = mapped_column(Float, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )


def _normalize_async_pg_url(database_url: str) -> str:
    """Нормализует URL подключения к драйверу `postgresql+asyncpg`."""
    url = database_url.strip()
    if url.startswith("postgresql://"):
        return url.replace("postgresql://", "postgresql+asyncpg://", 1)
    return url


class SignalRepository:
    """Хранилище событий алертов на базе PostgreSQL и SQLAlchemy.

    При `config.db_enabled == False` работает в режиме no-op без подключения к БД.
    """

    def __init__(self, config: Settings) -> None:
        self._enabled: bool = config.db_enabled
        self._engine: AsyncEngine | None = None
        self._session_factory: async_sessionmaker[AsyncSession] | None = None

        if self._enabled and config.database_url:
            async_url = _normalize_async_pg_url(config.database_url)
            self._engine = create_async_engine(async_url, pool_pre_ping=True)
            self._session_factory = async_sessionmaker(
                bind=self._engine,
                expire_on_commit=False,
            )

    @property
    def enabled(self) -> bool:
        """Возвращает True, если подключена база данных."""
        return self._enabled

    async def create_tables(self) -> None:
        """Создаёт таблицу `signal_events`, если база данных включена."""
        if not self._enabled or self._engine is None:
            return
        async with self._engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

    async def save_event(self, event: SignalEvent) -> None:
        """Сохраняет событие `SignalEvent` в PostgreSQL."""
        if not self._enabled or self._session_factory is None:
            return

        record = SignalEventRecord(
            triggered_at=event.triggered_at,
            target_symbol=event.target_symbol,
            anchor_symbol=event.anchor_symbol,
            beta=event.beta,
            pure_move_pct=event.pure_move_pct,
            threshold_pct=event.threshold_pct,
        )
        async with self._session_factory() as session:
            session.add(record)
            await session.commit()

    async def dispose(self) -> None:
        """Освобождает ресурсы движка SQLAlchemy при остановке."""
        if self._engine is not None:
            await self._engine.dispose()