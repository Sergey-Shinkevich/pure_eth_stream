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
    from src.models import SignalEvent


class Base(DeclarativeBase):
    """Базовый класс декларативных моделей SQLAlchemy."""


class SignalEventRecord(Base):
    """ORM-модель таблицы сохранённых сигналов в PostgreSQL."""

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
    """Приводит URL вида `postgresql://` к `postgresql+asyncpg://` при необходимости."""
    url = database_url.strip()
    if url.startswith("postgresql://"):
        return url.replace("postgresql://", "postgresql+asyncpg://", 1)
    return url


class SignalRepository:
    """Репозиторий сохранения событий алертов.

    Работает в режиме no-op, если `database_url` не задан,
    и подключается к PostgreSQL через SQLAlchemy + asyncpg при наличии URL.
    """

    def __init__(self, database_url: str | None = None) -> None:
        normalized_url = (
            _normalize_async_pg_url(database_url)
            if database_url and database_url.strip()
            else None
        )
        self._enabled: bool = normalized_url is not None
        self._engine: AsyncEngine | None = None
        self._session_factory: async_sessionmaker[AsyncSession] | None = None

        if normalized_url is not None:
            self._engine = create_async_engine(
                normalized_url,
                pool_pre_ping=True,
            )
            self._session_factory = async_sessionmaker(
                bind=self._engine,
                expire_on_commit=False,
            )

    @property
    def enabled(self) -> bool:
        """Возвращает True, если подключена база данных."""
        return self._enabled

    async def init_schema(self) -> None:
        """Создаёт таблицы в БД, если репозиторий активен."""
        if not self._enabled or self._engine is None:
            return
        async with self._engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

    async def save_signal(self, event: SignalEvent) -> None:
        """Сохраняет событие сигнала в таблицу `signal_events`."""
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

    async def close(self) -> None:
        """Корректно закрывает пул соединений SQLAlchemy."""
        if self._engine is not None:
            await self._engine.dispose()
