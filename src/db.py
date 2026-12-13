from datetime import datetime, timezone

from sqlalchemy import DateTime, Float, String, create_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, sessionmaker

from src.config import Settings, settings
from src.models import SignalEvent


class Base(DeclarativeBase):
    """Базовый класс декларативных моделей SQLAlchemy."""


class SignalEventRecord(Base):
    """Таблица сохранённых событий превышения порога очищенного движения."""

    __tablename__ = "signal_events"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    triggered_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        index=True,
    )
    target_symbol: Mapped[str] = mapped_column(String(20), index=True)
    anchor_symbol: Mapped[str] = mapped_column(String(20))
    beta: Mapped[float] = mapped_column(Float)
    pure_move_pct: Mapped[float] = mapped_column(Float)
    threshold_pct: Mapped[float] = mapped_column(Float)


class SignalRepository:
    """Репозиторий для опционального сохранения событий срабатывания в БД.

    Если `config.db_enabled` возвращает `False`, движок не создаётся,
    а вызовы сохранения проходят без ошибок.
    """

    def __init__(self, config: Settings = settings) -> None:
        """Инициализирует подключение к БД, если задан `database_url`."""
        self.config: Settings = config
        self._engine = (
            create_engine(config.database_url, pool_pre_ping=True)
            if config.db_enabled and config.database_url
            else None
        )
        self._session_factory: sessionmaker[Session] | None = (
            sessionmaker(bind=self._engine, expire_on_commit=False)
            if self._engine is not None
            else None
        )

    def create_tables(self) -> None:
        """Создаёт таблицы в БД, если подключение активно."""
        if self._engine is None:
            return
        Base.metadata.create_all(self._engine)

    def save_event(self, event: SignalEvent) -> None:
        """Сохраняет событие `SignalEvent` в таблицу `signal_events`."""
        if self._session_factory is None:
            return

        record = SignalEventRecord(
            triggered_at=event.triggered_at,
            target_symbol=event.target_symbol,
            anchor_symbol=event.anchor_symbol,
            beta=event.beta,
            pure_move_pct=event.pure_move_pct,
            threshold_pct=event.threshold_pct,
        )
        with self._session_factory() as session:
            session.add(record)
            session.commit()

    def dispose(self) -> None:
        """Освобождает пул соединений при завершении работы."""
        if self._engine is not None:
            self._engine.dispose()