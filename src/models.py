from datetime import datetime, timezone

from pydantic import BaseModel, Field, field_validator


class MarketTick(BaseModel):
    """Входящий рыночный тик или сделка по инструменту.

    Представляет нормализованное событие из потока котировок
    (например, `ETHUSDT` или `BTCUSDT`).
    """

    symbol: str = Field(..., min_length=2)
    price: float = Field(..., gt=0.0)
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    volume: float | None = Field(default=None, ge=0.0)

    @field_validator("symbol")
    @classmethod
    def normalize_symbol(cls, value: str) -> str:
        """Приводит тикер инструмента к верхнему регистру без лишних пробелов."""
        return value.strip().upper()


class StreamMetrics(BaseModel):
    """Текущие расчётные показатели на скользящем окне.

    Содержит срез состояния расчётов по очищенной доходности
    и оценке чувствительности к опорному инструменту.
    """

    calculated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    window_minutes: int = Field(..., gt=0)
    sample_count: int = Field(..., ge=0)
    beta: float | None = Field(default=None)
    pure_move_pct: float | None = Field(default=None)


class SignalEvent(BaseModel):
    """Событие превышения порога очищенного движения целевого актива.

    Формируется, когда накопленное чистое движение по `target_symbol`
    превышает заданный порог с учётом кулдауна между уведомлениями.
    """

    triggered_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    target_symbol: str = Field(default="ETHUSDT", min_length=2)
    anchor_symbol: str = Field(default="BTCUSDT", min_length=2)
    beta: float
    pure_move_pct: float
    threshold_pct: float = Field(..., gt=0.0)

    @field_validator("target_symbol", "anchor_symbol")
    @classmethod
    def normalize_symbols(cls, value: str) -> str:
        """Нормализует тикеры целевого и опорного инструментов."""
        return value.strip().upper()
