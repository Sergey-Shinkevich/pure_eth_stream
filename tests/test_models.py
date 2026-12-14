from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from src.models import MarketTick, SignalEvent, StreamMetrics


def test_market_tick_defaults_and_symbol_normalization() -> None:
    """Проверяет значения по умолчанию и нормализацию тикера в MarketTick."""
    tick = MarketTick(symbol="  ethusdt ", price=3250.5)

    assert tick.symbol == "ETHUSDT"
    assert tick.price == 3250.5
    assert tick.volume is None
    assert tick.timestamp.tzinfo is not None


@pytest.mark.parametrize("bad_price", [0.0, -10.0])
def test_market_tick_rejects_non_positive_price(bad_price: float) -> None:
    """Проверяет, что цена меньше или равна нулю вызывает ValidationError."""
    with pytest.raises(ValidationError):
        MarketTick(symbol="ETHUSDT", price=bad_price)


def test_market_tick_rejects_negative_volume() -> None:
    """Проверяет, что отрицательный объём вызывает ValidationError."""
    with pytest.raises(ValidationError):
        MarketTick(symbol="ETHUSDT", price=3250.5, volume=-0.1)


def test_stream_metrics_creation() -> None:
    """Проверяет создание StreamMetrics с опциональными метриками."""
    now = datetime(2026, 12, 14, 17, 0, tzinfo=timezone.utc)
    metrics = StreamMetrics(
        calculated_at=now,
        window_minutes=60,
        sample_count=15,
        beta=None,
        pure_move_pct=None,
    )

    assert metrics.calculated_at == now
    assert metrics.window_minutes == 60
    assert metrics.sample_count == 15
    assert metrics.beta is None
    assert metrics.pure_move_pct is None


def test_signal_event_defaults_and_symbol_normalization() -> None:
    """Проверяет нормализацию тикеров и дефолтные поля в SignalEvent."""
    event = SignalEvent(
        target_symbol=" ethusdt ",
        anchor_symbol=" btcusdt ",
        beta=1.12,
        pure_move_pct=-1.85,
        threshold_pct=1.0,
    )

    assert event.target_symbol == "ETHUSDT"
    assert event.anchor_symbol == "BTCUSDT"
    assert event.beta == 1.12
    assert event.pure_move_pct == -1.85
    assert event.threshold_pct == 1.0
    assert event.triggered_at.tzinfo is not None


@pytest.mark.parametrize("bad_threshold", [0.0, -0.5])
def test_signal_event_rejects_non_positive_threshold(bad_threshold: float) -> None:
    """Проверяет, что порог меньше или равен нулю вызывает ValidationError."""
    with pytest.raises(ValidationError):
        SignalEvent(
            beta=1.0,
            pure_move_pct=1.5,
            threshold_pct=bad_threshold,
        )
