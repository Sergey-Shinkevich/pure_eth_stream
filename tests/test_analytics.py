from datetime import datetime, timedelta, timezone

import pytest

from src.analytics import PureMoveAnalyzer
from src.config import Settings
from src.models import MarketTick


def _make_config(
    *,
    window_minutes: int = 1,
    threshold_pct: float = 1.0,
    cooldown_sec: int = 60,
    min_samples_for_beta: int = 2,
) -> Settings:
    """Создаёт конфигурацию для изолированных тестов PureMoveAnalyzer."""
    return Settings(
        target_symbol="ETHUSDT",
        anchor_symbol="BTCUSDT",
        window_minutes=window_minutes,
        threshold_pct=threshold_pct,
        cooldown_sec=cooldown_sec,
        min_samples_for_beta=min_samples_for_beta,
        database_url=None,
    )


def _tick(symbol: str, price: float, ts: datetime) -> MarketTick:
    """Формирует рыночный тик с заданной UTC-меткой времени."""
    return MarketTick(symbol=symbol, price=price, timestamp=ts)


def test_init_rejects_non_positive_sample_interval() -> None:
    """Проверяет, что sample_interval_sec <= 0 вызывает ValueError."""
    with pytest.raises(ValueError):
        PureMoveAnalyzer(config=_make_config(), sample_interval_sec=0.0)


def test_warming_up_until_both_symbols_and_min_samples() -> None:
    """Проверяет отсутствие расчётных метрик и сигналов на этапе прогрева."""
    cfg = _make_config(min_samples_for_beta=3)
    analyzer = PureMoveAnalyzer(config=cfg, sample_interval_sec=1.0)
    t0 = datetime(2026, 12, 14, 17, 0, 0, tzinfo=timezone.utc)

    metrics, signal = analyzer.process_tick(_tick("ETHUSDT", 3000.0, t0))
    assert signal is None
    assert metrics.sample_count == 0
    assert metrics.beta is None
    assert metrics.pure_move_pct is None

    metrics, signal = analyzer.process_tick(_tick("BTCUSDT", 60000.0, t0 + timedelta(seconds=1)))
    assert signal is None
    assert metrics.sample_count == 0
    assert metrics.beta is None


def test_correlated_move_filters_out_anchor_effect() -> None:
    """Проверяет beta ~ 1.0 и pure_move_pct ~ 0.0 при синхронных разных доходностях."""
    cfg = _make_config(threshold_pct=1.0, cooldown_sec=30, min_samples_for_beta=2)
    analyzer = PureMoveAnalyzer(config=cfg, sample_interval_sec=1.0)
    t0 = datetime(2026, 12, 14, 17, 0, 0, tzinfo=timezone.utc)

    # t0: стартовые цены и первый сэмпл
    analyzer.process_tick(_tick("ETHUSDT", 100.0, t0))
    analyzer.process_tick(_tick("BTCUSDT", 50000.0, t0))

    # t0 + 0.5s: задаём новые цены (+1%), сэмпл снимается на t0 + 1s
    analyzer.process_tick(_tick("ETHUSDT", 101.0, t0 + timedelta(milliseconds=500)))
    analyzer.process_tick(_tick("BTCUSDT", 50500.0, t0 + timedelta(milliseconds=500)))
    metrics_1, sig_1 = analyzer.process_tick(_tick("BTCUSDT", 50500.0, t0 + timedelta(seconds=1)))
    assert sig_1 is None
    assert metrics_1.sample_count == 1

    # t0 + 1.5s: задаём новые цены (+3% к предыдущему сэмплу), сэмпл снимается на t0 + 2s
    analyzer.process_tick(_tick("ETHUSDT", 104.03, t0 + timedelta(milliseconds=1500)))
    analyzer.process_tick(_tick("BTCUSDT", 52015.0, t0 + timedelta(milliseconds=1500)))
    metrics_2, sig_2 = analyzer.process_tick(_tick("BTCUSDT", 52015.0, t0 + timedelta(seconds=2)))

    assert sig_2 is None
    assert metrics_2.sample_count == 2
    assert metrics_2.beta == pytest.approx(1.0, rel=1e-6)
    assert metrics_2.pure_move_pct == pytest.approx(0.0, abs=1e-6)


def test_zero_anchor_variance_sets_beta_zero_and_calculates_pure_move() -> None:
    """Проверяет beta=0.0 при неизменном anchor и расчёт pure_move_pct."""
    cfg = _make_config(threshold_pct=1.0, cooldown_sec=30, min_samples_for_beta=2)
    analyzer = PureMoveAnalyzer(config=cfg, sample_interval_sec=1.0)
    t0 = datetime(2026, 12, 14, 17, 0, 0, tzinfo=timezone.utc)

    analyzer.process_tick(_tick("BTCUSDT", 50000.0, t0))
    analyzer.process_tick(_tick("ETHUSDT", 100.0, t0))

    analyzer.process_tick(_tick("BTCUSDT", 50000.0, t0 + timedelta(seconds=1)))
    analyzer.process_tick(_tick("ETHUSDT", 100.0, t0 + timedelta(seconds=1)))

    analyzer.process_tick(_tick("ETHUSDT", 102.0, t0 + timedelta(seconds=2)))
    metrics, _ = analyzer.process_tick(_tick("BTCUSDT", 50000.0, t0 + timedelta(seconds=2)))

    assert metrics.sample_count == 2
    assert metrics.beta == pytest.approx(0.0)
    assert metrics.pure_move_pct == pytest.approx(2.0)
