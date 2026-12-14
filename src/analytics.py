import math
from collections import deque

from src.config import Settings, settings
from src.models import MarketTick, SignalEvent, StreamMetrics


class PureMoveAnalyzer:
    """Анализатор скользящего окна, коэффициента бета и чистого движения актива."""

    def __init__(
        self,
        config: Settings = settings,
        sample_interval_sec: float = 1.0,
    ) -> None:
        if sample_interval_sec <= 0.0:
            raise ValueError("sample_interval_sec должен быть больше 0")

        self.config: Settings = config
        self.sample_interval_sec: float = sample_interval_sec

        max_window_points = max(
            self.config.min_samples_for_beta + 1,
            int((self.config.window_minutes * 60.0) / self.sample_interval_sec),
        )
        self._max_returns: int = max(self.config.min_samples_for_beta, max_window_points - 1)

        self._latest_prices: dict[str, float] = {}
        self._last_sample_price: dict[str, float] = {}
        self._last_sample_ts: float | None = None
        self._returns: deque[tuple[float, float]] = deque(maxlen=self._max_returns)
        self._last_signal_ts: float | None = None

        self._samples_seen: int = 0
        self._cached_samples_seen: int = -1
        self._cached_beta: float | None = None
        self._cached_pure_move_pct: float | None = None

    @property
    def sample_count(self) -> int:
        """Текущее число пар доходностей в скользящем окне."""
        return len(self._returns)

    def _compute_beta(self) -> float | None:
        """Оценивает коэффициент чувствительности target к anchor на текущем окне."""
        n = len(self._returns)
        if n < self.config.min_samples_for_beta:
            return None

        mean_target = sum(pair[0] for pair in self._returns) / n
        mean_anchor = sum(pair[1] for pair in self._returns) / n

        cov_sum = 0.0
        var_anchor_sum = 0.0
        for r_target, r_anchor in self._returns:
            d_target = r_target - mean_target
            d_anchor = r_anchor - mean_anchor
            cov_sum += d_target * d_anchor
            var_anchor_sum += d_anchor * d_anchor

        denom = n - 1
        var_anchor = var_anchor_sum / denom
        if var_anchor <= 1e-18:
            return 0.0

        cov = cov_sum / denom
        return cov / var_anchor

    def _compute_pure_move_pct(self, beta: float | None) -> float | None:
        """Считает накопленное чистое движение target в процентах за окно."""
        if beta is None or not self._returns:
            return None

        cum_target = sum(pair[0] for pair in self._returns)
        cum_anchor = sum(pair[1] for pair in self._returns)
        pure_log_return = cum_target - beta * cum_anchor
        return (math.exp(pure_log_return) - 1.0) * 100.0

    def _get_cached_metrics_values(self) -> tuple[float | None, float | None]:
        """Возвращает закэшированные значения beta и pure_move_pct при неизменном окне."""
        if self._cached_samples_seen != self._samples_seen:
            beta = self._compute_beta()
            self._cached_beta = beta
            self._cached_pure_move_pct = self._compute_pure_move_pct(beta)
            self._cached_samples_seen = self._samples_seen
        return self._cached_beta, self._cached_pure_move_pct

    def _record_sample(self, sample_ts: float) -> None:
        """Добавляет точку сэмплирования и при наличии прошлой цены — пару лог-доходностей."""
        target = self.config.target_symbol
        anchor = self.config.anchor_symbol
        cur_target_price = self._latest_prices[target]
        cur_anchor_price = self._latest_prices[anchor]

        prev_target_price = self._last_sample_price.get(target)
        prev_anchor_price = self._last_sample_price.get(anchor)

        if prev_target_price is not None and prev_anchor_price is not None:
            r_target = math.log(cur_target_price / prev_target_price)
            r_anchor = math.log(cur_anchor_price / prev_anchor_price)
            self._returns.append((r_target, r_anchor))
            self._samples_seen += 1

        self._last_sample_price[target] = cur_target_price
        self._last_sample_price[anchor] = cur_anchor_price
        self._last_sample_ts = sample_ts

    def process_tick(self, tick: MarketTick) -> tuple[StreamMetrics, SignalEvent | None]:
        """Обрабатывает входящий тик, обновляет окно и при необходимости возвращает сигнал."""
        self._latest_prices[tick.symbol] = tick.price
        tick_ts = tick.timestamp.timestamp()

        target = self.config.target_symbol
        anchor = self.config.anchor_symbol

        if target in self._latest_prices and anchor in self._latest_prices:
            if self._last_sample_ts is None:
                self._record_sample(tick_ts)
            else:
                elapsed = tick_ts - self._last_sample_ts
                if elapsed >= self.sample_interval_sec:
                    steps = int(elapsed // self.sample_interval_sec)
                    for step in range(1, steps + 1):
                        self._record_sample(self._last_sample_ts + step * self.sample_interval_sec)

        beta, pure_move_pct = self._get_cached_metrics_values()

        metrics = StreamMetrics(
            calculated_at=tick.timestamp,
            window_minutes=self.config.window_minutes,
            sample_count=len(self._returns),
            beta=beta,
            pure_move_pct=pure_move_pct,
        )

        signal: SignalEvent | None = None
        if beta is not None and pure_move_pct is not None:
            if abs(pure_move_pct) >= self.config.threshold_pct:
                cooldown_ok = (
                    self._last_signal_ts is None or (tick_ts - self._last_signal_ts) >= self.config.cooldown_sec
                )
                if cooldown_ok:
                    self._last_signal_ts = tick_ts
                    signal = SignalEvent(
                        triggered_at=tick.timestamp,
                        target_symbol=target,
                        anchor_symbol=anchor,
                        beta=beta,
                        pure_move_pct=pure_move_pct,
                        threshold_pct=self.config.threshold_pct,
                    )

        return metrics, signal
