import asyncio
import logging
import signal
from typing import NoReturn

from src.analytics import PureMoveAnalyzer
from src.config import Settings, settings
from src.db import SignalRepository
from src.models import SignalEvent
from src.stream import BinanceStreamClient

logger = logging.getLogger("pure_eth_stream")


def configure_logging(config: Settings) -> None:
    """Настраивает базовое логирование приложения по уровню из конфигурации."""
    level_name = config.log_level.upper()
    level = getattr(logging, level_name, logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    logger.setLevel(level)


def emit_alert(event: SignalEvent, repository: SignalRepository) -> None:
    """Логирует срабатывание порога и сохраняет событие в репозиторий."""
    direction = "UP" if event.pure_move_pct >= 0 else "DOWN"
    logger.warning(
        "PURE MOVE ALERT [%s] %s vs %s | pure_move=%.2f%% (threshold=%.2f%%) | beta=%.4f | at=%s",
        direction,
        event.target_symbol,
        event.anchor_symbol,
        event.pure_move_pct,
        event.threshold_pct,
        event.beta,
        event.triggered_at.isoformat(),
    )
    try:
        repository.save_event(event)
    except Exception:
        logger.exception("Не удалось сохранить SignalEvent в хранилище")


async def run_pipeline(config: Settings = settings) -> None:
    """Запускает потоковый цикл анализа и сохранения сигналов."""
    configure_logging(config)

    stream_client = BinanceStreamClient(config=config)
    analyzer = PureMoveAnalyzer(config=config)
    repository = SignalRepository(config=config)

    repository.create_tables()
    logger.info(
        "Запуск PureETH Stream: target=%s, anchor=%s, window=%d мин, threshold=%.2f%%, db_enabled=%s",
        config.target_symbol,
        config.anchor_symbol,
        config.window_minutes,
        config.threshold_pct,
        config.db_enabled,
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            # На Windows в ProactorEventLoop add_signal_handler может не поддерживаться;
            # KeyboardInterrupt перехватывается на уровне asyncio.run().
            pass

    stream_task = asyncio.create_task(_consume_stream(stream_client, analyzer, repository, stop_event))
    stop_task = asyncio.create_task(stop_event.wait())

    try:
        done, pending = await asyncio.wait(
            {stream_task, stop_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)

        for task in done:
            if task is stream_task and not task.cancelled():
                exc = task.exception()
                if exc is not None:
                    raise exc
    finally:
        repository.dispose()
        logger.info("PureETH Stream остановлен, ресурсы освобождены.")


async def _consume_stream(
    stream_client: BinanceStreamClient,
    analyzer: PureMoveAnalyzer,
    repository: SignalRepository,
    stop_event: asyncio.Event,
) -> None:
    """Читает тики из потока, считает метрики и обрабатывает сигналы."""
    ticks_processed = 0
    async for tick in stream_client.stream_ticks():
        if stop_event.is_set():
            break

        metrics, event = analyzer.process_tick(tick)
        ticks_processed += 1

        if ticks_processed % 500 == 0:
            beta_str = f"{metrics.beta:.4f}" if metrics.beta is not None else "warming_up"
            pure_str = f"{metrics.pure_move_pct:.2f}%" if metrics.pure_move_pct is not None else "n/a"
            logger.info(
                "Статус окна: ticks=%d, samples=%d, beta=%s, pure_move=%s",
                ticks_processed,
                metrics.sample_count,
                beta_str,
                pure_str,
            )

        if event is not None:
            emit_alert(event, repository)


def main() -> NoReturn:
    """Точка входа CLI."""
    try:
        asyncio.run(run_pipeline())
    except KeyboardInterrupt:
        logger.info("Получен сигнал прерывания с клавиатуры (Ctrl+C).")
    raise SystemExit(0)


if __name__ == "__main__":
    main()
