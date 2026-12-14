from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from src.config import Settings


def _make_settings(**kwargs: Any) -> Settings:
    """Создаёт Settings без чтения .env файла на диске."""
    return Settings.model_construct(_env_file=None, **kwargs)


def test_defaults_and_computed_properties() -> None:
    """Проверяет значения по умолчанию и вычисляемые свойства symbols и db_enabled."""
    cfg = _make_settings(database_url=None)

    assert cfg.target_symbol == "ETHUSDT"
    assert cfg.anchor_symbol == "BTCUSDT"
    assert cfg.symbols == ["ETHUSDT", "BTCUSDT"]
    assert cfg.ws_base_url == "wss://stream.binance.com:9443/stream"
    assert cfg.ws_stream_type == "aggTrade"
    assert cfg.ws_reconnect_delay_sec == pytest.approx(3.0)
    assert cfg.window_minutes == 60
    assert cfg.threshold_pct == pytest.approx(1.0)
    assert cfg.cooldown_sec == 60
    assert cfg.min_samples_for_beta == 10
    assert cfg.log_level == "INFO"
    assert cfg.db_enabled is False


def test_normalizes_symbols_and_log_level() -> None:
    """Проверяет приведение тикеров и log_level к верхнему регистру с обрезкой пробелов."""
    cfg = Settings(
        target_symbol="  ethusdt ",
        anchor_symbol=" btcusdt\n",
        log_level=" debug ",
        database_url="  postgresql://user:pass@localhost:5432/db  ",
    )

    assert cfg.target_symbol == "ETHUSDT"
    assert cfg.anchor_symbol == "BTCUSDT"
    assert cfg.symbols == ["ETHUSDT", "BTCUSDT"]
    assert cfg.log_level == "DEBUG"
    assert cfg.db_enabled is True


def test_db_enabled_false_for_blank_url() -> None:
    """Проверяет, что пустая строка или пробелы в database_url отключают БД."""
    cfg_empty = _make_settings(database_url="")
    cfg_spaces = _make_settings(database_url="   \t  ")

    assert cfg_empty.db_enabled is False
    assert cfg_spaces.db_enabled is False


@pytest.mark.parametrize(
    ("field", "bad_value"),
    [
        ("target_symbol", "E"),
        ("anchor_symbol", ""),
        ("ws_reconnect_delay_sec", 0.49),
        ("window_minutes", 0),
        ("threshold_pct", 0.0),
        ("cooldown_sec", -1),
        ("min_samples_for_beta", 1),
    ],
)
def test_validation_rejects_out_of_range_values(field: str, bad_value: Any) -> None:
    """Проверяет отклонение некорректных значений полей модели Settings."""
    payload: dict[str, Any] = {field: bad_value}
    with pytest.raises(ValidationError):
        Settings(**payload)
