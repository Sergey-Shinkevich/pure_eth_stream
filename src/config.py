from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Конфигурация приложения PureETH Stream.

    Загружает параметры из переменных окружения и файла `.env`,
    валидирует диапазоны значений и нормализует тикеры инструментов.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Инструменты и параметры WebSocket-потока
    target_symbol: str = Field(default="ETHUSDT", min_length=2)
    anchor_symbol: str = Field(default="BTCUSDT", min_length=2)
    ws_base_url: str = Field(
        default="wss://stream.binance.com:9443/stream",
        description="Базовый URL WebSocket-потока Binance",
    )
    ws_stream_type: str = Field(default="aggTrade")
    ws_reconnect_delay_sec: float = Field(default=3.0, ge=0.5)

    # Параметры методики исключения влияния anchor_symbol
    window_minutes: int = Field(default=60, gt=0)
    threshold_pct: float = Field(default=1.0, gt=0.0)
    cooldown_sec: int = Field(default=60, ge=0)
    min_samples_for_beta: int = Field(default=10, ge=2)

    # Опциональное подключение к БД (PostgreSQL + SQLAlchemy)
    database_url: str | None = Field(default=None)

    # Уровень логирования приложения
    log_level: str = Field(default="INFO")

    @field_validator("target_symbol", "anchor_symbol")
    @classmethod
    def normalize_symbol(cls, value: str) -> str:
        """Приводит тикер инструмента к верхнему регистру без лишних пробелов."""
        return value.strip().upper()

    @field_validator("log_level")
    @classmethod
    def normalize_log_level(cls, value: str) -> str:
        """Нормализует уровень логирования к верхнему регистру."""
        return value.strip().upper()

    @property
    def symbols(self) -> list[str]:
        """Возвращает список отслеживаемых инструментов: целевой и опорный."""
        return [self.target_symbol, self.anchor_symbol]

    @property
    def db_enabled(self) -> bool:
        """Проверяет, задана ли строка подключения к базе данных."""
        return bool(self.database_url and self.database_url.strip())


settings = Settings()
