"""Общий код фабрики и служебных DAG."""

from pathlib import Path


# После переключения git-sync путь __file__ может вести уже к другой
# ревизии. Запоминаем расположение пакета до импорта его модулей.
_CORE_DIR = Path(__file__).resolve(strict=True).parent
