"""Подготовка одноразовой копии single перед стартом полной матрицы SQL или scheduler."""

import os

from r12_checkpoint import offline, single_config


def main():
    """Настраивает один Connection dwh в DEV. При повторном запуске требует свежую копию."""
    if (os.getenv("R12_MODE") != "single" or os.getenv("R12_MATRIX") != "1"
            or "r12.yml" not in os.getenv("COMPOSE_FILE", "").split(":")):
        raise SystemExit("Укажите R12_MODE=single R12_MATRIX=1 COMPOSE_FILE=docker-compose.yml:r12.yml")
    single_config()
    offline()


if __name__ == "__main__":
    main()
