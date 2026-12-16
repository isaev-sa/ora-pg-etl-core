"""Проверка всех сред дерева DAG перед поставкой. Операции с БД доступны через admin."""

import argparse
from pathlib import Path
import sys

from .access_policy import PolicyError
from .project_config import ConfigError, ENVIRONMENTS, projects, read_policy


def main(argv=None):
    """Печатает диагностику по проектам без реквизитов. Возвращает 1 при любой ошибке."""
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--offline", action="store_true", required=True)
    parser.parse_args(argv)
    root = Path(__file__).resolve().parents[3]
    failed = False
    try:
        policy = read_policy(root)
        for env in ENVIRONMENTS:
            for project in projects(root, env, policy):
                if project.errors:
                    print(env, project.project, *project.errors, file=sys.stderr)
                    failed = True
                else:
                    print(env, project.project, "OK", len(project.flows))
    except (ConfigError, PolicyError) as exc:
        print(exc, file=sys.stderr)
        return 1
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
