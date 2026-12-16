"""Измеритель отдельной точки входа. Используется только на 100 синтетических потоках."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import time
from unittest.mock import patch

if not __debug__:
    raise SystemExit("Требуется Python без оптимизации")


@contextmanager
def meter(filename, reader):
    """Считает реальные обращения в процессе scheduler или отдельной пробе DagBag."""
    start = time.perf_counter_ns()
    from airflow.models import Variable
    from ora_pg_etl.core.scripts.catalog import Catalog, config_path
    from ora_pg_etl.core.scripts.project_config import load_project

    var, text, binary = Variable.get, Path.read_text, Path.read_bytes
    metrics = dict(environment=0, yaml=0, manifests=0, bytes=0)

    def variable(name, *args, **kwargs):
        if name == "environment":
            metrics["environment"] += 1
        return var(name, *args, **kwargs)

    def read_text(path, *args, **kwargs):
        if path.suffix == ".yaml":
            metrics["yaml"] += 1
        return text(path, *args, **kwargs)

    def read_bytes(path):
        data = binary(path)
        if path.name == "flows.json":
            metrics["manifests"] += 1
            metrics["bytes"] += len(data)
        if path.suffix == ".yaml":
            metrics["yaml"] += 1
        return data

    def parse(self, project, env, flow_id=None, *, verify_sources=False):
        assert not verify_sources
        rows = load_project(project, env, self.root / config_path(project))
        return tuple(row for row in rows if flow_id is None or row.table.id == flow_id)

    with patch.object(Variable, "get", variable), patch.object(Path, "read_bytes", read_bytes), \
            patch.object(Path, "read_text", read_text), \
            patch.object(Catalog, "flows", parse if reader == "yaml" else Catalog.flows):
        yield
    end = time.perf_counter_ns()
    # airflow db migrate тоже может импортировать все DAG. Выделяем именно
    # процесс scheduler, который разбирает переданный ему файл (образ 04).
    if "R10_METER" not in os.environ:
        title = Path("/proc/self/cmdline").read_bytes().split(b"\0")[0]
        if not title.startswith(b"airflow scheduler - DagFileProcessor "):
            return
    row = dict(file=Path(filename).name, pid=os.getpid(), start=start, end=end, utc=time.time(), **metrics)
    with Path(os.environ.get("R10_METER", "/tmp/r10_12_meter")).open("a") as stream:
        print(json.dumps(row), file=stream)


if __name__ == "__main__":
    from airflow.models import DagBag

    for i in range(3):
        os.environ["R10_METER"] = "/tmp/r10_12_python" + str(i)
        Path(os.environ["R10_METER"]).write_text("")
        start = time.perf_counter()
        bag = DagBag("/opt/airflow/dags/release", include_examples=False)
        assert len(bag.dag_ids) == 102 and not bag.import_errors
        print("Python", i + 1, round(time.perf_counter() - start, 3))
