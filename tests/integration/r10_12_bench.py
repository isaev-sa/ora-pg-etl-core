"""Airflow 2.9.3. Отдельные замеры работы scheduler и DagBag из Python."""

from collections import defaultdict
import json
import shutil
import sys
import textwrap

import yaml

from r10_04_lab import execute
from r10_12_lab import OUT, SRC, REMOTE, build_dags, check_context, digest, meta, mount, wait


def prepare():
    """Две копии одних YAML и две реализации получения потока в тестовых точках входа."""
    source = OUT / "synthetic"
    shutil.copytree(SRC / "02/shared", source)
    for project in ("billing", "crm"):
        directory = source / project / "etl/config"
        base = directory / "integrations.base.yaml"
        template = yaml.safe_load(base.read_text())[0]
        rows = [dict(template, id=f"{project}__bench{i:02}", enabled=True, target=f"{project}.test{i:02}")
                for i in range(50)]
        base.write_text(yaml.safe_dump(rows), encoding="utf-8")
        for path in (directory / "envs").glob("*.yaml"):
            doc = yaml.safe_load(path.read_text())
            doc["integrations"] = []
            path.write_text(yaml.safe_dump(doc), encoding="utf-8")
    for mode in ("catalog", "yaml"):
        folder = OUT / mode
        result = build_dags(source, SRC / "03/policy.json", folder)
        assert not result.errors and len(result.entries) == 100
        print(mode, "before instrumentation", digest(folder / "ora_pg_etl.sha256"))
        for path in (folder / "dags").rglob("dag_*.py"):
            source_code = path.read_text()
            path.write_text(f"from r10_12_meter import meter\nwith meter(__file__, {mode!r}):\n"
                            + textwrap.indent(source_code, "    "), encoding="utf-8")


def _records(file):
    grouped = defaultdict(list)
    for line in execute("airflow", "cat", file).splitlines():
        row = json.loads(line)
        grouped[row["file"]].append(row)
    return grouped


def _report(mode, records):
    first = min(r["start"] for r in records)
    last = max(r["end"] for r in records)
    work = sum(r["end"] - r["start"] for r in records)
    total = {k: sum(r[k] for r in records) for k in ("environment", "yaml", "manifests", "bytes")}
    assert total["environment"] == 102
    if mode == "catalog":
        assert total["yaml"] == 0 and total["manifests"] == 104
        size = sum(p.stat().st_size for p in (OUT / mode / "dags").rglob("dev/flows.json"))
        assert total["bytes"] == 52 * size
    else:
        assert total["yaml"] == 208 and total["manifests"] == total["bytes"] == 0
    print(mode, "span", round((last - first) / 1e9, 3), "sum", round(work / 1e9, 3), total)


def _snapshot():
    return [json.loads(row) for row in meta(f"""
        SELECT json_build_array(d.dag_id, d.is_paused, extract(epoch FROM d.last_parsed_time),
               s.dag_hash, extract(epoch FROM s.last_updated))
        FROM dag d JOIN serialized_dag s USING(dag_id)
        WHERE d.fileloc LIKE '{REMOTE}/%' AND d.is_active
          AND (d.dag_id LIKE '%_load_bench__' OR starts_with(d.dag_id,'ora_pg_etl_'))
        ORDER BY d.dag_id
    """).splitlines()]


def _admin_label():
    return meta("""
        SELECT data->'dag'->'tasks'->0->>'_task_display_property_value'
        FROM serialized_dag WHERE dag_id='ora_pg_etl_admin'
    """)


def scheduler(mode):
    """Проверяет три настоящих обхода и повторную сериализацию только изменённых DAG."""
    previous, admin = _snapshot(), _admin_label()
    start = float(meta("SELECT extract(epoch FROM clock_timestamp())"))
    mount(mode, bench=True)
    assert execute("airflow", "airflow", "config", "get-value", "scheduler", "parsing_processes") == "2"
    stable = None
    for number in range(3):
        def complete():
            data = _records("/tmp/r10_12_meter")
            if len(data) != 102 or any(len(rows) <= number for rows in data.values()):
                return None
            sample = [rows[number] for rows in data.values()]
            ends = {r["file"][4:-3]: r["utc"] for r in sample}
            actual = _snapshot()
            if len(actual) == 102 and all(paused and parsed >= ends[name] for name, paused, parsed, *_ in actual):
                return sample, actual

        sample, actual = wait(complete, timeout=300)
        assert len({r['pid'] for r in sample}) == 102
        hashes = [row[3:] for row in actual]
        if number == 0:
            stable = hashes
            # В стенде при каждом старте выполняется airflow db migrate.
            # Сверяем содержимое 100 DAG загрузки, а не время записи между
            # контейнерами. Внутри контейнера отслеживаем все 102 DAG.
            assert all(row[4] >= start for row in actual)
            if len(previous) == 102:
                def scheduled(rows):
                    return {name: value for name, _, _, value, _ in rows if name != "ora_pg_etl_admin"}

                assert scheduled(actual) == scheduled(previous) and len(scheduled(actual)) == 101
                assert _admin_label() == admin and "[DEV " in admin
        assert stable == hashes and not meta("SELECT filename FROM import_error")
        print("scheduler", number + 1, "latest parse UTC", max(r[2] for r in actual),
              "serialized since start", sum(row[4] >= start for row in actual))
        _report(mode, sample)
        (OUT / f"scheduler_{mode}_{number}.json").write_text(
            json.dumps(dict(metrics=sample, parsed=actual)), encoding="utf-8")
    # Утилита запускается после трёх обходов. Файлы метрик разделены.
    print(execute("airflow", "env", "AIRFLOW__LOGGING__LOGGING_LEVEL=CRITICAL",
                  "python", "-B", "/opt/airflow/tests/r10_12_meter.py"))
    for i in range(3):
        data = _records(f"/tmp/r10_12_python{i}")
        assert len(data) == 102 and all(len(rows) == 1 for rows in data.values())
        sample = [rows[0] for rows in data.values()]
        _report(mode, sample)
        (OUT / f"python_{mode}_{i}.json").write_text(json.dumps(sample), encoding="utf-8")


if __name__ == "__main__":
    check_context()
    if sys.argv[1:] == ["prepare"]:
        prepare()
    else:
        for mode in ("catalog", "yaml"):
            scheduler(mode)
