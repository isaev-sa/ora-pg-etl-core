"""Р9.7. Наблюдение за запусками единственного scheduler на чистом стенде."""

from contextlib import contextmanager
from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
import time
from unittest.mock import patch
from uuid import uuid4

from config_demo import CONFIG
from lab import execute, verify_mounts
from unknown import FAULT, metadata, wait


PROBE = Path(__file__).with_name("airflow_schedule.py")
POLICY = "/opt/airflow/airflow_local_settings.py"


def _mount(automatic):
    # В ручной серии scheduler продолжает обслуживать очередь LocalExecutor.
    # Отключаем только создание плановых запусков, включая последний ночной.
    args = ["docker", "compose"]
    override = None
    if automatic is not None:
        settings = {
            "AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY": "5",
            "AIRFLOW__SCHEDULER__MIN_FILE_PROCESS_INTERVAL": "3",
            "AIRFLOW__CORE__MIN_SERIALIZED_DAG_UPDATE_INTERVAL": "2",
            "AIRFLOW__SCHEDULER__PARSING_CLEANUP_INTERVAL": "5",
            "AIRFLOW__SCHEDULER__USE_JOB_SCHEDULE": str(automatic),
        }
        service = {"environment": settings}
        if automatic:
            service["volumes"] = [f"{FAULT.resolve()}:{POLICY}:ro"]
        override = json.dumps({"services": {"airflow": service}})
        args.extend(["-f", "docker-compose.yml", "-f", "-"])
    subprocess.run([*args, "up", "-d", "--no-build", "--no-deps", "--force-recreate",
                    "--wait", "airflow"], input=override, text=True, check=True, timeout=350)
    print(execute("airflow", "airflow", "jobs", "check", "--job-type", "SchedulerJob", "--local"))
    if automatic:
        assert execute("airflow", "sha256sum", POLICY).split()[0] == sha256(FAULT.read_bytes()).hexdigest()


@contextmanager
def mounted(setup):
    """Монтирует временную копию, возвращает штатный контейнер даже при отказе."""
    with TemporaryDirectory() as tmp:
        directory = Path(tmp)
        shutil.copytree(CONFIG, directory, dirs_exist_ok=True)
        directory.chmod(0o755)
        try:
            with patch.dict(os.environ, ETL_CONFIG_DIR=tmp):
                _mount(False)
                yield directory
        finally:
            try:
                assert not metadata("SELECT dag_id FROM dag WHERE NOT is_paused;"), "Паузы не восстановлены"
            except BaseException:
                # Вернём штатные монтирования без запуска scheduler, если
                # метаданные ещё недоступны или пауза не подтверждена.
                subprocess.run(["docker", "compose", "up", "--no-start", "--no-build", "--no-deps",
                                "--force-recreate", "airflow"], check=True, timeout=90)
                raise
            _mount(None)
            verify_mounts(setup)
            assert execute("airflow", "test", "!", "-e", POLICY) == ""


def enable_schedule():
    """Включает штатное планирование и подключает пробу Д7 в тестовом контейнере."""
    _mount(True)


def discover(setup, expected):
    """Проверяет монтирования и передаёт ожидаемые параметры пробы в Airflow."""
    verify_mounts(setup)
    path = "/opt/airflow/tests/" + PROBE.name
    assert execute("airflow", "sha256sum", path).split()[0] == sha256(PROBE.read_bytes()).hexdigest()
    output = execute("airflow", "python", path, json.dumps(expected))
    print(output.splitlines()[-1])


def runs():
    """Возвращает все DagRun, их задачи и интервалы неудачных попыток из metastore."""
    return json.loads(metadata("""
        SELECT coalesce(json_agg(r ORDER BY r.id), '[]') FROM (
            SELECT d.id,d.dag_id,d.run_id,d.run_type,d.execution_date AS logical_date,
                   d.queued_at,d.start_date,d.end_date,d.state,t.task_id,t.state AS task_state,
                   t.start_date AS task_start,t.end_date AS task_end,t.try_number,t.max_tries,
                   (SELECT json_agg(json_build_array(f.start_date,f.end_date) ORDER BY f.id)
                    FROM task_fail f WHERE (f.dag_id,f.run_id,f.task_id)=(d.dag_id,d.run_id,t.task_id)
                   ) AS failures
            FROM dag_run d LEFT JOIN task_instance t USING(dag_id,run_id)
        ) r;
    """))


def _pause():
    # После получения блокировки нужен новый снимок, чтобы увидеть DagRun,
    # созданный scheduler одновременно с запросом паузы.
    done = metadata("""
        BEGIN;
        SET LOCAL lock_timeout='5s';
        DO $$ BEGIN PERFORM 1 FROM dag WHERE NOT is_paused FOR UPDATE; END $$;
        UPDATE dag SET is_paused=true WHERE NOT is_paused
          AND NOT EXISTS (SELECT FROM dag_run WHERE state IN ('running','queued'));
        SELECT 1 WHERE NOT EXISTS (SELECT FROM dag WHERE NOT is_paused)
                   AND NOT EXISTS (SELECT FROM dag_run WHERE state IN ('running','queued'))
                   AND NOT EXISTS (SELECT FROM task_instance WHERE state IS NULL
                                   OR state NOT IN ('success','failed'));
        COMMIT;
    """)
    return done == "1"


def _recover_pauses(ids):
    # Сюда попадаем только после остановки контейнера. Ждём возврата
    # metastore, не запуская задачи на уже восстановленных данных.
    try:
        return metadata(f"""
            UPDATE dag SET is_paused=true WHERE dag_id IN ({ids});
            SELECT 1 WHERE NOT EXISTS (SELECT FROM dag WHERE NOT is_paused);
        """) == "1"
    except (AssertionError, subprocess.TimeoutExpired, OSError):
        return False


class Scheduler:
    """Учитывает и сверяет все запуски проекта, включая неожиданные плановые."""

    def __init__(self):
        self.history = []
        self.idle()

    def idle(self, pending=False):
        """Исключает посторонние задачи, снятые паузы и признаки сверки."""
        assert not metadata("""
            SELECT dag_id FROM dag WHERE NOT is_paused
            UNION ALL SELECT dag_id FROM xcom
            UNION ALL SELECT dag_id FROM dag_run WHERE state NOT IN ('success','failed')
            UNION ALL SELECT dag_id FROM task_instance WHERE state IS NULL OR state NOT IN ('success','failed');
        """)
        assert metadata("SELECT count(*) FROM variable WHERE starts_with(key,'etl_reconcile_');") == str(int(pending))
        assert runs() == self.history, "Обнаружены посторонние запуски"

    def recent(self):
        """Возвращает новые запуски, проверяя неизменность уже сверенных."""
        current = runs()
        assert current[:len(self.history)] == self.history
        return current[len(self.history):]

    def finish(self, count, timeout=120):
        """Ожидает указанное число завершённых DagRun с задачами, иначе показывает снимок."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            batch = self.recent()
            assert len(batch) <= count, batch
            if len(batch) == count and all(r["state"] in ("success", "failed") for r in batch):
                for run in batch:
                    print("DagRun", json.dumps(run))
                return batch
            time.sleep(1)
        raise TimeoutError(f"Ожидали {count} запусков, получили {batch}")

    @contextmanager
    def active(self, *names, pending=False):
        """Снимает паузу на время опыта и останавливает задачи до возврата фикстур."""
        self.idle(pending)
        assert set(names) <= {"etl_load_" + f for f in ("in", "out", "in_bad", "out_bad", "r87_new")} | {
            "etl_retention"}
        ids = ",".join(f"'{name}'" for name in names)
        try:
            changed = metadata(f"""UPDATE dag SET is_paused=false
                                   WHERE is_active AND is_paused AND dag_id IN ({ids}) RETURNING dag_id;""")
            assert set(changed.splitlines()) == set(names)
            yield
        finally:
            try:
                wait(_pause, timeout=120)
            except BaseException:
                # Даже при отказе metastore завершаем LocalExecutor до очистки фикстур.
                subprocess.run(["docker", "compose", "stop", "-t", "30", "airflow"], check=True, timeout=90)
                wait(lambda: _recover_pauses(ids), timeout=60)
                raise

    def accept(self, batch, *, pending=False):
        """Отвергает лишние DagRun, в том числе в гонке между завершением и паузой."""
        assert self.recent() == batch
        self.history.extend(batch)
        self.idle(pending)


def trigger(dag, conf=None):
    """Запрашивает ручной запуск через Airflow CLI и возвращает присвоенный run_id."""
    run_id = "manual__" + uuid4().hex
    args = [] if conf is None else ["--conf", json.dumps(conf)]
    execute("airflow", "airflow", "dags", "trigger", dag, "--run-id", run_id, *args)
    return run_id


def check_run(run, dag, *, manual=None, scheduled=None, failed=False, attempts=1):
    """Сверяет DagRun, TaskInstance и возвращает интервалы всех попыток в UTC."""
    assert (manual is None) != (scheduled is None)
    state = "failed" if failed else "success"
    clean = dag == "etl_retention"
    assert run["dag_id"] == dag and run["task_id"] == ("clean_in_retention" if clean else "load")
    assert run["state"] == run["task_state"] == state, run
    assert (run["try_number"], run["max_tries"]) == (attempts, 0 if clean else 2)
    if manual:
        assert run["run_type"] == "manual" and run["run_id"] == manual
    else:
        assert run["run_type"] == "scheduled"
        assert datetime.fromisoformat(run["logical_date"]) == scheduled, run
        assert scheduled <= datetime.fromisoformat(run["start_date"])
    spans = run["failures"] or []
    if not failed:
        assert not spans
        spans = [[run["task_start"], run["task_end"]]]
    assert len(spans) == attempts and spans[-1] == [run["task_start"], run["task_end"]], run
    previous = datetime.fromisoformat(run["start_date"])
    intervals = []
    for begin, end in spans:
        start, finish = datetime.fromisoformat(begin), datetime.fromisoformat(end)
        assert previous <= start <= finish <= datetime.fromisoformat(run["end_date"])
        intervals.append((start, finish))
        previous = finish
    return intervals
