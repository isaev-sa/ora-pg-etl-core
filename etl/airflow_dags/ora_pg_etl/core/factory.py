"""Фабрика независимых DAG загрузки одного проекта."""

import logging
from pathlib import Path

from . import _CORE_DIR, runtime
from .etl_load import LoadStopped, run_load
from .etl_reconcile import Guard


def _execute_load(*, project, flow_id, config_dir, ti):
    from airflow.exceptions import AirflowFailException
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    try:
        route = runtime.check_load(project, flow_id, config_dir, run_id=ti.run_id)
        flow, run = route.flow, route.dag_run
        if ti.dag_id != flow.dag_id or ti.task_id != "load":
            raise runtime.ConfigError("Задача не соответствует проверенному потоку")

        # Область физического удаления согласуется при регистрации.
        # Ручной запуск не может её изменить.
        table = flow.table
        for key, mode in (("load_mode", table.load_mode), ("delete_check", table.delete_check_mode)):
            if run.conf.get(key) not in (None, mode):
                raise runtime.ConfigError(f"dag_run.conf.{key} не соответствует профилю")
        if route.grant.direction == "pg2oracle" and table.profile in ("History-diff", "History-generation"):
            raise runtime.ConfigError("Профиль не поддерживает загрузку в Oracle")

        def connect():
            # Даже поиск Connection откладываем до проверки признака сверки.
            return PostgresHook(postgres_conn_id=route.grant.rule.conn_id).get_conn()

        def before_call(cursor):
            runtime.lock_runner(cursor, flow_id)
            current = runtime.check_load(project, flow_id, config_dir, run_id=ti.run_id)
            if (current.flow != flow or current.dag_run != run or current.confirmed != route.confirmed
                    or current.grant.direction != route.grant.direction):
                raise runtime.ConfigError("Маршрут изменился перед CALL")
            runtime.verify_registered_route(cursor, current)

        guard = Guard(flow.env, table.id, run.run_id, ti.try_number)
        run_load(connect, guard=guard, flow_id=table.id, profile=table.profile,
                 base_direction=table.direction, dag_run=run, before_call=before_call,
                 verify_session=runtime.verify_runner)
    except (runtime.ConfigError, runtime.access.RouteError, LoadStopped) as exc:
        raise AirflowFailException(str(exc)) from None
    except Exception as exc:
        # Сообщение SQL после отката сохраняет etl.log_load_error. В журнал
        # Airflow не передаём строки сервера или параметры подключения.
        raise RuntimeError(
            f"Поток {flow_id}: сбой загрузки ({type(exc).__name__}), проверьте подключение и etl.run_log"
        ) from None


def _load_dag(parsed: runtime.Load, config_dir: Path):
    from airflow import DAG
    from airflow.operators.python import PythonOperator
    from airflow.timetables.trigger import CronTriggerTimetable
    import pendulum

    flow = parsed.flow
    plan = flow.planning
    with DAG(
        dag_id=flow.dag_id,
        tags=["etl", flow.project],
        schedule=CronTriggerTimetable(plan.schedule, timezone=plan.timezone),
        start_date=pendulum.datetime(2025, 1, 1, tz=plan.timezone),
        max_active_runs=1,
        catchup=False,
        is_paused_upon_creation=True,
        auto_register=False,
    ) as dag:
        runtime.publish_snapshot(dag, parsed.binding.env, {"load": parsed.binding.version})
        PythonOperator(
            task_id="load",
            task_display_name="load",
            python_callable=_execute_load,
            op_kwargs=dict(project=flow.project, flow_id=flow.table.id, config_dir=str(config_dir)),
            retries=2,
            do_xcom_push=False,
        )
    return dag


def build_project_dags(entrypoint: str | Path) -> dict:
    """Возвращает DAG включённых потоков для публикации в globals() проекта.

    Общие ошибки прерывают импорт. Ошибка отдельного DAG не исключает соседей.
    """
    path = Path(entrypoint).absolute()
    project = path.parent.parent.name
    base = path.parent.parent.parent
    relative = Path(project) / "etl" / f"dag_{project}_etl.py"
    if not project or ".." in path.parts or path != base / relative:
        raise runtime.ConfigError("Ожидается файл <project>/etl/dag_<project>_etl.py рядом с ora_pg_etl")

    # git-sync переключает ссылку на всю поставку. Фиксируем её корень
    # для чтения YAML и задачи, сохраняя запрет ссылок внутри проекта.
    try:
        root = base.resolve(strict=True)
        if (_CORE_DIR != root / "ora_pg_etl/core"
                or Path(__file__).resolve(strict=True) != _CORE_DIR / "factory.py"):
            raise runtime.ConfigError("Фабрика и проект из разных каталогов DAG, требуется новый импорт")
        entry = root / relative
        if entry.resolve(strict=True) != entry or not entry.is_file():
            raise runtime.ConfigError("Требуется обычный файл DAG без подмены пути проекта")
    except (OSError, RuntimeError) as exc:
        raise runtime.ConfigError("Не удалось разрешить путь к фабрике или файлу DAG") from exc
    directory = entry.with_name("config")
    loads = runtime.parse_loads(project, directory)
    dags = {}
    for item in sorted(loads, key=lambda entry: entry.flow.dag_id):
        if item.flow.table.enabled:
            try:
                dags[item.flow.dag_id] = _load_dag(item, directory)
            except Exception:
                logging.getLogger(__name__).error("Не удалось создать DAG %s", item.flow.dag_id)
    return dags
