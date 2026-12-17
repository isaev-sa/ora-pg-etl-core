"""Фабрика независимых DAG загрузки одного проекта."""

from pathlib import Path

from . import runtime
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
            if current != route:
                raise runtime.ConfigError("Маршрут изменился перед CALL")

        guard = Guard(flow.env, table.id, run.run_id, ti.try_number)
        run_load(connect, guard=guard, flow_id=table.id, profile=table.profile,
                 base_direction=table.direction, dag_run=run, before_call=before_call,
                 verify_session=lambda cursor: runtime.verify_runner(cursor, route.grant))
    except (runtime.ConfigError, runtime.access.PolicyError, LoadStopped) as exc:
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
        PythonOperator(
            task_id="load",
            task_display_name=parsed.binding.task_display_name("load"),
            python_callable=_execute_load,
            op_kwargs=dict(project=flow.project, flow_id=flow.table.id, config_dir=str(config_dir)),
            retries=2,
            do_xcom_push=False,
        )
    return dag


def build_project_dags(entrypoint: str | Path) -> dict:
    """Возвращает DAG включённых потоков для публикации в globals() проекта.

    При ошибке пути, среды, YAML или политики разбор прерывается до публикации
    любого DAG этого проекта. Другие проекты разбираются независимо.
    """
    path = Path(entrypoint).absolute()
    project = path.parent.parent.name
    root = Path(__file__).resolve().parents[2]
    if (path != root / project / "etl" / f"dag_{project}_etl.py"
            or path.resolve() != path or not path.is_file()):
        raise runtime.ConfigError("Ожидается файл <project>/etl/dag_<project>_etl.py рядом с ora_pg_etl")
    directory = path.with_name("config")
    loads = runtime.parse_loads(project, directory)
    return {item.flow.dag_id: _load_dag(item, directory)
            for item in sorted(loads, key=lambda entry: entry.flow.dag_id) if item.flow.table.enabled}
