"""Фабрика одной рабочей загрузки. Регистрация DAG остаётся в точке входа проекта."""

from pathlib import Path

from . import runtime

if __package__ == "etl.airflow_dags":
    from ..dags.etl_load import LoadStopped, run_load
    from ..dags.etl_reconcile import Guard
else:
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

        # ФТ-28 не меняет профиль. Для каждого профиля в §5 есть только
        # одна пара режимов, уже проверенная при сборке каталога.
        table = flow.table
        for key, mode in (("load_mode", table.load_mode), ("delete_check", table.delete_check_mode)):
            if run.conf.get(key) not in (None, mode):
                raise runtime.ConfigError(f"dag_run.conf.{key} не соответствует профилю")
        if route.grant.direction == "pg2oracle" and table.delete_check_mode != "none":
            raise runtime.ConfigError("Профиль не поддерживает загрузку в Oracle")

        def connect():
            # Даже поиск Connection откладываем до проверки признака сверки.
            return PostgresHook(postgres_conn_id=route.grant.rule.conn_id).get_conn()

        guard = Guard(flow.env, table.id, run.run_id, ti.try_number)
        run_load(connect, guard=guard, flow_id=table.id, profile=table.profile,
                 base_direction=table.direction, dag_run=run,
                 verify_session=lambda cursor: runtime.verify_runner(cursor, route.grant))
    except (runtime.ConfigError, runtime.access.PolicyError, LoadStopped) as exc:
        raise AirflowFailException(str(exc)) from None
    except Exception as exc:
        # Сообщение SQL после отката сохраняет etl.log_load_error. В журнал
        # Airflow не передаём строки сервера или параметры подключения.
        raise RuntimeError(
            f"Поток {flow_id}: сбой загрузки ({type(exc).__name__}), проверьте подключение и etl.run_log"
        ) from None


def build_load(project: str, flow_id: str, config_dir: str | Path):
    """Возвращает DAG для полного ID проекта или None для выключенного потока.

    Читает Variable environment и соседний каталог настроек. При ошибке
    среды, пути или записи передаёт ConfigError для диагностики в DagBag.
    """
    from airflow import DAG
    from airflow.operators.python import PythonOperator
    from airflow.timetables.trigger import CronTriggerTimetable
    import pendulum

    parsed = runtime.parse_flow(project, flow_id, config_dir)
    flow = parsed.flow
    if not flow.table.enabled:
        return None

    plan = flow.planning
    with DAG(
        dag_id=flow.dag_id,
        tags=["etl", project],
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
            op_kwargs=dict(project=project, flow_id=flow_id, config_dir=str(Path(config_dir).absolute())),
            retries=2,
            do_xcom_push=False,
        )
    return dag
