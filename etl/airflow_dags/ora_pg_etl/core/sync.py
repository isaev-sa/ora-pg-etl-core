"""Синхронизация YAML и ручное управление одной и той же регистрацией."""

from contextlib import contextmanager
from dataclasses import replace
import json
from pathlib import Path
import re

from . import runtime
from .etl_reconcile import marker
from .scripts.project_config import rejection_messages

_DAG = "ora_pg_etl_sync"
_UNCERTAIN = {"applying", "unknown"}


class _WriterBusy(runtime.ConfigError):
    """Блокировка занята другим писателем, результат получен от metastore."""


@contextmanager
def _writer():
    from airflow import settings
    from sqlalchemy import text

    # У admin и sync разные dag_id. Один писатель для всего цикла, включая
    # промежутки между фиксацией в ETL и подтверждением в metastore.
    # create_session() повторно использует сеанс потока. Фиксация Variable
    # в нём не должна снимать блокировку, поэтому соединение выделенное.
    with settings.engine.begin() as connection:
        acquired = connection.execute(text("SELECT pg_try_advisory_xact_lock(4543564, -11)")).scalar()
        if acquired is False:
            raise _WriterBusy("Уже выполняется сверка регистрации")
        if acquired is not True:
            raise runtime.ConfigError("Не удалось подтвердить блокировку регистрации")
        yield


def _report_cycle(operation, status, stage, detail):
    prefix = "ETL_SYNC" if operation == "sync" else "ETL_ADMIN"
    result = dict(project="metadata", postgres="metadata", status=status,
                  messages=[f"цикл — {operation} / {stage} — {detail}"])
    print(prefix, json.dumps(result, ensure_ascii=False), flush=True)


@contextmanager
def _cycle(operation):
    # Занятость отдельной группы допускает завершение sync. Отказ всего
    # цикла всегда прерывает задачу, даже если причина тоже busy.
    try:
        with _writer():
            yield
    except _WriterBusy:
        _report_cycle(operation, "busy", "registration",
                      "Уже выполняется сверка регистрации в metastore. Дождитесь её завершения.")
        raise
    except Exception:
        _report_cycle(operation, "failed", "registration",
                      "Проверьте доступ к метаданным Airflow и результат регистрации перед повтором.")
        # manage вызывают и напрямую, без обработчика задачи Airflow.
        raise runtime.ConfigError("Ошибка цикла регистрации") from None


def _running(rows):
    from airflow.models import DagRun, TaskInstance as TI
    from airflow.utils.session import create_session
    from sqlalchemy import and_, or_

    dags = [r.dag_id for r in rows]
    tasks = ["clean_" + r.flow_id for r in rows]
    with create_session() as session:
        queued = session.query(DagRun).filter(DagRun.dag_id.in_(dags), DagRun.state == "queued").count()
        states = session.query(TI.state).filter(
            or_(TI.dag_id.in_(dags), and_(TI.dag_id == "ora_pg_etl_retention", TI.task_id.in_(tasks))),
            TI.state.in_(["running", "queued", "restarting", "scheduled", "up_for_retry"])).all()
    # Пауза может удерживать queued неограниченно. Такую задачу остановит
    # проверка исходной версии, когда планировщик снова выдаст её исполнителю.
    if queued or states:
        print("ETL_QUEUE", queued, [state for state, in states])
    return any(state in ("running", "restarting") for state, in states)


def _fresh(snapshot, rows):
    current = runtime.parse_projects(snapshot.root)
    versions = {r.flow_id: r for r in rows}
    fresh = {f.table.id: runtime.candidate(f, versions[f.table.id].route)
             for f in current.flows if f.table.id in versions}
    if (current.env != snapshot.env or current.code != snapshot.code or any(
            r.flow_id not in fresh or fresh[r.flow_id].registration != r.registration for r in rows)):
        raise runtime.ConfigError("Во время регистрации изменилась конфигурация")


def _process(snapshot, flow, old, database, connect, operation):
    key, group = flow.table.id, flow.postgres
    wanted = runtime.candidate(flow, old.route if old else None)
    phase = "ready" if flow.table.enabled else "disabled"

    def report(status, message, stage="registration"):
        return database.GroupResult(group, status, (f"{key} — {operation} / {stage} — {message}",))

    def perform(action):
        result, = database.run_groups(action, snapshot.flows, connect,
                                      project=flow.project, postgres=group, ids={key})
        return result

    def change(row, next_row):
        runtime.transition([(row, next_row)])
        return next_row

    uncertain = old and old.phase in _UNCERTAIN
    if old is None and operation != "check" and marker(flow.env, key):
        return report("rejected", "восстановите исходную регистрацию для сверки")
    if old and old.project != flow.project:
        change(old, old if uncertain else replace(old, phase="blocked"))
        return report("rejected", "смена проекта требует отдельной миграции")

    same = old and old.registration == wanted.registration
    active = same and old.phase == phase
    if active and operation == "sync":
        if old.schedule != wanted.schedule:
            runtime.transition([(old, replace(old, schedule=wanted.schedule))], pause=False)
        return report("ok", "Изменений регистрации нет")

    if uncertain and operation == "sync":
        change(old, old)
        checked = perform("check")
        note = f"{key} — sync / transaction — требуется ручная сверка регистрации через admin"
        return database.GroupResult(group, "unknown", (note,) + (() if checked.ok else checked.messages))

    verifying = same and old.phase == "verify"
    if operation == "check" or (operation == "apply" and (active or uncertain)):
        checked = perform("check")
        drift = active and checked.ok and (checked.confirmed or {}).get(key) != old.route
        if active and checked.ok and not drift:
            return checked if operation == "check" else report("committed", "Изменений регистрации нет")
        if operation == "check":
            if not checked.ok or drift:
                if old and old.phase == "ready":
                    change(old, replace(old, phase="blocked"))
                return report("failed", "изменился подтверждённый маршрут") if drift else checked
            if not (uncertain or verifying):
                return checked
        elif uncertain and not checked.ok and not checked.failed_ids:
            return checked

    row = old if verifying else wanted
    if operation != "check" and not verifying:
        change(old, row)
    if _running([row]) or marker(row.env, key):
        return report("busy", "Дождитесь завершения операции или сверки загрузки", "transaction")
    _fresh(snapshot, [row])
    if operation != "check":
        if verifying:
            checked = perform("check")
            # После подтверждённого COMMIT оператор мог ещё раз пересоздать VIEW.
            # Решение о допустимости нового OID принимает штатная регистрация.
            if operation == "apply" and flow.table.profile == "State-replace" and key in checked.changed_sources:
                row = change(row, wanted)
                verifying = False
        if not verifying:
            row = change(row, replace(row, phase="applying"))
            applied = perform("apply")
            if not applied.ok:
                change(row, replace(row, phase="unknown" if applied.status == "unknown" else "pending"))
                return applied
            row = change(row, replace(row, phase="verify"))
            checked = perform("check")
        if not checked.ok:
            note = (f"{key} — check / registration — регистрация уже зафиксирована (COMMIT), сверка не пройдена. "
                    "Допуск не выдан. Устраните причину и повторите check.")
            return replace(checked, messages=(note, *checked.messages))
    confirmed = runtime.candidate(flow, checked.confirmed[key])
    approved = replace(confirmed, generation=row.generation, phase=phase)
    _fresh(snapshot, [approved])
    change(old if operation == "check" else row, approved)
    return report("ok" if operation == "check" else "committed", "Регистрация проверена, загрузки на паузе")


def manage(snapshot, database, connect, *, operation="sync", project=None, flow_id=None, postgres=None):
    """Применяет выбранные группы либо выполняет ручную сверку.

    Возвращает результаты по ID. Сбой одного потока не откатывает
    остальные. При недоступной блокировке писателя выводит общий отказ
    и прерывает весь цикл исключением.
    """
    if operation not in ("sync", "check", "apply"):
        raise runtime.ConfigError("Неизвестная операция регистрации")
    results = []

    def add(name, result, key=None):
        # Один и тот же безопасный отчёт для журнала и вызывающего кода.
        # Повторный вывод вне JSON терял проект и разрывал сообщения группы.
        if operation == "sync":
            print("ETL_SYNC", json.dumps(dict(project=name, postgres=result.postgres, flow_id=key,
                                              status=result.status, messages=result.messages),
                                          ensure_ascii=False), flush=True)
        results.append(result)

    with _cycle(operation):
        # У DagModel общая пауза для всех сред. Возврат к прежней среде
        # не должен оживить её старый допуск после включения DAG в другой.
        for env in runtime.ENVIRONMENTS:
            if env == snapshot.env:
                continue
            previous = runtime.records(env, corrupt=set())
            revoke = [(old, replace(old, phase="blocked"))
                      for old in previous.values() if old.phase == "ready"]
            for pair in revoke:
                runtime.transition([pair])
        corrupt = set()
        known = runtime.records(snapshot.env, corrupt=corrupt)
        if operation == "sync":
            broken = {p.project: p for p in snapshot.projects if p.errors}
            for name, item in sorted(broken.items()):
                safe = name if re.fullmatch(r"[A-Za-z0-9_.-]+", name) else "metadata"
                reports = rejection_messages(item, operation) or (
                    ("metadata", ("группа — sync / config — проверьте YAML проекта",)),)
                for database_name, messages in reports:
                    add(safe, database.GroupResult(database_name, "failed", messages))
            live = {f.table.id for f in snapshot.flows}
            stale = {r.flow_id for p in broken.values() for r in p.rejections if r.issue.reason == "stale"}
            for old in known.values():
                if old.flow_id not in live and old.flow_id not in stale:
                    item = broken.get(old.project)
                    failed = item and (item.unavailable or not item.rejections or
                                       any(r.flow_id in (None, old.flow_id) for r in item.rejections))
                    phase = "blocked" if failed else "removed"
                    if old.phase in _UNCERTAIN:
                        phase = old.phase
                    if old.phase == phase:
                        continue
                    try:
                        runtime.transition([(old, replace(old, phase=phase))])
                    except Exception:
                        add("metadata", database.GroupResult("metadata", "failed", (
                            "группа — sync / registration — не удалось заблокировать прежний допуск. "
                            "Проверьте записи допуска и состояние DAG",)))
            if corrupt - {runtime.record_key(snapshot.env, fid) for fid in live}:
                add("metadata", database.GroupResult("metadata", "failed", (
                    "группа — sync / registration — повреждена Variable. Проверьте записи допуска",)))
        for flow in snapshot.flows:
            if ((project is None or project == flow.project)
                    and (flow_id is None or flow_id == flow.table.id)
                    and (postgres is None or postgres == flow.postgres)):
                key = flow.table.id
                try:
                    if runtime.record_key(snapshot.env, key) in corrupt:
                        result = database.GroupResult(flow.postgres, "failed", (
                            f"{key} — {operation} / registration — проверьте повреждённую запись допуска",))
                    else:
                        result = _process(snapshot, flow, known.get(key), database, connect, operation)
                except Exception:
                    result = database.GroupResult(flow.postgres, "failed", (
                        f"{key} — {operation} / registration — проверьте конфигурацию, метаданные и исход операции",))
                add(flow.project, result, key)
    return tuple(results)


def _run(root, run_id):
    from .admin import _connect, _database, _dependency_message

    try:
        snapshot = runtime.parse_projects(root)
        snapshot, _ = runtime.queued(snapshot, _DAG, "sync", run_id, ())
        try:
            database = _database("check")
        except (ImportError, ValueError):
            _report_cycle("sync", "failed", "dependencies", _dependency_message(managed=True))
            raise
    except Exception:
        raise runtime.ConfigError("Проверьте среду, версию DagRun, конфигурацию, зависимости и доступ к метаданным") from None
    try:
        results = manage(snapshot, database, _connect)
    except Exception:
        raise runtime.ConfigError("Цикл регистрации прерван. Проверьте журнал задачи") from None
    if any(not item.ok and item.status != "busy" for item in results):
        raise runtime.ConfigError("Синхронизация неполна. Проверьте статусы проектов")


def _external(root, run_id):
    import sys

    # ExternalPythonOperator переносит только эту функцию в отдельный процесс.
    sys.path.append(root)
    from ora_pg_etl.core.sync import _run
    _run(root, run_id)


def build_sync(dags_root):
    """Создаёт минутный DAG. Отказ среды исключает импорт."""
    from airflow import DAG
    from airflow.operators.python import ExternalPythonOperator
    from airflow.timetables.trigger import CronTriggerTimetable
    import pendulum

    root = Path(dags_root).resolve()
    snapshot = runtime.parse_projects(root)
    with DAG(
        _DAG, schedule=CronTriggerTimetable("* * * * *", timezone="UTC"),
        start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
        catchup=False, max_active_runs=1, is_paused_upon_creation=False,
        auto_register=False, tags=["etl", "sync"],
        access_control={"Admin": {"can_read", "can_edit"}},
    ) as dag:
        runtime.publish_snapshot(dag, snapshot.env, {"sync": snapshot.code}, entries=snapshot.binding.entries)
        ExternalPythonOperator(
            task_id="sync", task_display_name="sync",
            python=runtime.admin_python(),
            python_callable=_external, op_args=[str(root)], retries=0,
            do_xcom_push=False, show_return_value_in_logs=False,
        )
    return dag
