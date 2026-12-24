"""Синхронизация YAML и ручное управление одной и той же регистрацией."""

from collections import defaultdict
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


def _status(rows, phase):
    new = [replace(r, phase=phase) for r in rows]
    runtime.transition(zip(rows, new))
    return new


def _block_ready(pairs, failed_ids=()):
    blocked = [(old, replace(old, phase="blocked"))
               for old, _ in pairs if old and old.phase == "ready"
               and (not failed_ids or old.flow_id in failed_ids)]
    if blocked:
        runtime.transition(blocked)


def _fresh(snapshot, rows):
    current = runtime.parse_projects(snapshot.root)
    fresh = {f.table.id: runtime.candidate(f, current.policy) for f in current.flows}
    if (current.env != snapshot.env or current.code != snapshot.code or any(
            r.flow_id not in fresh or fresh[r.flow_id].registration != r.registration for r in rows)):
        raise runtime.ConfigError("Во время регистрации изменилась конфигурация")


def _process(snapshot, flows, known, database, connect, operation):
    group = flows[0].postgres
    project = flows[0].project
    wanted = [runtime.candidate(f, snapshot.policy) for f in flows]

    def report(status, message, *, flow_id=None, stage="registration"):
        scope = flow_id or "группа"
        return database.GroupResult(group, status, (f"{scope} — {operation} / {stage} — {message}",))

    def perform(action, rows):
        result, = database.run_groups(action, snapshot.flows, snapshot.policy, connect,
                                      project=project, postgres=group, ids={r.flow_id for r in rows})
        return result

    # Смена физической БД не переносит состояние и привязки из прежней БД.
    # Запрет действует и при восстановлении ранее удалённой записи.
    changes, uncertain, stable, existing = [], [], [], []
    for new, flow in zip(wanted, flows):
        old = known.get(new.flow_id)
        # Если сохранился только признак сверки, по новому YAML нельзя
        # установить, в какой БД выполнялась исходная попытка.
        if old is None and operation != "check" and marker(new.env, new.flow_id):
            return report("rejected", "восстановите исходную регистрацию для сверки", flow_id=new.flow_id)
        if old and (old.project != new.project or old.database != new.database):
            runtime.transition([(old, replace(old, phase=old.phase if old.phase in _UNCERTAIN else "blocked"))])
            return report("rejected", "смена проекта или БД требует отдельной миграции", flow_id=new.flow_id)
        if old and old.phase in _UNCERTAIN:
            uncertain.append(old)
        phase = "ready" if flow.table.enabled else "disabled"
        if old and old.phase == phase and old.registration == new.registration:
            if old.schedule != new.schedule:
                stable.append((old, replace(old, schedule=new.schedule)))
            existing.append((old, new))
            continue
        changes.append((old, new))

    if operation == "apply" and existing:
        checked = perform("check", [new for old, new in existing])
        if not checked.ok:
            changes.extend((old, new) for old, new in existing
                           if not checked.failed_ids or old.flow_id in checked.failed_ids)
        elif not changes:
            return report("committed", "Изменений регистрации нет")
    if operation == "check":
        checked = perform("check", wanted)
        if not checked.ok:
            # После обнаружения расхождения нельзя полагаться на прежнее
            # подтверждение, даже если сам YAML не менялся. При общем отказе
            # сеанса результат недостоверен для всей выбранной группы.
            _block_ready(existing + changes, checked.failed_ids)
            return checked
        changes = [(old, new) for old, new in changes if old and old.phase in _UNCERTAIN]
        if not changes:
            return checked
    if operation == "sync" and stable:
        runtime.transition(stable, pause=False)
    if not changes:
        return report("ok", "Изменений регистрации нет")

    if uncertain and operation == "sync":
        runtime.transition([(old, old if old in uncertain else new) for old, new in changes])
        # При потере результата COMMIT даже совпавшие поля требуют участия оператора.
        checked = perform("check", uncertain)
        held = tuple(f"{r.flow_id} — sync / transaction — требуется ручная сверка регистрации через admin"
                     for r in uncertain)
        return database.GroupResult(group, "unknown", held + (() if checked.ok else checked.messages))

    rows = [new for old, new in changes]
    verifying = operation == "sync" and all(
        old and old.phase == "verify" and old.registration == new.registration for old, new in changes)
    if operation != "check":
        if uncertain:
            # Сбой сверки unknown не отменяет уже выявленных расхождений.
            # Сохраняем неопределённый исход, отзываем допуски до выхода.
            try:
                checked = perform("check", uncertain)
            except Exception:
                _block_ready(changes)
                raise
            if not checked.ok and not checked.failed_ids:
                _block_ready(changes)
                return checked
        if verifying:
            rows = [old for old, new in changes]
        else:
            runtime.transition(changes)
    if _running(rows) or any(marker(r.env, r.flow_id) for r in rows):
        return report("busy", "Дождитесь завершения операции или сверки загрузки", stage="transaction")
    _fresh(snapshot, rows)
    if operation != "check" and not verifying:
        rows = _status(rows, "applying")
        applied = perform("apply", rows)
        if not applied.ok:
            _status(rows, "unknown" if applied.status == "unknown" else "pending")
            return applied
        rows = _status(rows, "verify")
    checked = perform("check", rows)
    if not checked.ok:
        # Только verify означает подтверждённую фиксацию, в том числе при
        # повторной сверке в следующем цикле. Ручной check не пишет в ETL.
        if operation != "check":
            note = ("группа — check / registration — регистрация уже зафиксирована (COMMIT), сверка не пройдена. "
                    "Допуск не выдан. Устраните причину и повторите check.")
            return replace(checked, messages=(note, *checked.messages))
        return checked
    _fresh(snapshot, rows)
    enabled = {f.table.id for f in flows if f.table.enabled}
    approved = [replace(r, phase="ready" if r.flow_id in enabled else "disabled") for r in rows]
    previous = [old for old, new in changes] if operation == "check" else rows
    runtime.transition(zip(previous, approved))
    return report("ok" if operation == "check" else "committed",
                  "Регистрация проверена, загрузки на паузе — " + ", ".join(r.flow_id for r in rows))


def manage(snapshot, database, connect, *, operation="sync", project=None, flow_id=None, postgres=None):
    """Применяет выбранные группы либо выполняет ручную сверку.

    Возвращает результаты каждой логической БД. Сбой одной группы не откатывает
    остальные. При недоступной блокировке писателя выводит общий отказ
    и прерывает весь цикл исключением.
    """
    if operation not in ("sync", "check", "apply"):
        raise runtime.ConfigError("Неизвестная операция регистрации")
    groups = defaultdict(list)
    results = []

    def add(name, result):
        # Один и тот же безопасный отчёт для журнала и вызывающего кода.
        # Повторный вывод вне JSON терял проект и разрывал сообщения группы.
        if operation == "sync":
            print("ETL_SYNC", json.dumps(dict(project=name, postgres=result.postgres,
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
            if revoke:
                runtime.transition(revoke)
        corrupt = set()
        known = runtime.records(snapshot.env, corrupt=corrupt)
        if operation == "sync":
            broken = {p.project: p for p in snapshot.projects if p.errors}
            for name, item in sorted(broken.items()):
                safe = name if re.fullmatch(r"[A-Za-z0-9_.-]+", name) else "metadata"
                reports = rejection_messages(item, operation) or (
                    ("metadata", ("группа — sync / policy — проверьте YAML и политику проекта",)),)
                for database_name, messages in reports:
                    add(safe, database.GroupResult(database_name, "failed", messages))
            live = {f.table.id for f in snapshot.flows}
            for old in known.values():
                if old.flow_id not in live:
                    phase = "blocked" if old.project in broken else "removed"
                    if old.phase in _UNCERTAIN:
                        phase = old.phase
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
                groups[flow.project, flow.postgres].append(flow)
        for (name, group), flows in groups.items():
            try:
                damaged = [f.table.id for f in flows if runtime.record_key(snapshot.env, f.table.id) in corrupt]
                if damaged:
                    result = database.GroupResult(group, "failed", (
                        f"{', '.join(damaged)} — {operation} / registration — проверьте повреждённую запись допуска",))
                else:
                    result = _process(snapshot, flows, known, database, connect, operation)
            except Exception:
                result = database.GroupResult(group, "failed", (
                    f"группа — {operation} / registration — проверьте конфигурацию, метаданные и исход операции",))
            add(name, result)
    return tuple(results)


def _run(root, run_id):
    from .admin import _connect, _database, _dependency_message

    try:
        snapshot = runtime.parse_projects(root)
        runtime._check_run(snapshot.binding, _DAG, "sync", run_id, ())
        try:
            database = _database("check")
        except (ImportError, ValueError):
            _report_cycle("sync", "failed", "dependencies", _dependency_message(managed=True))
            raise
    except Exception:
        raise runtime.ConfigError("Проверьте среду, версию DagRun, политику, зависимости и доступ к метаданным") from None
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
    """Создаёт минутный DAG. Отказ среды или политики исключает импорт."""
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
        ExternalPythonOperator(
            task_id="sync", task_display_name=snapshot.binding.task_display_name("sync"),
            python=runtime.admin_python(),
            python_callable=_external, op_args=[str(root)], retries=0,
            do_xcom_push=False, show_return_value_in_logs=False,
        )
    return dag
