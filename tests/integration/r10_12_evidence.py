"""Сопоставление попыток двух СУБД для отчёта Р10.12 без текста ошибок и входных данных."""

import argparse
import csv
from datetime import datetime
import json
from pathlib import Path
import sys

from r10_04_lab import execute, pg
from r10_12_lab import ADMIN, CLEAN, OUT, check_context, meta

_ADMIN_INFO = """
import json
from airflow.models import DagRun
from airflow.utils.session import create_session
with create_session() as session:
    print(json.dumps({r.run_id: [r.conf.get(k) for k in ("project","operation","postgres","flow_id")]
                      for r in session.query(DagRun).filter_by(dag_id="ora_pg_etl_admin")}))
"""
_ATTEMPTS = """
    SELECT json_build_array(t.dag_id, t.run_id, t.task_id, d.state, t.state, t.try_number,
            t.task_display_name, COALESCE(
                (SELECT json_agg(json_build_array(f.start_date,f.end_date) ORDER BY f.id)
                 FROM task_fail f WHERE (f.dag_id,f.run_id,f.task_id)=(t.dag_id,t.run_id,t.task_id)),
                json_build_array(json_build_array(t.start_date,t.end_date))))
    FROM task_instance t JOIN dag_run d USING(dag_id,run_id) ORDER BY d.id,t.task_id
"""


def _route(dag, task, conf):
    if dag == ADMIN:
        project, operation, db, flow = conf
        if operation.startswith("reconcile_") and operation != "reconcile_status":
            db = "airflow"
        if not db:
            db = ("analytics" if flow == "billing__payments" else "dwh" if project == "crm" or flow
                  else "dwh+analytics")
        return project, operation, db, flow
    if task.startswith("error_"):
        return task[6:], "diagnostic", "", ""
    flow = task[6:] if dag == CLEAN else dag.replace("_load_", "__")
    return (flow.split("__")[0], "retention" if dag == CLEAN else "load",
            "analytics" if flow == "billing__payments" else "dwh", flow)


def _capture():
    check_context()
    assert not meta("""SELECT 1 FROM dag_run WHERE state NOT IN ('success','failed');
        SELECT 1 FROM dag WHERE NOT is_paused;
        SELECT 1 FROM variable WHERE starts_with(key,'etl_reconcile_');
        SELECT 1 FROM import_error; SELECT 1 FROM xcom;""")
    info = execute("airflow", "env", "AIRFLOW__LOGGING__LOGGING_LEVEL=CRITICAL", "python", "-", sql=_ADMIN_INFO)
    admin = json.loads(info)
    records = []
    for db in ("dwh", "analytics"):
        data = pg(db, """SELECT json_build_array(id,started_at,finished_at,run_id,status,
                        inserted,updated,deleted,new_versions) FROM etl.run_log ORDER BY run_id""")
        records.extend([db, *json.loads(line)] for line in data.splitlines())
    return {"flows": records, "admin": admin, "tasks": [json.loads(row) for row in meta(_ATTEMPTS).splitlines()]}


def collect(replay=None, clock_runs=()):
    """Печатает CSV и проверяет привязку строк журнала к интервалам попыток.

    При replay читает ранее сохранённые тестовые результаты без подключения к стенду.
    """
    if replay:
        source = json.loads(replay.read_text(encoding="utf-8"))
    else:
        source = _capture()
        (OUT / "evidence.json").write_text(json.dumps(source, indent=2), encoding="utf-8")
    records, admin = source["flows"], source["admin"]
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow("env project db flow_id dag_id run_id task_id operation attempt dag_state task_state timing "
                    "etl_run_id status inserted updated deleted new_versions".split())
    iso = datetime.fromisoformat
    anomalies = dict(row.split("=") for row in clock_runs)
    need_repeat = set()
    for dag, run, task, outcome, result, count, label, spans in source["tasks"]:
        project, op, database, flow = _route(dag, task, admin.get(run))
        assert f"{task} [DEV " in label and len(spans) == count
        for i, (start, end) in enumerate(spans, 1):
            group = [r for r in records if op == "load" and r[:2] == [database, flow]]
            reversed_time = run in anomalies and iso(start) > iso(end)
            if reversed_time:
                # При обратном ходе часов принимаем только явно сопоставленный
                # номер ETL. Эту попытку не засчитываем без корректного повтора.
                assert op == "load"
                number = int(anomalies.pop(run))
                matches = [r for r in group if r[4] == number]
                assert len(matches) == 1
                assert iso(matches[0][2]) < iso(start) and iso(matches[0][3]) <= iso(end)
            else:
                assert iso(start) <= iso(end), (run, start, end)
                matches = [r for r in group if iso(start) <= iso(r[2]) <= iso(r[3]) <= iso(end)]
            # Обычный откат даёт три одинаковые ошибки. Повтор должен
            # подтвердить именно эту попытку в следующем запуске.
            signature = (dag, result, count, i, tuple(tuple(r[5:]) for r in matches))
            if reversed_time:
                need_repeat.add(signature)
            else:
                need_repeat.discard(signature)
            assert len(matches) <= 2
            if op == "load" and result == "success":
                assert [r[5] for r in matches] == ["ok"]
            for match in matches or [[]]:
                if match:
                    records.remove(match)
                counters = ["NULL" if value is None else value for value in match[4:]]
                writer.writerow(["DEV", project, database, flow, dag, run, task, op, i,
                                 outcome, result, "reversed" if reversed_time else "ok", *(counters or [""] * 6)])
    assert not records, records
    assert not anomalies and not need_repeat, "Требуется подтверждённый повтор после скачка часов"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--replay", type=Path)
    parser.add_argument("--clock-run", action="append", default=[], metavar="AIRFLOW_ID=ETL_ID",
                        help="Исследованный запуск с обратным ходом часов, требуется корректный повтор")
    args = parser.parse_args()
    collect(args.replay, args.clock_run)
