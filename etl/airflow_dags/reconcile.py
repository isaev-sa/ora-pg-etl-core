"""Ручная сверка из общего DAG. Выбор и проверка маршрута остаются у вызывающей задачи."""

from datetime import datetime, timedelta
from hashlib import sha256
import re

if __package__ == "etl.airflow_dags":
    from ..dags.etl_reconcile import marker
else:
    from .etl_reconcile import marker


class ReconcileError(RuntimeError):
    """Безопасный для журнала код отказа. При ошибке не разрешать повтор загрузки."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


_ATTEMPT = re.compile(r"[0-9a-f]{32}")
# Оператор может произвольно назвать DagRun. Для нестандартных имён выводим
# только отпечаток, по которому можно сопоставить запуск из интерфейса Airflow.
_GENERATED = re.compile(
    r"(scheduled|manual|dataset_triggered|backfill)__"
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?[+-][0-9]{2}:[0-9]{2}"
)
_LIMIT = 20

# Один снимок даже при READ COMMITTED. Приоритет у отдельной записи
# unknown со временем из попытки и у строки, на которую ссылается состояние.
# У ok своё серверное время, в журнале нет внешнего ключа на попытку Airflow.
_SNAPSHOT = """
    WITH state AS (
        SELECT last_watermark, last_load_id, last_run_id, updated_at
        FROM etl.table_state WHERE id = %s
    ), recent AS (
        SELECT run_id AS pg_run_id, status, started_at, finished_at,
               started_at = %s AS same_start,
               CASE WHEN profile IN ('State-incremental','State-full','State-replace',
                         'History-diff','History-generation','Event-append') THEN profile END AS profile,
               CASE WHEN direction IN ('oracle2pg','pg2oracle') THEN direction END AS direction,
               inserted, updated, deleted, new_versions
        FROM etl.run_log
        WHERE id = %s AND status IN ('ok','error','unknown')
        ORDER BY (status = 'unknown' AND started_at = %s) DESC NULLS LAST,
                 (run_id = (SELECT last_run_id FROM state)) DESC NULLS LAST,
                 run_id DESC
        LIMIT %s
    )
    SELECT (SELECT row_to_json(state) FROM state),
           (SELECT json_agg(recent) FROM recent)
"""


def _read(env, flow_id):
    if (env not in ("DEV", "STAGE", "PROD") or not isinstance(flow_id, str)
            or not re.fullmatch(r"[A-Za-z0-9_.-]+__[A-Za-z0-9_.-]+", flow_id)):
        raise ReconcileError("invalid_scope")
    try:
        value = marker(env, flow_id)
    except (TypeError, KeyError, ValueError):
        raise ReconcileError("invalid_marker") from None
    except Exception:
        raise ReconcileError("metastore_unavailable") from None
    if value is None:
        return None

    try:
        run = value["run_id"]
        started = datetime.fromisoformat(value["started_at"])
        if ((value["env"], value["flow_id"]) != (env, flow_id)
                or not _ATTEMPT.fullmatch(value["attempt_id"])
                or type(value["try_number"]) is not int or value["try_number"] < 1
                or started.utcoffset() != timedelta(0)
                or value["reason"] not in ("COMMIT не подтверждён", "ROLLBACK не подтверждён")
                or not isinstance(run, str) or not run.strip() or len(run) > 250):
            raise ReconcileError("invalid_marker")
        return dict(attempt_id=value["attempt_id"], try_number=value["try_number"],
                    started_at=started.isoformat(), reason=value["reason"],
                    airflow_run_id=run if _GENERATED.fullmatch(run) else None,
                    airflow_run_id_sha256=sha256(run.encode()).hexdigest())
    except (TypeError, KeyError, ValueError):
        raise ReconcileError("invalid_marker") from None


def reconcile_status(env: str, flow_id: str, *, read_session) -> dict:
    """Возвращает absent или pending с попыткой и безопасным снимком метаданных.

    Передайте разрешённую пару среды и полного ID. read_session() должен
    открыть отдельную проверенную транзакцию READ ONLY и выдать курсор.
    Сбои чтения вызывают ReconcileError. Наличие записей не устанавливает
    исход транзакции Oracle и не заменяет внешнюю проверку приёмника.
    """
    attempt = _read(env, flow_id)
    if attempt is None:
        return dict(status="absent", env=env, flow_id=flow_id)

    started = datetime.fromisoformat(attempt["started_at"])
    try:
        with read_session() as cursor:
            cursor.execute("SHOW transaction_read_only")
            if cursor.fetchone()[0] != "on":
                raise ReconcileError("read_only_required")
            cursor.execute(_SNAPSHOT, (flow_id, started, flow_id, started, _LIMIT + 1))
            state, records = cursor.fetchone()
    except ReconcileError:
        raise
    except Exception:
        raise ReconcileError("diagnostics_unavailable") from None

    records = records or []
    journal = sorted(records[:_LIMIT], key=lambda row: row["pg_run_id"], reverse=True)
    found = any(row["status"] == "unknown" and row["same_start"] for row in journal)
    return dict(status="pending", env=env, flow_id=flow_id, **attempt,
                state=state, journal=journal, truncated=len(records) > _LIMIT,
                unknown_recorded=found)


def reconcile_release(env: str, flow_id: str, *, attempt_id: str, confirmed: bool) -> dict:
    """После внешней сверки снимает только указанную попытку и возвращает released.

    При отсутствии явного True, неверной попытке или сбое вызывает ReconcileError.
    После сбоя фиксации metastore проверьте статус заново. DAG остаётся на паузе.
    """
    if confirmed is not True:
        raise ReconcileError("confirmation_required")
    if not isinstance(attempt_id, str) or not _ATTEMPT.fullmatch(attempt_id):
        raise ReconcileError("invalid_attempt")
    current = _read(env, flow_id)
    if current is None:
        raise ReconcileError("absent")
    if current["attempt_id"] != attempt_id:
        raise ReconcileError("attempt_mismatch")
    try:
        # Чтение выше проверяет формат. От замены после чтения защищает
        # сравнение Р9 под FOR UPDATE в той же транзакции, что и удаление.
        marker(env, flow_id, release_attempt=attempt_id)
    except (TypeError, KeyError, ValueError):
        raise ReconcileError("marker_changed") from None
    except Exception:
        raise ReconcileError("release_unconfirmed") from None
    return dict(status="released", env=env, flow_id=flow_id, attempt_id=attempt_id)
