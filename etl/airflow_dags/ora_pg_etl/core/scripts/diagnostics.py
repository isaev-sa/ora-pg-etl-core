"""Диагностика регистрации. Текст PostgreSQL, план и значения полей не являются сообщениями."""

from dataclasses import dataclass, fields
import re

from .config import TableConfig


@dataclass(frozen=True)
class Issue:
    """Факты одной проверки, без текста исключения и значений из каталога."""

    stage: str
    reason: str
    field: str | None = None
    sqlstate: str | None = None


_FIELDS = {f.name for f in fields(TableConfig)}
_STAGES = _FIELDS | {
    "config", "objects", "relations", "session", "policy", "transaction", "state", "registration",
    "delete_check", "retention", "pushdown", "permissions", "dependencies", "binding",
}

# Набор причин ограничен местом вызова. В частности, одноимённое ограничение
# прикладной таблицы и произвольный RAISE EXCEPTION не кодируют ошибку ядра.
# Значения — этап для оператора и параметр, когда его можно установить.
_RELATIONS = {
    "source_kind": ("source", "source"),
    "target_kind": ("target", "target"),
    "source_inheritance": ("source", "source"),
    "target_inheritance": ("target", "target"),
    "view_schema": ("source", "source"),
    "view_dependencies": ("source", "source"),
    "view_select": ("source", "source"),
    "view_binding": ("source", "source"),
    "object_changed": ("source", "source"),
    "view_unpopulated": ("source", "source"),
    "source_rls": ("source", "source"),
    "oracle_key": ("target", "target"),
    "delete_shared": ("delete_check", "target"),
    "history_shared": ("target", "target"),
    "target_alias": ("target", "target"),
    "bulk_shared": ("oracle_bulk_delete", "target"),
    "bulk_mode": ("oracle_bulk_delete", "oracle_bulk_delete"),
}
_FDW = {"fdw_kind", "fdw_server", "fdw_usage", "fdw_mapping", "fdw_select", "fdw_insert",
        "fdw_readonly", "fdw_dblink", "fdw_route"}
_COLUMNS = {
    "history_reserved": ("load_cols", "load_cols"),
    "history_column": ("target", "target"),
    "target_rls": ("target", "target"),
    "source_rls": ("source", "source"),
    "load_cols": ("load_cols", "load_cols"),
    "key_cols": ("key_cols", "key_cols"),
    "key_unique": ("key_cols", "key_cols"),
    "watermark_col": ("watermark_col", "watermark_col"),
    "safety_lag": ("safety_lag", "safety_lag"),
    "delete_period_mode": ("delete_check", "delete_check_period_mode"),
    "delete_col": ("delete_check", "delete_check_col"),
    "delete_strategy": ("delete_check", "delete_check_strategy"),
    "delete_interval": ("delete_check", "delete_check_interval"),
    "delete_period": ("delete_check", "delete_check_mode"),
    "delete_profile": ("delete_check", "profile"),
    "delete_privilege": ("target", "target"),
    "delete_precision": ("delete_check", "key_cols"),
    "delete_trigger": ("delete_check", "target"),
    "delete_isolation": ("delete_check", "delete_check_mode"),
    "delete_plan": ("delete_check", "key_cols"),
    "delete_range_plan": ("delete_check", "delete_check_strategy"),
}
_RETENTION = {
    "retention_mode": ("retention", "retention_mode"),
    "retention_interval": ("retention", "retention_interval"),
    "retention_calendar": ("retention", "retention_interval"),
    "retention_select": ("retention", "target"),
    "retention_delete": ("retention", "target"),
    "target_rls": ("target", "target"),
    "retention_trigger": ("retention", "target"),
    "retention_cascade": ("retention", "target"),
    "retention_col": ("retention", "retention_col"),
}
_CORE = {
    "relations": _RELATIONS, "load_cols": _COLUMNS, "retention": _RETENTION,
    "binding": {"oracle_binding": ("target", "target")},
    "oracle_bulk_delete": {
        "bulk_route": ("oracle_bulk_delete", "target"),
        "bulk_execute": ("oracle_bulk_delete", "oracle_bulk_delete"),
        "bulk_privilege": ("oracle_bulk_delete", "target"),
        "bulk_peer": ("oracle_bulk_delete", "target"),
        "bulk_trigger": ("oracle_bulk_delete", "target"),
    },
}

_ORACLE_BULK = {
    "20901": "bulk_remote_identity",
    "20902": "bulk_remote_object",
    "20903": "bulk_remote_privilege",
    "20904": "bulk_remote_trigger",
    "20905": "bulk_remote_cascade",
    "20906": "bulk_remote_policy",
    "20908": "bulk_remote_alias",
    "20909": "bulk_remote_ambiguous",
}

_MESSAGES = {
    "target_alias": "для одного приёмника Oracle используйте одну foreign table во всех потоках",
    "bulk_shared": "для массового удаления выделите отдельную таблицу Oracle одному потоку",
    "bulk_mode": "массовое удаление допустимо для pg2oracle State-replace",
    "bulk_route": "сверьте приёмник, PDB и mapping с допуском confirm_oracle_bulk_target",
    "bulk_execute": "выдайте владельцу ядра прямой EXECUTE на oracle_execute(name,text) и закройте доступ PUBLIC",
    "bulk_privilege": "проверьте права SELECT, INSERT и DELETE на foreign table",
    "bulk_peer": "подтвердите новый или изменившийся маршрут записи через admin",
    "bulk_trigger": "сверьте активные триггеры DELETE на foreign table",
    "bulk_remote_identity": "сверьте DB_UNIQUE_NAME, PDB и SESSION_USER Oracle с подтверждёнными значениями",
    "bulk_remote_object": "сверьте OBJECT_ID и порядок настройки выделенной физической таблицы Oracle",
    "bulk_remote_privilege": "проверьте прямые Oracle SELECT, INSERT и DELETE у пользователя write mapping",
    "bulk_remote_trigger": "сверьте активные триггеры DELETE на физической таблице Oracle",
    "bulk_remote_cascade": "у цели есть входящий каскад Oracle DELETE или SET NULL",
    "bulk_remote_policy": "на физической таблице Oracle включена политика строк",
    "bulk_remote_alias": "второй маршрут записи ведёт к выделенной таблице Oracle",
    "bulk_remote_ambiguous": "сверьте неоднозначное назначение второго Oracle-маршрута",
    "bulk_remote": "подключитесь тем же mapping и проверьте таблицу Oracle, сведения словаря, права, "
                   "триггеры DELETE, входящие каскады и политики строк",
    "object_name": "проверьте полное имя и схему постоянного прикладного объекта",
    "object_missing": "объект отсутствует. Проверьте имя и схему",
    "schema_usage": "нет USAGE на схему. Проверьте права владельца ядра",
    "object_kind": "тип объекта не поддерживается. Проверьте направление и профиль",
    "object_changed": "объект изменился. Повторите проверку после завершения DDL",
    "source_kind": "проверьте тип источника. Для чтения Oracle нужны foreign table или доверенный VIEW, "
                   "для записи в Oracle нужна локальная таблица или для State-replace допустимое представление",
    "target_kind": "проверьте тип приёмника. Для oracle2pg нужна локальная таблица, для pg2oracle — foreign table",
    "source_inheritance": "используйте источник без наследования",
    "target_inheritance": "используйте приёмник без наследования",
    "view_schema": "схема VIEW отсутствует в filter_schemas. Сверьте доверенные схемы установки",
    "view_dependencies": "проверьте, что VIEW напрямую зависит от одной foreign table oracle_fdw",
    "view_binding": "сверьте OID, схему и имя представления с политикой и повторите регистрацию",
    "view_select": "проверьте право SELECT на представление и USAGE на схему",
    "view_unpopulated": "материализованное представление не заполнено. Владелец источника должен выполнить REFRESH",
    "fdw_kind": "проверьте, что foreign table использует oracle_fdw",
    "fdw_server": "проверьте сервер FDW в списке разрешённых для этого направления",
    "fdw_usage": "нет USAGE на сервер FDW. Проверьте права владельца VIEW или вызывающей роли",
    "fdw_mapping": "проверьте персональный USER MAPPING исполняющей роли",
    "fdw_select": "проверьте SELECT на foreign table для владельца VIEW или вызывающей роли",
    "fdw_insert": "проверьте право INSERT на foreign table",
    "fdw_readonly": "проверьте опцию readonly приёмника Oracle",
    "fdw_dblink": "используйте объект Oracle без dblink",
    "fdw_route": "маршрут oracle_fdw не подтверждён. Сверьте объект, сервер, права и mapping",
    "route_changed": "фактический маршрут FDW отличается от регистрации. Сверьте объект и назначение сервера",
    "catalog_binding": "привязка Oracle не соответствует разрешению проекта. Сверьте объект и маршрут FDW",
    "oracle_binding": "не удалось подтвердить приёмник Oracle. Сверьте настройки маршрута записи",
    "oracle_key": "для upsert и replace проверьте опцию key на колонках PK приёмника Oracle",
    "history_shared": "для History-generation выделите отдельный приёмник",
    "history_reserved": "исключите служебные колонки истории из load_cols",
    "history_column": "проверьте типы служебных колонок истории и возможность записи",
    "load_cols": "проверьте непустую проекцию, общие колонки и отсутствие повторов",
    "ddl_column_limit": "сократите load_cols. Вместе со служебными полями допустимо не более 1600 колонок",
    "key_cols": "проверьте непустой набор ключей в проекции без NULL и повторов",
    "key_limit": "проверьте максимальное число колонок индекса",
    "system_column": "исключите системные имена колонок",
    "key_unique": "нужен PK или UNIQUE по полному набору ключей для ON CONFLICT",
    "watermark_col": "проверьте наличие колонки в источнике. Ожидается timestamp without time zone",
    "safety_lag": "проверьте конечный неотрицательный интервал без сдвига границы вперёд",
    "delete_shared": "для сверки удалений выделите отдельный приёмник",
    "delete_strategy": "выберите batches или range. Для range нужен oracle2pg State-incremental by_key_period и дата в key_cols",
    "delete_range_plan": "проверьте обе включённые границы даты и неизменный фильтр VIEW в Oracle query",
    "delete_period_mode": "проверьте delete_check_period_mode. Допустимы rolling и calendar_month",
    "delete_col": "проверьте delete_check_col в проекции и тип даты или времени в приёмнике",
    "delete_interval": "проверьте положительный delete_check_interval и соответствие режиму периода",
    "delete_period": "задавайте параметры периода только для by_key_period",
    "delete_profile": "для сверки удалений используйте State-upsert",
    "delete_privilege": "для сверки удалений требуется DELETE на приёмнике. Проверьте права владельца ядра",
    "delete_precision": "сверьте точность всех частей ключа по фактическим типам Oracle, FDW, VIEW и приёмника",
    "delete_trigger": "проверьте триггеры, правила и каскады DELETE на приёмнике",
    "delete_isolation": "для единого снимка проверьте isolation_level сервера oracle_fdw",
    "delete_explain": "не удалось построить план поиска ключей. Проверьте VIEW, типы ключей и доступ к FDW",
    "delete_plan": "проверьте прямую проекцию всех частей ключа и передачу условий в Oracle query",
    "retention_mode": "проверьте режим retention_mode",
    "retention_interval": "проверьте конечный положительный retention_interval и сдвиг порога в прошлое",
    "retention_calendar": "проверьте календарную границу и целое число месяцев или лет в retention_interval",
    "retention_select": "для очистки проверьте SELECT на приёмнике",
    "retention_delete": "для очистки проверьте DELETE на приёмнике",
    "retention_trigger": "для очистки проверьте правила и триггеры DELETE на приёмнике",
    "retention_cascade": "проверьте входящие внешние ключи с изменением строк при DELETE",
    "retention_col": "проверьте retention_col. Ожидается date, timestamp или timestamptz",
    "retention_profile": "проверьте локальный State-upsert и положительный retention_batch",
    "retention_shared": "проверьте совместимость профилей и единственного владельца retention общей цели",
    "retention_owners": "несколько владельцев retention. Оставьте одного владельца общей цели",
    "retention_incompatible": "несовместимая цель retention. Для всех потоков цели проверьте oracle2pg и upsert",
    "temp": "для снимков требуется TEMP в БД. Проверьте права владельца ядра",
    "source_rls": "проверьте RLS источника",
    "target_rls": "проверьте активную политику RLS приёмника",
    "lock_target": "проверьте право блокировки приёмника в SHARE ROW EXCLUSIVE",
    "delete": "проверьте право DELETE на приёмнике для замены строк",
    "select": "проверьте право SELECT на читаемые колонки",
    "required": "проверьте заполнение обязательных колонок вне проекции и DEFAULT",
    "sequence": "проверьте USAGE или UPDATE на последовательность для DEFAULT",
    "generated": "исключите из записи generated и identity always",
    "insert": "проверьте право INSERT на записываемые колонки",
    "update": "проверьте право UPDATE на обновляемые колонки",
    "insert_type": "типы несовместимы при вставке. Сверьте типы колонок проекции",
    "compare_type": "типы несовместимы при сравнении. Сверьте типы колонок проекции",
    "registration_missing": "запись в etl.table_config отсутствует. Проверьте применение конфигурации",
    "registration_mismatch": "поле {field} отличается от конфигурации. Сверьте YAML и регистрацию",
    "binding_mismatch": "подтверждение приёмника Oracle отсутствует или отличается. Сверьте привязку и регистрацию",
    "binding_unexpected": "для чтения из Oracle обнаружено лишнее подтверждение. Сверьте oracle_bindings",
    "write_failed": "запись не выполнена. Проверьте ограничения и права на регистрацию",
    "write_mismatch": "результат записи отличается от проекта. Сверьте регистрацию",
    "orphan_state": "есть состояние без конфигурации. Сверьте историю и исходную регистрацию",
    "state_change": "при наличии состояния нельзя менять {field}. Используйте новый ID или отдельную миграцию",
    "state_binding": "при наличии состояния нельзя менять привязку Oracle. Сверьте исходный маршрут",
    "yaml": "проверьте файл потока, профиль, cron и настройки среды",
    "filename": "ожидается обычный файл flows/<project>__<flow_id>.yaml",
    "stale": "параметры или разрешения изменились после постановки в очередь",
    "policy": "проверьте правила проекта, направление, подключения и общие цели",
    "policy_flow": "политика не разрешает поток. Сверьте направление, объекты и маршрут проекта",
    "policy_connection": "политика не подтверждает подключение. Сверьте среду и conn_id",
    "policy_names": "совпадение имён. Проверьте уникальность ID и dag_id",
    "policy_scope": "операция отклонена до работы с БД. Проверьте отказы остальных потоков",
    "session": "проверьте подключение, идентичность БД и логины сеанса",
    "owner": "проверьте версию ядра, владельца и его права",
    "mode": "сверьте версию установки с политикой",
    "runner": "проверьте права роли исполнителя и её логина",
    "installation": "требуется проектная установка SQL-ядра. Проверьте режим установки",
    "busy": "конфигурация или состояние заняты. Дождитесь завершения операции",
    "unknown_commit": "ответ на COMMIT не подтверждён. До повтора выполните ручную сверку через admin",
    "unknown_rollback": "откат не подтверждён. До повтора выполните ручную сверку через admin",
    "unknown_read_end": "не подтверждено завершение транзакции чтения. Проверьте подключение и повторите проверку через admin",
    "unknown_read_rollback": "не подтверждён откат транзакции чтения. Проверьте подключение и повторите проверку через admin",
    "dependencies": "проверьте зависимости requirements-db.txt, включая pglast",
    "db_error": "причина не установлена. Проверьте параметры этого этапа и журнал БД у администратора",
}


def _state(value):
    return value if isinstance(value, str) and re.fullmatch("[0-9A-Z]{5}", value) else None


def lost_session(exc):
    """Возвращает True при признаке сбоя сеанса, который нельзя отнести к объекту."""
    # Форматирование отказов проекта доступно и при автономном разборе YAML.
    import psycopg2

    state = _state(getattr(exc, "pgcode", None)) or ""
    return (isinstance(exc, psycopg2.InterfaceError)
            or (isinstance(exc, psycopg2.OperationalError) and not state)
            or state.startswith("08") or state in {"57P01", "57P02", "57P03"})


def sql_issue(exc, stage, field=None):
    """Возвращает известную причину ядра либо только подтверждённый этап и SQLSTATE."""
    state = _state(getattr(exc, "pgcode", None))
    diag = getattr(exc, "diag", None)
    constraint = getattr(diag, "constraint_name", None)
    if stage == "load_cols" and field is None:
        # Вложенный EXPLAIN может получить любое исключение из функции VIEW,
        # включая метку ядра. Распознаём кадр EXECUTE по сигнатуре PostgreSQL,
        # без разбора локализованного сообщения и повторного обращения к FDW.
        # Собственный RAISE после получения плана сохраняет код delete_plan.
        context = getattr(diag, "context", None)
        if isinstance(context, str):
            for line in reversed(context.splitlines()):
                if "etl.check_oracle_key_plan(text,integer)" in line.replace('"', ''):
                    if "EXECUTE" in line:
                        return Issue("delete_check", "delete_explain", "key_cols", state)
                    break
    if stage == "load_cols" and field is not None:
        # Разбор совместимости типов не вызывает валидаторы ядра.
        return Issue(stage, "db_error", field, state)
    if stage == "binding" and field != "target":
        # При удалении лишней привязки для oracle2pg подтверждение приёмника
        # не вызывалось. Одноимённая метка триггера не доказывает отказ ядра.
        return Issue(stage, "db_error", sqlstate=state)
    if state == "P0001" and isinstance(constraint, str) and constraint.startswith("etl_"):
        reason = constraint[4:]
        if stage == "relations" and reason in _FDW and field in {"source", "target"}:
            return Issue(field, reason, field, state)
        cause = _CORE.get(stage, {}).get(reason)
        if cause:
            return Issue(cause[0], reason, cause[1], state)
    if stage == "oracle_bulk_delete":
        oracle_code = re.search(r"\bORA-(2090[1-689]):", getattr(diag, "message_detail", None) or "")
        reason = _ORACLE_BULK[oracle_code[1]] if oracle_code else "bulk_remote"
        return Issue(stage, reason, field, state)
    return Issue(stage, "db_error", None if stage == "relations" else field, state)


def describe(issue):
    """Возвращает пояснение только по шаблонам. Не подставляет свободный текст или данные строк."""
    field = issue.field if issue.field in _FIELDS else None
    template = _MESSAGES.get(issue.reason)
    if issue.stage == "pushdown" and issue.reason.startswith("pushdown_"):
        # Для preview и apply модуль pglast по-прежнему не требуется.
        from .pushdown import PUSHDOWN_MESSAGES

        template = PUSHDOWN_MESSAGES.get(issue.reason)
    if not template or ("{field}" in template and not field):
        template = _MESSAGES["db_error"]
    text = template.format(field=field).rstrip(".")
    if field and field != issue.stage and field not in text and issue.stage != "pushdown":
        text = f"{field} — {text}"
    state = _state(issue.sqlstate)
    return text + (f" (SQLSTATE {state})." if state else ".")


def message(operation, issue, flow_id=None):
    """Возвращает строку отчёта для проверенного ID из YAML или всей группы."""
    stage = issue.stage if issue.stage in _STAGES else "objects"
    return f"{flow_id or 'группа'} — {operation} / {stage} — {describe(issue)}"
