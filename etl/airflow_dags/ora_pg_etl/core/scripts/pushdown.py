"""Доказательство переноса условий одного источника по деревьям SELECT и EXPLAIN."""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
import re

from pglast import ast, parse_sql, scan
from pglast.enums import A_Expr_Kind, BoolExprType
from pglast.error import Error


# Текст и действие выбираем по коду. В плане и определении VIEW встречаются
# литералы, имена колонок и фактическая граница из состояния потока.
PUSHDOWN_MESSAGES = {
    "pushdown_skipped": "план не проверялся из-за ошибки объекта. Исправьте её и повторите check.",
    "pushdown_dependency": "не определён единственный объект Oracle. Проверьте зависимости и опцию table.",
    "pushdown_identifier": "имя Oracle может быть усечено. Проверьте длину идентификаторов.",
    "pushdown_query": "нет текста SELECT. Проверьте определение VIEW и поле Oracle query в плане.",
    "pushdown_view_with": "валидатор не поддерживает WITH в определении VIEW. Используйте простой SELECT.",
    "pushdown_select": "валидатору нужен простой SELECT из одного источника. Сверьте VIEW и Oracle query.",
    "pushdown_relation": "источник в FROM не подтверждён. Сверьте зависимость VIEW и опции foreign table.",
    "pushdown_cast": "неизвестны тип или точность преобразования. Проверьте приведения типов в условиях.",
    "pushdown_column_cast": "возможна потеря значения колонки. Проверьте приведение её типа в условии.",
    "pushdown_column": "ожидается ссылка на колонку источника. Проверьте выражения в условиях и проекции.",
    "pushdown_column_name": "неизвестная колонка или псевдоним. Сверьте имена с источником.",
    "pushdown_literal": "в сравнении ожидается литерал. Проверьте наличие параметров и NULL.",
    "pushdown_date": "неверная дата в условии. Проверьте литерал timestamp.",
    "pushdown_string_cast": "неподдерживаемое преобразование строки. Проверьте тип и формат литерала.",
    "pushdown_literal_type": "неподдерживаемый тип литерала. Проверьте типы в условиях.",
    "pushdown_number_cast": "возможна потеря числового значения. Проверьте точность и диапазон приведения.",
    "pushdown_condition": "условие не поддерживается. Используйте сравнения, IS NULL и логические операции.",
    "pushdown_view_watermark": "не определено поле watermark. Проверьте проекцию VIEW и watermark_col.",
    "pushdown_delta": "не распознана граница дельты. Проверьте watermark_col и условие etl.delta_predicate.",
    "pushdown_plan": "неверная структура плана. Проверьте формат JSON в EXPLAIN.",
    "pushdown_scan_count": "ожидается один Foreign Scan. Проверьте число удалённых чтений в плане.",
    "pushdown_scan": "Foreign Scan другого источника или операции. Сверьте источник и план чтения.",
    "pushdown_ambiguous": "неоднозначные имена колонок Oracle. Сверьте регистр имён в foreign table.",
    "pushdown_watermark": "граница watermark не подтверждена. Сверьте условие дельты с WHERE в Oracle query.",
    "pushdown_filter": "фильтр VIEW не подтверждён. Сверьте его с WHERE в Oracle query.",
    "pushdown_watermark_filter": "граница watermark и фильтр VIEW не подтверждены. Сверьте WHERE в Oracle query.",
    "pushdown_extra": "в Oracle query обнаружены лишние условия. Сверьте WHERE с фильтром и границей дельты.",
    "pushdown_parse": "не удалось разобрать план или условие. Проверьте формат EXPLAIN и выражения в SELECT.",
    "pushdown_unknown": "передача условий не подтверждена. Сверьте источник и поле Oracle query в плане.",
}


class Unconfirmed(ValueError):
    """Передаёт код отказа верификации и имя параметра без фрагментов запроса."""

    def __init__(self, reason: str, field: str = "source"):
        self.reason = reason if reason in PUSHDOWN_MESSAGES else "pushdown_unknown"
        self.field = field if field in ("source", "watermark_col") else None
        super().__init__(PUSHDOWN_MESSAGES[self.reason])


@dataclass(frozen=True)
class Source:
    """Одна зависимость из pg_depend или сама foreign table, с опциями oracle_fdw."""

    schema: str
    relation: str
    owner: str | None
    table: str
    columns: dict[str, str]
    view: str | None = None


def _oracle_sql(query):
    # В общем подмножестве грамматик PostgreSQL и oracle_fdw регистр
    # некавыченных имён сворачивается в разные стороны. Литералы не меняем.
    parts = []
    pos = 0
    for token in scan(query):
        if token.name != "IDENT":
            continue
        raw = query[token.start:token.end + 1]
        name = raw[1:-1].replace('""', '"') if raw.startswith('"') else raw.upper()
        if len(name.encode()) > 63:
            raise Unconfirmed("pushdown_identifier")
        parts.extend((query[pos:token.start], raw if raw.startswith('"') else f'"{name}"'))
        pos = token.end + 1
    return "".join(parts) + query[pos:]


def _select(query, source, *, oracle):
    if not isinstance(query, str) or not query:
        raise Unconfirmed("pushdown_query")
    stmt = parse_sql(_oracle_sql(query) if oracle else query)
    if len(stmt) != 1 or not isinstance(stmt[0].stmt, ast.SelectStmt):
        raise Unconfirmed("pushdown_select")
    stmt = stmt[0].stmt
    if not oracle and stmt.withClause:
        raise Unconfirmed("pushdown_view_with")
    if (any(getattr(stmt, k) for k in stmt if k not in ("targetList", "fromClause", "whereClause"))
            or len(stmt.fromClause or ()) != 1 or not isinstance(stmt.fromClause[0], ast.RangeVar)):
        raise Unconfirmed("pushdown_select")
    rel, = stmt.fromClause
    expected = (source.owner, source.table) if oracle else (source.schema, source.relation)
    if rel.catalogname or (rel.schemaname, rel.relname) != expected or (rel.alias and rel.alias.colnames):
        raise Unconfirmed("pushdown_relation")
    return stmt, rel.alias.aliasname if rel.alias else rel.relname


def _type(node):
    typ = node.typeName
    names = [part.sval for part in typ.names]
    if typ.typmods or typ.arrayBounds or names[:-1] not in ([], ["pg_catalog"]):
        raise Unconfirmed("pushdown_cast")
    return names[-1]


# Разрешаем только преобразования, сохраняющие значение. Например,
# timestamp(0) отбрасывает доли секунды и не доказывает ту же границу.
_WIDEN = {"int2": {"int4", "int8", "numeric"}, "int4": {"int8", "numeric"},
          "int8": {"numeric"}, "varchar": {"text"}, "text": {"varchar"}}


def _column(node, alias, columns):
    if isinstance(node, ast.TypeCast):
        name, typ = _column(node.arg, alias, columns)
        dest = _type(node)
        if dest != typ and dest not in _WIDEN.get(typ, ()):
            raise Unconfirmed("pushdown_column_cast")
        return name, dest
    if not isinstance(node, ast.ColumnRef) or not all(isinstance(f, ast.String) for f in node.fields):
        raise Unconfirmed("pushdown_column")
    *prefix, name = [part.sval for part in node.fields]
    if prefix not in ([], [alias]) or name not in columns:
        raise Unconfirmed("pushdown_column_name")
    return columns[name]


def _literal(node):
    typ = None
    if isinstance(node, ast.TypeCast):
        typ, node = _type(node), node.arg
    if not isinstance(node, ast.A_Const) or node.isnull:
        raise Unconfirmed("pushdown_literal")
    val = node.val
    if isinstance(val, ast.String):
        if typ == "timestamp":
            value = val.sval.removesuffix(" AD")
            if re.fullmatch(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(?:\.\d{1,6})?", value):
                try:
                    return "timestamp", datetime.fromisoformat(value)
                except ValueError:
                    raise Unconfirmed("pushdown_date") from None
        if typ in (None, "text", "varchar"):
            return "text", val.sval
        if typ not in ("int2", "int4", "int8", "numeric") or not re.fullmatch(
                r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?", val.sval):
            raise Unconfirmed("pushdown_string_cast")
        number = Decimal(val.sval)
    elif isinstance(val, (ast.Integer, ast.Float)):
        number = Decimal(val.ival if isinstance(val, ast.Integer) else val.fval)
    else:
        raise Unconfirmed("pushdown_literal_type")
    if typ not in (None, "numeric"):
        bits = {"int2": 16, "int4": 32, "int8": 64}.get(typ)
        if not bits or number != number.to_integral_value() or not -(2**(bits-1)) <= number < 2**(bits-1):
            raise Unconfirmed("pushdown_number_cast")
    return "number", number


_REVERSE = {">": "<", "<": ">", "=": "=", "<>": "<>", ">=": "<=", "<=": ">="}


def _condition(node, alias, columns):
    if isinstance(node, ast.BoolExpr):
        op = {BoolExprType.AND_EXPR: "AND", BoolExprType.OR_EXPR: "OR", BoolExprType.NOT_EXPR: "NOT"}
        return op[node.boolop], frozenset(_condition(n, alias, columns) for n in node.args)
    if isinstance(node, ast.NullTest) and not node.argisrow:
        return node.nulltesttype.name, _column(node.arg, alias, columns)[0]
    if (isinstance(node, ast.A_Expr) and node.kind == A_Expr_Kind.AEXPR_OP and len(node.name) == 1
            and node.name[0].sval in _REVERSE):
        op, left, right = node.name[0].sval, node.lexpr, node.rexpr
        if isinstance(left, ast.A_Const) or (isinstance(left, ast.TypeCast) and isinstance(left.arg, ast.A_Const)):
            left, right, op = right, left, _REVERSE[op]
        return op, _column(left, alias, columns)[0], _literal(right)
    raise Unconfirmed("pushdown_condition")


def _terms(node, alias, columns):
    """Разворачиваем только верхние AND. Внутри OR ни одна ветка не обязательна."""
    if node is None:
        return set()
    if isinstance(node, ast.BoolExpr) and node.boolop == BoolExprType.AND_EXPR:
        return set().union(*(_terms(arg, alias, columns) for arg in node.args))
    return {_condition(node, alias, columns)}


def _expected(source, delta):
    local = {k: (k, v) for k, v in source.columns.items()}
    business = set()
    if source.view is not None:
        view, alias = _select(source.view, source, oracle=False)
        business = _terms(view.whereClause, alias, local)
    if not delta:
        return business, None

    # Само условие получено из etl.delta_predicate, включая экранированное
    # имя выходного поля представления и рассчитанную в PostgreSQL границу.
    predicate = parse_sql("SELECT 1" + delta)[0].stmt.whereClause
    name = predicate.lexpr.fields[0].sval
    if source.view is not None:
        matches = [t.val for t in view.targetList if t.name == name or
                   (not t.name and isinstance(t.val, ast.ColumnRef) and t.val.fields[-1].sval == name)]
        if len(matches) != 1:
            raise Unconfirmed("pushdown_view_watermark", "watermark_col")
        name, _ = _column(matches[0], alias, local)
    value = _literal(predicate.rexpr)
    if (name not in source.columns or predicate.name[0].sval != ">" or value[0] != "timestamp"):
        raise Unconfirmed("pushdown_delta", "watermark_col")
    return business, (">", name, value)


def _scans(node):
    if not isinstance(node, dict) or not isinstance(node.get("Node Type"), str):
        raise Unconfirmed("pushdown_plan")
    if node["Node Type"] == "Foreign Scan":
        yield node
    for child in node.get("Plans", []):
        yield from _scans(child)


def _verify(plan, source, delta):
    if not isinstance(plan, list) or len(plan) != 1:
        raise Unconfirmed("pushdown_plan")
    scans = list(_scans(plan[0]["Plan"]))
    if len(scans) != 1:
        raise Unconfirmed("pushdown_scan_count")
    node, = scans
    if (node.get("Relation Name") != source.relation or node.get("Schema", source.schema) != source.schema
            or node.get("Operation", "Select") != "Select"):
        raise Unconfirmed("pushdown_scan")
    business, watermark = _expected(source, delta)
    query, alias = _select(node.get("Oracle query"), source, oracle=True)
    # По §14 имена соответствуют 1:1. Обычное имя в PostgreSQL хранится
    # строчными буквами, в Oracle прописными. Смешанный регистр сохраняется.
    names = {k.upper() if re.fullmatch("[a-z_][a-z0-9_$]*", k) else k: k for k in source.columns}
    if len(names) != len(source.columns):
        raise Unconfirmed("pushdown_ambiguous")
    columns = {key: (name, source.columns[name]) for key, name in names.items()}
    remote = _terms(query.whereClause, alias, columns)
    missing_filter = not business.issubset(remote)
    if watermark and watermark not in remote:
        if missing_filter:
            raise Unconfirmed("pushdown_watermark_filter")
        raise Unconfirmed("pushdown_watermark", "watermark_col")
    if missing_filter:
        raise Unconfirmed("pushdown_filter")
    if remote != business | ({watermark} if watermark else set()):
        raise Unconfirmed("pushdown_extra")


def verify_pushdown(plan: list, source: Source, delta: str = "") -> None:
    """Проверяет один EXPLAIN (FORMAT JSON) без исполнения запроса.

    delta — фрагмент WHERE ядра или пустая строка для full. При несовпадении
    источника, условий или неподдерживаемой форме возбуждает Unconfirmed.
    """
    try:
        _verify(plan, source, delta)
    except (Error, InvalidOperation, AttributeError, IndexError, KeyError, TypeError, RecursionError):
        raise Unconfirmed("pushdown_parse") from None
