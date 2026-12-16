"""Доказательство переноса условий одного источника по деревьям SELECT и EXPLAIN."""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
import re

from pglast import ast, parse_sql, scan
from pglast.enums import A_Expr_Kind, BoolExprType
from pglast.error import Error


class Unconfirmed(ValueError):
    """Условие не доказано. Тексты запросов и статические литералы не выводим."""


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
            raise Unconfirmed("имя Oracle может быть усечено при разборе")
        parts.extend((query[pos:token.start], raw if raw.startswith('"') else f'"{name}"'))
        pos = token.end + 1
    return "".join(parts) + query[pos:]


def _select(query, source, *, oracle):
    if not isinstance(query, str) or not query:
        raise Unconfirmed("нет текста SELECT")
    stmt = parse_sql(_oracle_sql(query) if oracle else query)
    if len(stmt) != 1 or not isinstance(stmt[0].stmt, ast.SelectStmt):
        raise Unconfirmed("ожидается один SELECT")
    stmt = stmt[0].stmt
    if (any(getattr(stmt, k) for k in stmt if k not in ("targetList", "fromClause", "whereClause"))
            or len(stmt.fromClause or ()) != 1 or not isinstance(stmt.fromClause[0], ast.RangeVar)):
        raise Unconfirmed("ожидается простой SELECT из одной foreign table")
    rel, = stmt.fromClause
    expected = (source.owner, source.table) if oracle else (source.schema, source.relation)
    if rel.catalogname or (rel.schemaname, rel.relname) != expected or (rel.alias and rel.alias.colnames):
        raise Unconfirmed("FROM не соответствует зависимости или опциям foreign table")
    return stmt, rel.alias.aliasname if rel.alias else rel.relname


def _type(node):
    typ = node.typeName
    names = [part.sval for part in typ.names]
    if typ.typmods or typ.arrayBounds or names[:-1] not in ([], ["pg_catalog"]):
        raise Unconfirmed("преобразование с неизвестной точностью или типом")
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
            raise Unconfirmed("не доказано сохранение значения колонки при приведении")
        return name, dest
    if not isinstance(node, ast.ColumnRef) or not all(isinstance(f, ast.String) for f in node.fields):
        raise Unconfirmed("ожидается ссылка на колонку источника")
    *prefix, name = [part.sval for part in node.fields]
    if prefix not in ([], [alias]) or name not in columns:
        raise Unconfirmed("неизвестная колонка или псевдоним источника")
    return columns[name]


def _literal(node):
    typ = None
    if isinstance(node, ast.TypeCast):
        typ, node = _type(node), node.arg
    if not isinstance(node, ast.A_Const) or node.isnull:
        raise Unconfirmed("ожидается непустой литерал без параметров")
    val = node.val
    if isinstance(val, ast.String):
        if typ == "timestamp":
            value = val.sval.removesuffix(" AD")
            if re.fullmatch(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(?:\.\d{1,6})?", value):
                try:
                    return "timestamp", datetime.fromisoformat(value)
                except ValueError:
                    raise Unconfirmed("неверная дата в литерале") from None
        if typ in (None, "text", "varchar"):
            return "text", val.sval
        if typ not in ("int2", "int4", "int8", "numeric") or not re.fullmatch(
                r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?", val.sval):
            raise Unconfirmed("неподдерживаемое преобразование строки")
        number = Decimal(val.sval)
    elif isinstance(val, (ast.Integer, ast.Float)):
        number = Decimal(val.ival if isinstance(val, ast.Integer) else val.fval)
    else:
        raise Unconfirmed("неподдерживаемый тип литерала")
    if typ not in (None, "numeric"):
        bits = {"int2": 16, "int4": 32, "int8": 64}.get(typ)
        if not bits or number != number.to_integral_value() or not -(2**(bits-1)) <= number < 2**(bits-1):
            raise Unconfirmed("не доказано сохранение значения числового литерала")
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
    raise Unconfirmed("условие вне поддерживаемых сравнений, IS NULL и логических операций")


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
            raise Unconfirmed("не определено поле watermark в проекции view")
        name, _ = _column(matches[0], alias, local)
    value = _literal(predicate.rexpr)
    if (name not in source.columns or predicate.name[0].sval != ">" or value[0] != "timestamp"):
        raise Unconfirmed("не распознана граница etl.delta_predicate")
    return business, (">", name, value)


def _scans(node):
    if not isinstance(node, dict) or not isinstance(node.get("Node Type"), str):
        raise Unconfirmed("неверная структура узла EXPLAIN")
    if node["Node Type"] == "Foreign Scan":
        yield node
    for child in node.get("Plans", []):
        yield from _scans(child)


def _verify(plan, source, delta):
    if not isinstance(plan, list) or len(plan) != 1:
        raise Unconfirmed("ожидается один план EXPLAIN")
    scans = list(_scans(plan[0]["Plan"]))
    if len(scans) != 1:
        raise Unconfirmed(f"ожидается один Foreign Scan, получено {len(scans)}")
    node, = scans
    if (node.get("Relation Name") != source.relation or node.get("Schema", source.schema) != source.schema
            or node.get("Operation", "Select") != "Select"):
        raise Unconfirmed("Foreign Scan другого источника или операции")
    business, watermark = _expected(source, delta)
    query, alias = _select(node.get("Oracle query"), source, oracle=True)
    # По §14 имена соответствуют 1:1. Обычное имя в PostgreSQL хранится
    # строчными буквами, в Oracle прописными. Смешанный регистр сохраняется.
    names = {k.upper() if re.fullmatch("[a-z_][a-z0-9_$]*", k) else k: k for k in source.columns}
    if len(names) != len(source.columns):
        raise Unconfirmed("неоднозначные имена колонок Oracle")
    columns = {key: (name, source.columns[name]) for key, name in names.items()}
    remote = _terms(query.whereClause, alias, columns)
    missing = []
    if watermark and watermark not in remote:
        missing.append(f"watermark {watermark[1]!r} > {watermark[2][1].isoformat(' ')}")
    if not business.issubset(remote):
        missing.append("статический фильтр view")
    if missing:
        raise Unconfirmed("в WHERE не подтверждены " + ", ".join(missing))
    if remote != business | ({watermark} if watermark else set()):
        raise Unconfirmed("лишние условия в WHERE")


def verify_pushdown(plan: list, source: Source, delta: str = "") -> None:
    """Проверяет один EXPLAIN (FORMAT JSON) без исполнения запроса.

    delta — фрагмент WHERE ядра или пустая строка для full. При несовпадении
    источника, условий или неподдерживаемой форме возбуждает Unconfirmed.
    """
    try:
        _verify(plan, source, delta)
    except (Error, InvalidOperation, AttributeError, IndexError, KeyError, TypeError, RecursionError):
        raise Unconfirmed("не удалось разобрать план, SELECT или литерал") from None
