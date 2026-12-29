"""Повторная регистрация источника State-replace на отдельном стенде XE без scheduler."""
from dataclasses import replace
from unittest import TestCase

from load_progress import ProgressLab, one
from ora_pg_etl.core.scripts import apply_config, check_db, config_db
from r11_faults import _results
from view_access import EXPECTED, Registration, VIEW


def _record(cur, flow):
    return one(cur, """
        SELECT c.source::oid, c.registered_route, c.xmin::text, b.xmin::text,
               to_jsonb(s), (SELECT count(*) FROM etl.run_log l WHERE l.id = c.id)
        FROM etl.table_config c LEFT JOIN etl.oracle_bindings b USING (id)
        JOIN etl.table_state s USING (id) WHERE c.id = %s
    """, (flow.id,))


def _apply(r, flow, *, preview=False):
    return apply_config.apply([flow], dry_run=preview, connect=r.connect, grants=r.grants(flow))


def _denied(r, flow, reason):
    with TestCase().assertRaises(config_db.RolledBack) as denied:
        _apply(r, flow)
    issues = denied.exception.failures[flow.id]
    assert any(issue.reason == reason for issue in issues), issues


def _rebind(r, admin, flow, old, previous_rows, rows):
    # Старая регистрация уже указывает на удалённый объект. Проверяем сохранность
    # даже при прямом вызове и при предварительной сверке из другого сеанса.
    assert old[0] != one(admin, "SELECT %s::regclass::oid", (flow.source,))
    r.load(flow, "fdw_route" if flow.direction == "oracle2pg" else "source_kind")
    report, = _apply(r, flow, preview=True)
    assert "Повторная регистрация пересозданного представления" in report, report
    assert _record(admin, flow) == old and rows() == previous_rows
    r.register(flow, write=True)
    current = _record(admin, flow)
    assert current[1] == dict(old[1], source_oid=current[0]) and current[4:] == old[4:]
    assert current[0] == one(admin, "SELECT %s::regclass::oid", (flow.source,))
    assert rows() == previous_rows
    report, = _apply(r, flow)
    assert "без изменений" in report and _record(admin, flow) == current
    r.load(flow)
    state, count = _record(admin, flow)[4:]
    assert state["last_run_id"] > old[4]["last_run_id"] and count == old[5] + 1


def _export(r, admin):
    flow = replace(VIEW, id="crm__recreated_export", source="crm.snapshot_view")
    query = "SELECT * FROM crm.results"
    grant = f"GRANT SELECT ON crm.snapshot_view TO {r.owner}"
    admin.execute(f"CREATE VIEW crm.snapshot_view AS {query}; {grant}")
    r.register(flow, write=True)
    r.load(flow)
    kind, expected = "VIEW", EXPECTED
    assert _results() == expected
    for index, new_kind in enumerate(("VIEW", "MATERIALIZED VIEW", "MATERIALIZED VIEW", "VIEW")):
        old = _record(admin, flow)
        admin.execute(f"DROP {kind} crm.snapshot_view")
        clause = " WHERE id=32" if index % 2 == 0 else ""
        if index == 0:
            admin.execute(f"CREATE TABLE crm.snapshot_view AS {query}; {grant}")
            _denied(r, flow, "state_change")
            admin.execute("DROP TABLE crm.snapshot_view")
            admin.execute(f"CREATE VIEW crm.snapshot_view AS SELECT id::text AS id,label,updated_at FROM crm.results; {grant}")
            _denied(r, flow, "insert_type")
            admin.execute("DROP VIEW crm.snapshot_view")
        admin.execute(f"CREATE {new_kind} crm.snapshot_view AS {query}{clause}")
        r.register(flow, "view_select", write=True)
        admin.execute(grant)
        if index == 0:
            admin.execute("ALTER VIEW crm.snapshot_view RENAME TO another_snapshot")
            _denied(r, replace(flow, source="crm.another_snapshot"), "state_change")
            admin.execute("ALTER VIEW crm.another_snapshot RENAME TO snapshot_view")
            # Потеря прежнего подтверждения не даёт права связать новый OID с состоянием.
            admin.execute("UPDATE etl.oracle_bindings SET view_source=NULL WHERE id=%s", (flow.id,))
            _denied(r, flow, "state_change")
            admin.execute("UPDATE etl.oracle_bindings SET view_source=%s WHERE id=%s", (old[0], flow.id))
            old = _record(admin, flow)
        if new_kind == "MATERIALIZED VIEW":
            admin.execute("REFRESH MATERIALIZED VIEW crm.snapshot_view WITH NO DATA")
            r.register(flow, "view_unpopulated", write=True)
            admin.execute("REFRESH MATERIALIZED VIEW crm.snapshot_view")
        _rebind(r, admin, flow, old, expected, _results)
        expected = EXPECTED[1:] if clause else EXPECTED
        assert _results() == expected
        kind = new_kind
    print("pg2oracle: VIEW, MATERIALIZED VIEW, оба перехода и отказы по доступу и заполненности")


def _import(r, admin):
    flow = replace(VIEW, id="crm__recreated_import", direction="oracle2pg",
                   source="filter_crm.snapshot_view", target="crm.clients")

    def rows():
        admin.execute("SELECT id,label,updated_at::date::text FROM crm.clients ORDER BY id")
        return admin.fetchall()

    def create(source, predicate):
        with r.lab.cur("owner") as cur:
            cur.execute(f"CREATE VIEW filter_crm.snapshot_view AS SELECT * FROM {source} WHERE {predicate}")

    create("oracle_crm.clients", "id > 0")
    r.register(flow, write=True)
    r.load(flow)
    old, previous = _record(admin, flow), rows()
    assert previous == [(1, "oak", "2026-01-01"), (2, "fir", "2026-01-02")]
    admin.execute("DROP VIEW filter_crm.snapshot_view")
    create("oracle_crm.products", "id > 1")
    _denied(r, flow, "state_binding")
    assert _record(admin, flow) == old and rows() == previous
    admin.execute("DROP VIEW filter_crm.snapshot_view")
    create("oracle_crm.clients", "id > 1")
    _rebind(r, admin, flow, old, previous, rows)
    assert rows() == previous[1:]

    # Отдельный check может отказать после уже подтверждённого COMMIT.
    old = _record(admin, flow)
    admin.execute("DROP VIEW filter_crm.snapshot_view")
    create("oracle_crm.clients", "length(label) > 0")
    _apply(r, flow)
    failures = check_db.check_registered([flow], connect=r.connect, grants=r.grants(flow))
    assert any(issue.stage == "pushdown" for issue in failures[flow.id]), failures
    current = _record(admin, flow)
    assert current[0] != old[0] and current[4:] == old[4:] and rows() == previous[1:]
    print("oracle2pg: старый CALL, повторный apply, новый снимок, смена foreign table и отказ check")


def main():
    """Проверяет переходы после первой загрузки и сравнивает данные обеих СУБД."""
    lab = ProgressLab()
    registration = Registration(lab)
    with lab.cur("admin") as admin:
        _export(registration, admin)
        _import(registration, admin)


if __name__ == "__main__":
    main()
