"""Данные каталога одноразовых CRM и Billing для тестов без PostgreSQL."""


def demo_route(flow):
    """Возвращает вымышленные OID и действительные имена маршрута демопотока."""
    table = flow.table
    read = table.direction == "oracle2pg"
    source, target = table.source.split("."), table.target.split(".")
    local = list(source if read else target)
    local[0] = local[0].replace("filter_", "oracle_")
    return dict(source_oid=10, target_oid=20, source=source, target=target,
                oid=10 if read else 20, relation=local, server_oid=30,
                server=flow.project + ("_read" if read else "_write"),
                schema="R10_" + flow.project.upper(), table=local[1].upper(),
                system="xe_" + flow.env.lower(), pdb="XEPDB1", endpoint="e" * 64)
