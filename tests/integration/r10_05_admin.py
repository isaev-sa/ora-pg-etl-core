"""Проба PostgresHook на стенде 04. В stdin только вымышленные фикстуры 02/03."""

import json
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory

from airflow.providers.postgres.hooks.postgres import PostgresHook


def main():
    """Выполняет сверку упакованных модулей через реальные Connections на стенде."""
    data = json.load(sys.stdin)
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        scripts = root / "ora_pg_etl/core/scripts"
        scripts.mkdir(parents=True)
        for file in Path("/opt/airflow/etl/scripts").glob("*.py"):
            shutil.copyfile(file, scripts / file.name)
        sys.path.insert(0, tmp)
        sys.modules["etl"] = None
        from ora_pg_etl.core.scripts.access_policy import load_policy
        from ora_pg_etl.core.scripts.project_config import load_project
        from ora_pg_etl.core.scripts.project_db import run_groups

        path = root / "policy.json"
        path.write_text(data["policy"], encoding="utf-8")
        policy = load_policy(path)
        flows = []
        for project in ("crm", "billing"):
            folder = root / project / "etl/config"
            (folder / "envs").mkdir(parents=True)
            for file in ("integrations.base.yaml", "envs/dev.yaml"):
                (folder / file).write_text(data[project][file], encoding="utf-8")
            flows.extend(load_project(project, "DEV", folder))

        sessions = []

        def connect(conn_id):
            sessions.append(PostgresHook(postgres_conn_id=conn_id).get_conn())
            return sessions[-1]

        for project in ("crm", "billing"):
            groups = run_groups("check", flows, policy, connect, project=project)
            if sys.argv[1] == "admin":
                assert all(g.ok for g in groups)
            else:
                assert all(not g.ok and "pglast" in str(g.messages) for g in groups)
        assert len(sessions) == (6 if sys.argv[1] == "admin" else 0)
        assert all(conn.closed for conn in sessions)
        print("r10_05_admin OK")


if __name__ == "__main__":
    main()
