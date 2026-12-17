"""Проверяет поставку одним запросом через psycopg2 на одноразовом PostgreSQL 17.5."""

from contextlib import closing, contextmanager
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

import psycopg2


SQL = Path(__file__).resolve().parents[2] / "etl/sql"
SCRIPT = (SQL / "install.sql").read_text(encoding="utf-8")
LISTS = dict(read_servers='["read"]', write_servers='["write"]', filter_schemas='[]')


@contextmanager
def _postgres():
    # Контейнер без сети. Сокет доступен только внутри личного временного каталога.
    with TemporaryDirectory() as directory:
        socket = Path(directory) / "socket"
        socket.mkdir()
        socket.chmod(0o777)  # UID postgres в образе отличается от UID теста.
        container = subprocess.check_output([
            "docker", "run", "--rm", "--detach", "--pull=never", "--network", "none",
            "--user", "postgres", "--mount", f"type=bind,source={socket},target=/socket",
            "--mount", f"type=bind,source={SQL},target=/etl,readonly",
            "--entrypoint", "bash", "ora-pg-etl-postgres:17.5", "-ec",
            "initdb -A trust -E UTF8 -D /tmp/db >/dev/null; "
            "exec postgres -D /tmp/db -k /socket -c listen_addresses=''",
        ], text=True).strip()
        try:
            deadline = time.monotonic() + 30
            # PGHOSTADDR и PGSERVICE из окружения не должны направить тест в другую БД.
            environment = {key: val for key, val in os.environ.items() if not key.startswith("PG")}
            while True:
                try:
                    with patch.dict(os.environ, environment, clear=True):
                        conn = psycopg2.connect(host=str(socket), port=5432, user="postgres", dbname="postgres")
                except psycopg2.OperationalError:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.1)
                else:
                    break
            with closing(conn):
                conn.autocommit = True
                with conn.cursor() as cur:
                    yield container, cur
        finally:
            subprocess.run(["docker", "stop", container], check=True, stdout=subprocess.DEVNULL)


def _configured(**changes):
    # Меняем только объявления в начале файла, как при ручной установке.
    script = SCRIPT
    for name, value in (LISTS | changes).items():
        prefix = f"    v_{name} "
        declaration = next(line for line in script.splitlines() if line.startswith(prefix))
        left, _, right = declaration.partition(" := ")
        literal = "NULL" if value is None else "'" + value.replace("'", "''") + "'"
        script = script.replace(declaration, left + " := " + literal + ";" + right.split(";", 1)[1], 1)
    return script


class Install(unittest.TestCase):
    def setUp(self):
        self.container, self.cur = self.enterContext(_postgres())
        self.assertEqual(self.cur.connection.server_version, 170005)

    def rows(self, sql):
        self.cur.execute(sql)
        return self.cur.fetchall()

    def psql(self, **options):
        args = ["docker", "exec", "-e", "PGOPTIONS=-c client_min_messages=warning", self.container,
                "psql", "-Xq", "-h", "/socket",
                "-d", "postgres", "-v", "ON_ERROR_STOP=1", "--single-transaction"]
        for key, value in (LISTS | options).items():
            args.extend(["-v", f"{key}={value}"])
        for name in ("01_schema.sql", "02_load_oracle2pg.sql", "03_load_pg2oracle.sql", "04_retention.sql"):
            args.extend(["-f", f"/etl/{name}"])
        subprocess.run(args, check=True, stderr=subprocess.PIPE, text=True)

    def snapshot(self):
        # Проверяем в том числе OID, права, определения процедур и отсутствие
        # перезаписи неизменённых строк. У последовательности важен и is_called.
        return [self.rows(query) for query in (
            "SELECT oid, nspowner, nspacl FROM pg_namespace WHERE nspname='etl'",
            "SELECT oid, relname, relowner, relacl FROM pg_class WHERE relnamespace='etl'::regnamespace ORDER BY oid",
            "SELECT oid, proowner, proacl, pg_get_functiondef(oid) FROM pg_proc "
            "WHERE pronamespace='etl'::regnamespace ORDER BY oid",
            "SELECT viewname, definition FROM pg_views WHERE schemaname='etl' ORDER BY viewname",
            "SELECT last_value, is_called FROM etl.run_log_run_id_seq",
            "SELECT xmin, * FROM etl.table_config",
            "SELECT xmin, * FROM etl.table_state",
            "SELECT xmin, * FROM etl.row_state",
            "SELECT xmin, * FROM etl.run_log",
            "SELECT xmin, * FROM etl.oracle_bindings",
        )]

    def test_driver_and_psql(self):
        self.cur.execute(_configured())
        self.assertEqual(self.rows("SELECT rolname, rolcanlogin FROM pg_roles "
                                   "WHERE rolname IN ('etl_owner','etl_runner') ORDER BY 1"),
                         [("etl_owner", False), ("etl_runner", False)])
        self.assertEqual(self.rows("""
            SELECT proname FROM pg_proc WHERE pronamespace='etl'::regnamespace
            AND has_function_privilege('etl_runner', oid, 'EXECUTE') ORDER BY 1
        """), [(name,) for name in ("load", "log_load_error", "retention", "retention_batch")])
        self.cur.execute("""
            CREATE EXTENSION oracle_fdw;
            CREATE SERVER "write" FOREIGN DATA WRAPPER oracle_fdw OPTIONS (dbserver 'test');
            CREATE TABLE public.src(id int);
            CREATE FOREIGN TABLE public.dst(id int OPTIONS (key 'true'))
                SERVER "write" OPTIONS (schema 'CRM', table 'DST');
            CREATE ROLE history_reader NOLOGIN;
            GRANT SELECT ON etl.run_log, etl.run_log_run_id_seq TO history_reader;
            INSERT INTO etl.table_config(id, direction, source, target, profile, load_mode,
                                         write_mode, delete_check_mode)
            VALUES ('crm__out', 'pg2oracle', 'public.src', 'public.dst', 'State-replace',
                    'full', 'replace', 'none');
            INSERT INTO etl.oracle_bindings VALUES ('crm__out','public.dst'::regclass,'write','CRM','DST');
            INSERT INTO etl.run_log(id,status) VALUES ('crm__out','ok');
            INSERT INTO etl.table_state VALUES ('crm__out','2025-01-01',7,1,now());
            INSERT INTO etl.row_state VALUES ('crm__history','test',1,2);
        """)
        policy = "SELECT xmin, * FROM etl.oracle_policy"
        original, lists = self.snapshot(), self.rows(policy)
        self.assertEqual(self.rows("SELECT project_mode, read_servers, write_servers, filter_schemas "
                                   "FROM etl.oracle_policy"), [(True, ["read"], ["write"], [])])
        for run in (lambda: self.cur.execute(_configured()), self.psql, lambda: self.cur.execute(_configured())):
            run()
            self.assertEqual(self.snapshot(), original)
            self.assertEqual(self.rows(policy), lists)

        for key in LISTS:
            with self.subTest(key=key), self.assertRaisesRegex(psycopg2.Error, "Списки FDW"):
                self.cur.execute(_configured(**{key: '["new"]'}))
            with self.subTest(missing=key), self.assertRaisesRegex(psycopg2.Error, "Заполните"):
                self.cur.execute(_configured(**{key: None}, allow_policy_change="true"))
            self.assertEqual(self.rows(policy), lists)
        with self.assertRaisesRegex(psycopg2.Error, "другому владельцу"):
            self.cur.execute(_configured(etl_owner="other_owner"))
        self.assertEqual(self.rows("SELECT to_regrole('other_owner')"), [(None,)])
        self.cur.execute(_configured(read_servers='["write"]', allow_policy_change="true"))
        self.assertEqual(self.rows("SELECT read_servers, write_servers FROM etl.oracle_policy"),
                         [(["write"], ["write"])])
        self.assertEqual(self.snapshot(), original)

    def test_runner_grants(self):
        # Реальные выдачи фиксируем до установки. Откат тестовых GRANT до init
        # скрывает сохранение ACL при CREATE OR REPLACE (CR-017).
        roles = dict(etl_owner="Owner 1", etl_runner='Runner "2"')
        script = _configured(**roles)
        self.cur.execute(script)
        self.cur.execute("""
            CREATE ROLE extra_access NOLOGIN;
            CREATE ROLE history_reader NOLOGIN;
            GRANT SELECT ON etl.run_log TO history_reader;
            INSERT INTO etl.run_log(id, status) VALUES ('crm__test', 'ok');
            INSERT INTO etl.table_state(id, last_run_id) VALUES ('crm__test', 1);
        """)
        check = """
            SELECT has_function_privilege('Runner "2"', oid, 'EXECUTE')
            FROM pg_proc WHERE oid = 'etl.validate_relations(etl.table_config)'::regprocedure
        """
        grant = 'GRANT EXECUTE ON FUNCTION etl.validate_relations(etl.table_config) TO "Runner ""2"""'
        for method in ("psql", "driver"):
            def install():
                if method == "psql":
                    self.psql(**roles)
                else:
                    self.cur.execute(script)

            with self.subTest(method=method, access="direct"):
                before = self.snapshot()
                self.cur.execute(grant)
                self.assertEqual(self.rows(check), [(True,)])
                install()
                self.assertEqual(self.rows(check), [(False,)])
                self.assertEqual(self.snapshot(), before)
                install()
                self.assertEqual(self.snapshot(), before)
                self.assertEqual(self.rows(check), [(False,)])
                self.assertEqual(self.rows("SELECT has_table_privilege('history_reader', "
                                           "'etl.run_log', 'SELECT')"), [(True,)])
            with self.subTest(method=method, access="inherited"):
                self.cur.execute('''
                    GRANT EXECUTE ON FUNCTION etl.validate_relations(etl.table_config) TO extra_access;
                    GRANT extra_access TO "Runner ""2""" WITH INHERIT TRUE;
                    UPDATE etl.oracle_policy SET project_mode=false;
                ''')
                self.assertEqual(self.rows(check), [(True,)])
                before = self.snapshot()
                for _ in range(2):
                    with self.assertRaises((psycopg2.Error, subprocess.CalledProcessError)) as caught:
                        install()
                    error = caught.exception
                    message = error.stderr if isinstance(error, subprocess.CalledProcessError) else str(error)
                    self.assertIn("EXECUTE на etl.validate_relations", message)
                    self.assertEqual(self.snapshot(), before)
                    self.assertEqual(self.rows("SELECT project_mode FROM etl.oracle_policy"), [(False,)])
                    self.assertEqual(self.rows(check), [(True,)])
                self.cur.execute('REVOKE extra_access FROM "Runner ""2"""')
                install()
                self.assertEqual(self.rows(check), [(False,)])
                self.assertEqual(self.rows("SELECT has_function_privilege('extra_access', "
                                           "'etl.validate_relations(etl.table_config)', 'EXECUTE')"), [(True,)])

    def test_parameters_and_transaction(self):
        with self.assertRaisesRegex(psycopg2.Error, "Заполните"):
            self.cur.execute(SCRIPT)
        for role in ("etl_owner", None, "  ", "я" * 32):
            with self.subTest(role=role), self.assertRaises(psycopg2.Error):
                self.cur.execute(_configured(etl_runner=role))
        for value in (None, "null", "{}", "[null]", '[""]', '["a","a"]'):
            with self.subTest(value=value), self.assertRaises(psycopg2.Error):
                self.cur.execute(_configured(read_servers=value))
            self.assertEqual(self.rows("SELECT to_regnamespace('etl'), to_regrole('etl_owner')"),
                             [(None, None)])
        self.cur.execute('CREATE ROLE "Owner 1" NOLOGIN')
        self.cur.execute('CREATE ROLE "Runner ""2""" NOLOGIN')
        configured = _configured(etl_owner="Owner 1", etl_runner='Runner "2"', write_servers="[]")
        self.cur.execute("BEGIN")
        session = "SELECT current_user, current_setting('role'), current_setting('search_path')"
        before = self.rows(session)
        self.cur.execute(configured)
        self.assertEqual(self.rows(session), before)
        self.assertEqual(self.rows("""
            SELECT pg_get_userbyid(proowner), has_function_privilege('Runner "2"', oid, 'EXECUTE')
            FROM pg_proc WHERE oid='etl.load(text,text,text,text)'::regprocedure
        """), [("Owner 1", True)])
        self.cur.execute("ROLLBACK")
        self.assertEqual(self.rows("SELECT to_regnamespace('etl')"), [(None,)])

        # После COMMIT не должны остаться сеансовые настройки из установщика.
        self.cur.execute("""
            CREATE ROLE deploy_admin NOLOGIN;
            GRANT CREATE ON DATABASE postgres TO deploy_admin;
            GRANT "Owner 1" TO deploy_admin WITH SET TRUE, INHERIT FALSE;
            SET ROLE deploy_admin;
            SET search_path = public, pg_catalog;
        """)
        before = self.rows(session)
        self.cur.execute("BEGIN")
        self.cur.execute(configured)
        self.assertEqual(self.rows(session), before)
        self.cur.execute("COMMIT")
        self.assertEqual(self.rows(session), before)

    def test_failed_upgrade(self):
        self.psql()
        self.cur.execute("""
            ALTER TABLE etl.oracle_policy ADD CONSTRAINT distinct_fdw_servers
                CHECK (NOT read_servers && write_servers);
            ALTER TYPE etl.load_result ADD ATTRIBUTE extra text;
        """)
        # Несовместимый тип обнаруживается после снятия ограничения и смены политики.
        before = self.snapshot()
        policy = "SELECT xmin, * FROM etl.oracle_policy"
        lists = self.rows(policy)
        with self.assertRaisesRegex(psycopg2.Error, "Несовместимая структура"):
            self.cur.execute(_configured(read_servers='["write"]', allow_policy_change="true"))
        self.assertEqual(self.snapshot(), before)
        self.assertEqual(self.rows(policy), lists)
        self.assertEqual(self.rows("SELECT conname FROM pg_constraint "
                                   "WHERE conrelid='etl.oracle_policy'::regclass AND conname='distinct_fdw_servers'"),
                         [("distinct_fdw_servers",)])
        self.cur.execute("ALTER TYPE etl.load_result DROP ATTRIBUTE extra")
        self.cur.execute(_configured(read_servers='["write"]', allow_policy_change="true"))
        self.assertEqual(self.rows("SELECT read_servers, write_servers FROM etl.oracle_policy"),
                         [(["write"], ["write"])])


if __name__ == "__main__":
    unittest.main()
