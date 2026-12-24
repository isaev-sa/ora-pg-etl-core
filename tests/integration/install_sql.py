"""Проверяет поставку одним запросом через psycopg2 на одноразовом PostgreSQL 17.5."""

from contextlib import closing, contextmanager
from hashlib import sha256
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

import psycopg2


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from tools import build_install_sql as installer

SQL = ROOT / "etl/sql"
SCRIPT = (SQL / "install.sql").read_text(encoding="utf-8")
RELEASE, REVISION = installer.target((SQL / "01_schema.sql").read_text(encoding="utf-8"))
NEXT_MAJOR = int(RELEASE.split(".")[0]) + 1
VERSION = "SELECT release_version, schema_revision FROM etl.core_version"
ROLES = "SELECT role_mode, owner_role, runner_role FROM etl.core_version"
SPLIT = [("split", "etl_owner", "etl_runner")]
SINGLE = dict(single_user_mode="true", etl_owner="airflow_fdw", etl_runner="airflow_fdw")
MONITORING = {"load_activity", "load_activity_pkey", "active_loads", "load_progress", "load_step_history"}
STEP_OVERLOADS = {
    "append_events", "append_history_diff", "append_history_generation", "begin_load", "finish_load",
    "prepare_upsert", "replace_snapshot", "stage_checked_delta", "stage_history", "stage_snapshot",
    "stage_source", "upsert_oracle", "upsert_pg",
}
R11 = "6b2241b2d5a5f1ad37bba2db12a46c96737eea75"
LISTS = dict(read_servers='["read"]', write_servers='["write"]', filter_schemas='[]')


@contextmanager
def _postgres(sql_directory):
    # Контейнер без сети. Сокет доступен только внутри личного временного каталога.
    with TemporaryDirectory() as directory:
        socket = Path(directory) / "socket"
        socket.mkdir()
        socket.chmod(0o777)  # UID postgres в образе отличается от UID теста.
        container = subprocess.check_output([
            "docker", "run", "--rm", "--detach", "--pull=never", "--network", "none",
            "--user", "postgres", "--mount", f"type=bind,source={socket},target=/socket",
            "--mount", f"type=bind,source={sql_directory},target=/etl,readonly",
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


def _configured(script=SCRIPT, **changes):
    # Меняем только объявления в начале файла, как при ручной установке.
    for name, value in (LISTS | changes).items():
        prefix = f"    v_{name} "
        declaration = next(line for line in script.splitlines() if line.startswith(prefix))
        left, _, right = declaration.partition(" := ")
        literal = "NULL" if value is None else "'" + value.replace("'", "''") + "'"
        script = script.replace(declaration, left + " := " + literal + ";" + right.split(";", 1)[1], 1)
    return script


def _added_signatures(previous, revision):
    """Выводит ожидаемые перегрузки из входных типов прежних процедур, независимо от нового SQL."""
    expected = {
        ("f", "lock_local_view", "oid"),
        ("f", "safe_view_expression", "oid"),
        ("f", "validate_local_view", "text, oid"),
        ("f", "load_step_codes", ""),
        ("f", "sample_loads", ""),
        ("p", "load_step", "jsonb, text, text, boolean, timestamp with time zone"),
    }
    if revision < 2:
        # При переходе с Р11, 0.1.0 и 0.2.0 впервые появляется и исходная stage_checked_delta.
        expected.update({
            ("f", "check_oracle_key_plan", "text, integer"),
            ("f", "oracle_key_batches", "text, text, text, text[]"),
            ("f", "validate_delete_check", "etl.table_config"),
            ("p", "delete_missing", "etl.table_config, bigint, text, text, text, text"),
            ("p", "stage_checked_delta", "etl.table_config, bigint, text, text, text, text"),
            ("p", "stage_delete_candidates", "etl.table_config, bigint, timestamp with time zone"),
        })
    for kind, name, args in previous | expected:
        if kind == "p" and name in STEP_OVERLOADS:
            expected.add((kind, name, f"jsonb, text, {args}"))
    return expected


class Install(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(TemporaryDirectory())) / "sql"
        shutil.copytree(SQL, self.directory)
        self.container, self.cur = self.enterContext(_postgres(self.directory))
        self.assertEqual(self.cur.connection.server_version, 170005)

    def rows(self, sql):
        self.cur.execute(sql)
        return self.cur.fetchall()

    def login(self, user):
        # Настоящий вход нужен для проверок session_user без привилегий postgres.
        environment = {key: val for key, val in os.environ.items() if not key.startswith("PG")}
        with patch.dict(os.environ, environment, clear=True):
            conn = self.enterContext(closing(psycopg2.connect(
                host=self.cur.connection.info.host, port=5432, user=user, dbname="postgres",
            )))
        conn.autocommit = True
        return self.enterContext(conn.cursor())

    def psql(self, *, user="postgres", quoted=False, before=None, after=None, **options):
        settings = "PGOPTIONS=-c client_min_messages=warning" + (" -c quote_all_identifiers=on" if quoted else "")
        args = ["docker", "exec", "-e", settings, self.container,
                "psql", "-Xq", "-h", "/socket",
                "-U", user, "-d", "postgres", "-v", "ON_ERROR_STOP=1", "--single-transaction"]
        for key, value in (LISTS | options).items():
            args.extend(["-v", f"{key}={value}"])
        if before:
            args.extend(["-c", before])
        for name in installer.SOURCES:
            args.extend(["-f", f"/etl/{name}"])
        if after:
            args.extend(["-c", after])
        subprocess.run(args, check=True, stderr=subprocess.PIPE, text=True, timeout=30)

    def snapshot(self, *, versioned=True, definitions=True):
        # Проверяем в том числе OID, права, определения процедур и отсутствие
        # перезаписи неизменённых строк. У последовательности важен и is_called.
        queries = (
            "SELECT oid, nspowner, nspacl FROM pg_namespace WHERE nspname='etl'",
            "SELECT oid, relname, relowner, relacl FROM pg_class WHERE relnamespace='etl'::regnamespace ORDER BY oid",
            "SELECT oid, proowner, proacl, prokind, proname, oidvectortypes(proargtypes) "
            "FROM pg_proc WHERE pronamespace='etl'::regnamespace ORDER BY oid",
            "SELECT last_value, is_called FROM etl.run_log_run_id_seq",
            "SELECT xmin, * FROM etl.table_config",
            "SELECT xmin, * FROM etl.table_state",
            "SELECT xmin, * FROM etl.row_state",
            "SELECT xmin, * FROM etl.run_log",
            "SELECT xmin, * FROM etl.oracle_bindings",
        )
        if definitions:
            queries += (
                "SELECT oid, pg_get_functiondef(oid) FROM pg_proc WHERE pronamespace='etl'::regnamespace ORDER BY oid",
                "SELECT viewname, definition FROM pg_views WHERE schemaname='etl' ORDER BY viewname",
            )
        if versioned:
            queries += (
                "SELECT xmin, * FROM etl.core_version",
                "SELECT xmin, * FROM etl.schema_migrations ORDER BY revision",
                "SELECT oid, typowner, typacl FROM pg_type WHERE typnamespace='etl'::regnamespace ORDER BY oid",
                "SELECT attrelid, attnum, attacl FROM pg_attribute JOIN pg_class ON oid=attrelid "
                "WHERE relnamespace='etl'::regnamespace AND attacl IS NOT NULL ORDER BY 1,2",
            )
        return [self.rows(query) for query in queries]

    def check_access(self, role, *, owner=False, runner=False):
        """Сверяет схемные и объектные права, в том числе на колонки и типы массивов."""
        self.cur.execute("""
            SELECT has_schema_privilege(%(role)s, 'etl', 'USAGE'),
                   has_schema_privilege(%(role)s, 'etl', 'CREATE'),
                   has_schema_privilege(%(role)s, 'etl', 'USAGE WITH GRANT OPTION')
        """, {"role": role})
        self.assertEqual(self.cur.fetchone(), (runner or owner, owner, owner))
        for query in (
            """SELECT relname FROM pg_class, unnest(ARRAY['INSERT','UPDATE','SELECT','REFERENCES']) AS x(perm)
               WHERE relnamespace='etl'::regnamespace AND relkind IN ('r','v')
               AND has_any_column_privilege(%(role)s, oid, perm) <> %(owner)s""",
            """SELECT relname FROM pg_class, unnest(ARRAY['DELETE','TRIGGER','MAINTAIN','TRUNCATE']) AS x(perm)
               WHERE relnamespace='etl'::regnamespace AND relkind IN ('r','v')
               AND has_table_privilege(%(role)s, oid, perm) <> %(owner)s""",
            """SELECT perm FROM unnest(ARRAY['SELECT','UPDATE','USAGE']) AS x(perm)
               WHERE has_sequence_privilege(%(role)s, 'etl.run_log_run_id_seq', perm) <> %(owner)s""",
            """SELECT typname FROM pg_type WHERE typnamespace='etl'::regnamespace
               AND has_type_privilege(%(role)s, oid, 'USAGE') <> %(owner)s""",
            """SELECT oid::regprocedure FROM pg_proc WHERE pronamespace='etl'::regnamespace AND (
                   has_function_privilege(%(role)s, oid, 'EXECUTE WITH GRANT OPTION') <> %(owner)s
                   OR has_function_privilege(%(role)s, oid, 'EXECUTE') <> (%(owner)s OR (%(runner)s AND oid IN (
                       'etl.load(text,text,text,text)'::regprocedure, 'etl.retention(text)'::regprocedure,
                       'etl.retention_batch(text,timestamptz,text)'::regprocedure,
                       'etl.log_load_error(text,timestamptz,text,text,text,text)'::regprocedure
                   )))
               )""",
        ):
            self.cur.execute(query, {"role": role, "owner": owner, "runner": runner})
            self.assertEqual(self.cur.fetchall(), [], role)

    def test_driver_and_psql(self):
        self.cur.execute("SET quote_all_identifiers = on")
        self.cur.execute(_configured())
        self.assertEqual(self.rows("SHOW quote_all_identifiers"), [("on",)])
        self.assertEqual(self.rows(VERSION), [(RELEASE, REVISION)])
        self.assertEqual(self.rows(ROLES), SPLIT)
        self.check_access("etl_owner", owner=True)
        self.check_access("etl_runner", runner=True)
        self.check_access("public")
        files = sorted((SQL / "migrations").glob("*.sql"))
        bodies = (file.read_bytes().split(b"$migration$")[1].replace(b"\r\n", b"\n") for file in files)
        self.assertEqual(self.rows("SELECT revision, release_version, checksum FROM etl.schema_migrations ORDER BY 1"),
                         [(i, RELEASE, sha256(body).hexdigest()) for i, body in enumerate(bodies, 1)])
        self.assertEqual(self.rows("""
            SELECT relname FROM pg_class WHERE relnamespace='etl'::regnamespace
            AND relname IN ('core_version','schema_migrations') AND
                (has_table_privilege('etl_runner',oid,'SELECT,INSERT,UPDATE,DELETE')
                 OR has_table_privilege('public',oid,'SELECT,INSERT,UPDATE,DELETE'))
        """), [])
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
        for run in (lambda: self.cur.execute(_configured()), lambda: self.psql(quoted=True), self.psql):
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
            GRANT EXECUTE ON PROCEDURE etl.retention(text) TO history_reader;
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

    def test_direct_and_inherited_access(self):
        self.psql()
        self.cur.execute("""
            GRANT ALL ON SCHEMA etl TO etl_runner, PUBLIC;
            GRANT USAGE ON SCHEMA etl TO etl_runner WITH GRANT OPTION;
            GRANT SELECT(id) ON etl.table_config TO etl_runner, PUBLIC;
            GRANT SELECT ON etl.load_activity, etl.active_loads, etl.load_progress, etl.load_step_history
                TO etl_runner, PUBLIC;
            GRANT SELECT(steps) ON etl.run_log TO etl_runner, PUBLIC;
            GRANT ALL ON etl.run_log, etl.run_log_run_id_seq TO etl_runner, PUBLIC;
            GRANT USAGE ON TYPE etl.load_result, etl.table_config TO etl_runner, PUBLIC;
            GRANT EXECUTE ON ALL ROUTINES IN SCHEMA etl TO etl_runner, PUBLIC;
            GRANT EXECUTE ON PROCEDURE etl.retention(text) TO etl_runner WITH GRANT OPTION;
        """)
        self.cur.execute(_configured())
        self.check_access("public")
        self.check_access("etl_runner", runner=True)
        self.cur.execute("""
            CREATE ROLE delegated;
            CREATE ROLE indirect;
            GRANT delegated TO etl_runner WITH INHERIT FALSE, SET TRUE;
            GRANT indirect TO delegated WITH INHERIT TRUE, SET FALSE;
        """)
        self.psql()
        before = self.snapshot()
        for grant, error in (
            ("GRANT CREATE ON SCHEMA etl TO indirect", "права на схему"),
            ("GRANT SELECT(id) ON etl.table_config TO indirect", "доступ к etl.table_config"),
            ("GRANT SELECT(steps) ON etl.run_log TO indirect", "доступ к etl.run_log"),
            ("GRANT SELECT ON etl.core_version TO indirect", "доступ к таблицам версий"),
            ("GRANT MAINTAIN ON etl.run_log TO indirect", "доступ к etl.run_log"),
            ("GRANT USAGE ON etl.run_log_run_id_seq TO indirect", "последовательности"),
            ("GRANT USAGE ON TYPE etl.table_config TO indirect", "типу"),
            ("GRANT EXECUTE ON FUNCTION etl.oracle_key(text[]) TO indirect", "EXECUTE на etl.oracle_key"),
            ("GRANT EXECUTE ON PROCEDURE etl.retention(text) TO indirect WITH GRANT OPTION", "EXECUTE на etl.retention"),
            ("GRANT etl_owner TO indirect WITH INHERIT TRUE, SET FALSE", "роль владельца"),
            ("GRANT etl_owner TO etl_runner WITH ADMIN TRUE, SET FALSE, INHERIT FALSE", "роль владельца"),
            ("GRANT pg_read_all_data TO indirect", "привилегированная роль"),
            ("GRANT pg_execute_server_program TO indirect", "привилегированная роль"),
        ):
            with self.subTest(grant=grant):
                self.cur.execute("BEGIN")
                self.cur.execute(grant)
                with self.assertRaisesRegex(psycopg2.Error, error):
                    self.cur.execute(_configured())
                self.cur.execute("ROLLBACK")
                self.assertEqual(self.snapshot(), before)

    def test_monitoring_privileges(self):
        """Чужое право из настроек владельца не должно незаметно открыть мониторинг при обновлении."""
        old = subprocess.check_output(["git", "show", "v0.5.1:etl/sql/install.sql"], cwd=ROOT, text=True)
        self.cur.execute(_configured(old))
        self.cur.execute("""
            CREATE ROLE reader;
            GRANT USAGE ON SCHEMA etl TO reader;
            GRANT SELECT(id) ON etl.run_log TO reader;
            INSERT INTO etl.run_log(id, status) VALUES ('crm__old','ok');
        """)
        before = self.snapshot()
        for access in ("SELECT ON TABLES", "EXECUTE ON FUNCTIONS"):
            with self.subTest(access=access):
                setting = "ALTER DEFAULT PRIVILEGES FOR ROLE etl_owner IN SCHEMA etl"
                self.cur.execute(f"{setting} GRANT {access} TO reader")
                with self.assertRaisesRegex(psycopg2.Error, "мониторинга"):
                    self.cur.execute(_configured())
                self.assertEqual(self.snapshot(), before)
                with self.assertRaises(subprocess.CalledProcessError) as caught:
                    self.psql()
                self.assertIn("мониторинга", caught.exception.stderr)
                self.assertEqual(self.snapshot(), before)
                self.cur.execute(f"{setting} REVOKE {access} FROM reader")
        self.psql()
        self.assertEqual(self.rows("""
            SELECT has_column_privilege('reader','etl.run_log','id','SELECT'),
                   has_column_privilege('reader','etl.run_log','steps','SELECT'),
                   has_table_privilege('reader','etl.load_step_history','SELECT'),
                   has_function_privilege('reader','etl.sample_loads()','EXECUTE')
        """), [(True, False, False, False)])

    def test_inherited_admin_option(self):
        self.psql()
        self.cur.execute("""
            CREATE ROLE delegated;
            GRANT delegated TO etl_runner WITH INHERIT TRUE, SET FALSE;
            GRANT etl_owner TO delegated WITH ADMIN TRUE, SET FALSE, INHERIT FALSE;
            GRANT CREATE ON SCHEMA etl TO etl_runner;
            UPDATE etl.oracle_policy SET project_mode=false;
        """)
        self.assertEqual(self.rows("""
            SELECT pg_has_role('etl_runner','etl_owner','USAGE'),
                   pg_has_role('etl_runner','etl_owner','SET'),
                   pg_has_role('etl_runner','etl_owner','MEMBER WITH ADMIN OPTION')
        """), [(False, False, True)])
        before = self.snapshot()
        policy = "SELECT xmin, * FROM etl.oracle_policy"
        lists = self.rows(policy)
        for method in ("driver", "psql"):
            with self.subTest(method=method):
                if method == "driver":
                    with self.assertRaisesRegex(psycopg2.Error, "роль владельца"):
                        self.cur.execute(_configured())
                else:
                    with self.assertRaises(subprocess.CalledProcessError) as caught:
                        self.psql()
                    self.assertIn("роль владельца", caught.exception.stderr)
                self.assertEqual(self.snapshot(), before)
                self.assertEqual(self.rows(policy), lists)

    def test_parameters_and_transaction(self):
        with self.assertRaisesRegex(psycopg2.Error, "Заполните"):
            self.cur.execute(SCRIPT)
        for role in ("etl_owner", None, "  ", "я" * 32):
            with self.subTest(role=role), self.assertRaises(psycopg2.Error):
                self.cur.execute(_configured(etl_runner=role))
        for option in ("single_user_mode", "allow_role_change"):
            with self.subTest(option=option), self.assertRaisesRegex(psycopg2.Error, "true или false"):
                self.cur.execute(_configured(**{option: None}))
            with self.subTest(option=option), self.assertRaises(subprocess.CalledProcessError) as caught:
                self.psql(**{option: "invalid"})
            self.assertIn("boolean", caught.exception.stderr)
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

    def test_split_deployer(self):
        # Логин не наследует права владельца, TEMPORARY есть только у NOLOGIN.
        self.cur.execute("""
            CREATE ROLE deploy LOGIN;
            REVOKE ALL ON DATABASE postgres FROM PUBLIC;
            GRANT CONNECT ON DATABASE postgres TO deploy;
        """)
        deploy = self.login("deploy")
        for sql, message in (
            ("REVOKE CONNECT ON DATABASE postgres FROM deploy", "CONNECT"),
            ("GRANT CONNECT ON DATABASE postgres TO deploy", "CREATEROLE"),
            ("CREATE ROLE etl_owner; CREATE ROLE etl_runner", "SET ROLE"),
            ("GRANT etl_owner TO deploy WITH SET TRUE, INHERIT FALSE", "TEMPORARY"),
            ("GRANT TEMPORARY ON DATABASE postgres TO etl_owner", "CREATE на БД"),
        ):
            self.cur.execute(sql)
            with self.subTest(sql=sql), self.assertRaisesRegex(psycopg2.Error, message):
                deploy.execute(_configured())
            self.assertEqual(self.rows("SELECT to_regnamespace('etl')"), [(None,)])

        self.cur.execute("GRANT CREATE ON DATABASE postgres TO etl_owner")
        deploy.execute(_configured())
        self.assertEqual(self.rows(ROLES), SPLIT)
        self.cur.execute("REVOKE CREATE ON DATABASE postgres FROM etl_owner")
        before = self.snapshot()
        self.cur.execute("""
            CREATE ROLE deploy_context;
            GRANT deploy_context TO deploy WITH SET TRUE;
            CREATE DOMAIN public.text AS pg_catalog.text CHECK (false);
            CREATE DOMAIN public.jsonb AS pg_catalog.jsonb CHECK (false);
        """)
        self.psql(user="deploy", quoted=True, before="""
            SET LOCAL ROLE deploy_context;
            SET LOCAL search_path = public, pg_catalog;
        """, after="""
            DO $$ BEGIN
                IF current_user <> 'deploy_context' OR current_setting('role') <> 'deploy_context'
                   OR current_setting('search_path') <> '"public", "pg_catalog"'
                   OR current_setting('quote_all_identifiers') <> 'on' THEN
                    RAISE EXCEPTION 'Установщик изменил настройки сеанса';
                END IF;
            END $$;
        """)
        deploy.execute("SET search_path = public, pg_catalog")
        deploy.execute(_configured())
        deploy.execute("SELECT current_user, current_setting('role'), current_setting('search_path')")
        self.assertEqual(deploy.fetchone(), ("deploy", "none", "public, pg_catalog"))
        self.assertEqual(self.snapshot(), before)

    def test_split_prepared_schema(self):
        self.cur.execute("""
            CREATE ROLE etl_owner LOGIN;
            CREATE ROLE etl_runner;
            CREATE SCHEMA etl AUTHORIZATION etl_owner;
            REVOKE CREATE ON SCHEMA etl FROM etl_owner;
        """)
        with self.assertRaises(subprocess.CalledProcessError) as caught:
            self.psql(user="etl_owner")
        self.assertIn("USAGE и CREATE", caught.exception.stderr)
        self.cur.execute("GRANT CREATE ON SCHEMA etl TO PUBLIC")
        self.psql(user="etl_owner")
        self.check_access("etl_owner", owner=True)
        self.check_access("public")
        before = self.snapshot()
        self.login("etl_owner").execute(_configured())
        self.psql(user="etl_owner")
        self.assertEqual(self.rows(ROLES), SPLIT)
        self.assertEqual(self.snapshot(), before)

    def test_single_preflight(self):
        self.cur.execute("""
            CREATE ROLE airflow_fdw LOGIN;
            REVOKE TEMPORARY ON DATABASE postgres FROM PUBLIC;
        """)
        login = self.login("airflow_fdw")
        with self.assertRaisesRegex(psycopg2.Error, "session_user, current_user"):
            login.execute(_configured(**(SINGLE | {"etl_runner": "other"})))
        self.cur.execute("SET ROLE airflow_fdw")
        with self.assertRaisesRegex(psycopg2.Error, "session_user, current_user"):
            self.cur.execute(_configured(**SINGLE))
        self.cur.execute("RESET ROLE")
        with self.assertRaisesRegex(psycopg2.Error, "TEMPORARY"):
            login.execute(_configured(**SINGLE))
        self.cur.execute("GRANT TEMPORARY ON DATABASE postgres TO airflow_fdw")
        with self.assertRaises(subprocess.CalledProcessError) as caught:
            self.psql(user="airflow_fdw", **SINGLE)
        self.assertIn("CREATE на БД", caught.exception.stderr)
        self.assertEqual(self.rows("SELECT to_regnamespace('etl'), to_regrole('other')"), [(None, None)])
        self.cur.execute("CREATE SCHEMA etl")
        with self.assertRaisesRegex(psycopg2.Error, "другому владельцу"):
            login.execute(_configured(**SINGLE))

    def test_single_driver(self):
        self.single(prepared=False)

    def test_single_psql(self):
        self.single(prepared=True)

    def single(self, *, prepared):
        self.cur.execute("""
            CREATE ROLE airflow_fdw LOGIN NOSUPERUSER NOCREATEROLE;
            CREATE SCHEMA existing AUTHORIZATION airflow_fdw;
            ALTER DEFAULT PRIVILEGES FOR ROLE airflow_fdw GRANT ALL ON TABLES TO PUBLIC;
            ALTER DEFAULT PRIVILEGES FOR ROLE airflow_fdw GRANT ALL ON SEQUENCES TO PUBLIC;
            CREATE FUNCTION public.check_role() RETURNS event_trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF current_user = 'airflow_fdw' AND current_setting('role') <> 'none' THEN
                    RAISE EXCEPTION 'Установка в single выполнила SET ROLE';
                END IF;
            END $$;
            CREATE EVENT TRIGGER check_role ON ddl_command_start EXECUTE FUNCTION public.check_role();
        """)
        login = self.login("airflow_fdw")
        defaults = "SELECT oid, xmin, * FROM pg_default_acl ORDER BY oid"
        initial = self.rows(defaults)
        if prepared:
            self.cur.execute("""
                CREATE SCHEMA etl AUTHORIZATION airflow_fdw;
                REVOKE USAGE, CREATE ON SCHEMA etl FROM airflow_fdw;
                GRANT USAGE, CREATE ON SCHEMA etl TO PUBLIC;
                CREATE ROLE version_writer;
                ALTER DEFAULT PRIVILEGES FOR ROLE airflow_fdw IN SCHEMA etl GRANT UPDATE ON TABLES TO version_writer;
            """)
            with self.assertRaisesRegex(psycopg2.Error, "доступ к таблицам версий"):
                login.execute(_configured(**SINGLE))
            self.assertEqual(self.rows("SELECT to_regclass('etl.core_version')"), [(None,)])
            self.cur.execute("""
                ALTER DEFAULT PRIVILEGES FOR ROLE airflow_fdw IN SCHEMA etl REVOKE UPDATE ON TABLES FROM version_writer;
            """)
            self.psql(user="airflow_fdw", quoted=True, **SINGLE)
        else:
            self.cur.execute("GRANT CREATE ON DATABASE postgres TO airflow_fdw")
            login.execute(_configured(**SINGLE))
            self.cur.execute("REVOKE CREATE ON DATABASE postgres FROM airflow_fdw")
        self.assertEqual(self.rows(VERSION), [(RELEASE, REVISION)])
        self.assertEqual(self.rows(ROLES), [("single", "airflow_fdw", "airflow_fdw")])
        self.assertEqual(self.rows("SELECT to_regrole('etl_owner'), to_regrole('etl_runner')"), [(None, None)])
        self.assertEqual(self.rows("""
            SELECT proname FROM pg_proc WHERE pronamespace='etl'::regnamespace AND (
                proowner <> 'airflow_fdw'::regrole
                OR prosecdef <> (proname IN ('load','retention_batch','log_load_error'))
                OR (proname <> 'retention' AND NOT coalesce('search_path=pg_catalog, pg_temp'=ANY(proconfig), false))
            )
        """), [])
        self.check_access("airflow_fdw", owner=True)
        self.check_access("public")
        login.execute("""
            CALL etl.log_load_error('crm__demo', clock_timestamp(), 'error', 'test');
            CREATE FUNCTION existing.example() RETURNS int LANGUAGE sql AS 'SELECT 1';
            CREATE TABLE existing.src(id int);
        """)
        self.assertEqual(self.rows("SELECT run_id, id, status FROM etl.run_log"), [(1, "crm__demo", "error")])
        before = self.snapshot()
        for run in (lambda: login.execute(_configured(**SINGLE)), lambda: self.psql(user="airflow_fdw", **SINGLE)):
            run()
            self.assertEqual(self.snapshot(), before)
            self.assertEqual(self.rows(defaults), initial)
            self.assertEqual(self.rows("""
                SELECT has_function_privilege('public','existing.example()','EXECUTE'),
                       has_table_privilege('public','existing.src','INSERT')
            """), [(True, True)])
        with self.assertRaisesRegex(psycopg2.Error, "Списки FDW"):
            login.execute(_configured(**SINGLE, read_servers="[]", allow_role_change="true"))
        self.assertEqual(self.snapshot(), before)

    def install_r11(self):
        old = subprocess.check_output(["git", "show", f"{R11}:etl/sql/install.sql"], cwd=ROOT, text=True)
        self.cur.execute(_configured(old))
        self.cur.execute("""
            INSERT INTO etl.run_log(id, status) VALUES ('crm__old','ok');
            INSERT INTO etl.table_state(id, last_run_id) VALUES ('crm__old',1);
            INSERT INTO etl.row_state VALUES ('crm__history','test',1,2);
        """)

    def prepare_transfer(self):
        """Обновляет заполненную 0.3.0 с двумя FDW и явными выдачами обоим владельцам."""
        old = subprocess.check_output(["git", "show", "v0.3.0:etl/sql/install.sql"], cwd=ROOT, text=True)
        self.cur.execute(_configured(old))
        self.cur.execute("""
            CREATE ROLE airflow_fdw LOGIN;
            CREATE ROLE etl_admin LOGIN;
            CREATE ROLE reader;
            GRANT etl_owner TO etl_admin WITH INHERIT FALSE, SET TRUE;
            GRANT CREATE ON DATABASE postgres TO etl_owner, airflow_fdw;
            CREATE EXTENSION oracle_fdw;
            CREATE SERVER "read" FOREIGN DATA WRAPPER oracle_fdw OPTIONS (dbserver 'test');
            CREATE SERVER "write" FOREIGN DATA WRAPPER oracle_fdw OPTIONS (dbserver 'test');
            -- Пароли тестовые. В этом тесте подключения к Oracle нет.
            CREATE USER MAPPING FOR etl_owner SERVER "read" OPTIONS (user 'DEMO', password 'test_old');
            CREATE USER MAPPING FOR etl_owner SERVER "write" OPTIONS (user 'DEMO', password 'test_old');
            CREATE USER MAPPING FOR airflow_fdw SERVER "read" OPTIONS (user 'DEMO', password 'test_new');
            CREATE USER MAPPING FOR airflow_fdw SERVER "write" OPTIONS (user 'DEMO', password 'test_new');
            GRANT USAGE ON FOREIGN SERVER "read","write" TO etl_owner, airflow_fdw;
            CREATE SCHEMA app;
            CREATE FOREIGN TABLE app.src(id int, label text)
                SERVER "read" OPTIONS (schema 'CRM', table 'SRC');
            CREATE FOREIGN TABLE app.dst(id int OPTIONS (key 'true'), label text)
                SERVER "write" OPTIONS (schema 'CRM', table 'DST');
            CREATE TABLE app.items(id int PRIMARY KEY, label text);
            INSERT INTO app.items VALUES (1,'one');
            GRANT USAGE ON SCHEMA app TO etl_owner, airflow_fdw;
            GRANT SELECT ON app.src TO etl_owner, airflow_fdw;
            GRANT SELECT, INSERT, UPDATE ON app.items TO etl_owner, airflow_fdw;
            GRANT SELECT, INSERT, DELETE ON app.dst TO etl_owner, airflow_fdw;
            SET ROLE etl_owner;
            CREATE SCHEMA unrelated;
            CREATE TABLE unrelated.items(id int GENERATED ALWAYS AS IDENTITY);
            INSERT INTO unrelated.items DEFAULT VALUES;
            GRANT USAGE ON SCHEMA etl TO reader;
            GRANT SELECT(id) ON etl.run_log TO reader;
            GRANT SELECT ON etl.run_log_run_id_seq TO reader;
            GRANT EXECUTE ON FUNCTION etl.oracle_key(text[]) TO reader;
            GRANT USAGE ON TYPE etl.run_log TO reader;
            INSERT INTO etl.table_config(id, direction, source, target, profile, load_mode,
                                         write_mode, delete_check_mode, key_cols)
            VALUES ('crm__in','oracle2pg','app.src','app.items','State-full','full','upsert','none','{id}'),
                   ('crm__out','pg2oracle','app.items','app.dst','State-full','full','upsert','none','{id}');
            SELECT etl.confirm_oracle_target('crm__out','app.dst'::regclass,'write','CRM','DST');
            INSERT INTO etl.run_log(id,status) VALUES ('crm__in','ok'), ('crm__out','ok');
            INSERT INTO etl.table_state VALUES ('crm__in','2026-01-01',7,1,now());
            INSERT INTO etl.row_state VALUES ('crm__history','hash',1,2);
            RESET ROLE;
        """)
        self.psql(user="etl_admin")
        self.assertEqual(self.rows(ROLES), SPLIT)
        self.assertEqual(self.rows("SELECT release_version FROM etl.schema_migrations ORDER BY revision"),
                         [("0.3.0",), ("0.3.0",), (RELEASE,), (RELEASE,)])
        self.assertEqual(self.rows("SELECT count(*), count(steps) FROM etl.run_log"), [(2, 0)])
        self.assertEqual(self.rows("TABLE etl.load_step_history"), [])
        self.cur.execute("""
            INSERT INTO etl.run_log(id, status, steps) VALUES
                ('crm__in','ok','[{"n":1,"code":"validate","start_us":1700000000000000,"end_us":1700000000000123},
                                  {"n":2,"code":"finish","start_us":1700000000000123,"end_us":1700000000000500}]');
        """)

    def transfer_state(self):
        # Роли сверяем отдельно. Сохраняем и отличаем OID от имён объектов.
        queries = (
            "SELECT oid FROM pg_namespace WHERE nspname='etl'",
            "SELECT oid, relname FROM pg_class WHERE relnamespace='etl'::regnamespace ORDER BY oid",
            "SELECT oid, oid::regprocedure AS signature FROM pg_proc "
            "WHERE pronamespace='etl'::regnamespace ORDER BY oid",
            "SELECT oid, typname FROM pg_type WHERE typnamespace='etl'::regnamespace ORDER BY oid",
            "SELECT oid, xmin, * FROM pg_foreign_server ORDER BY oid",
            "SELECT oid, xmin, umuser, umserver FROM pg_user_mapping ORDER BY oid",
            "SELECT xmin, * FROM pg_foreign_table ORDER BY ftrelid",
            "SELECT oid, relowner, relacl FROM pg_class WHERE relnamespace IN "
            "('app'::regnamespace,'unrelated'::regnamespace) ORDER BY oid",
            "SELECT xmin, * FROM app.items",
            "SELECT last_value,is_called FROM unrelated.items_id_seq",
            "SELECT xmin, * FROM etl.oracle_policy",
            "SELECT xmin, * FROM etl.schema_migrations ORDER BY revision",
            "SELECT release_version, schema_revision, installed_at FROM etl.core_version",
        )
        return self.snapshot(versioned=False)[3:] + [self.rows(sql) for sql in queries]

    def check_transfer(self, owner, state):
        self.assertEqual(self.transfer_state(), state)
        self.assertEqual(self.rows("""
            SELECT run_id, step_no, step_name, duration = interval '1 microsecond' *
                   CASE step_no WHEN 1 THEN 123 ELSE 377 END
            FROM etl.load_step_history ORDER BY run_id, step_no
        """), [(3, 1, "validate", True), (3, 2, "finish", True)])
        self.assertEqual(self.rows("""
            SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname='etl'
            UNION SELECT pg_get_userbyid(relowner) FROM pg_class WHERE relnamespace='etl'::regnamespace
            UNION SELECT pg_get_userbyid(proowner) FROM pg_proc WHERE pronamespace='etl'::regnamespace
            UNION SELECT pg_get_userbyid(typowner) FROM pg_type WHERE typnamespace='etl'::regnamespace
        """), [(owner,)])
        self.assertEqual(self.rows("""
            SELECT has_schema_privilege('reader','etl','USAGE'),
                   has_column_privilege('reader','etl.run_log','id','SELECT'),
                   has_sequence_privilege('reader','etl.run_log_run_id_seq','SELECT'),
                   has_function_privilege('reader','etl.oracle_key(text[])','EXECUTE'),
                   has_type_privilege('reader','etl.run_log','USAGE')
        """), [(True,) * 5])
        self.check_access(owner, owner=True)
        self.check_access("etl_runner", runner=owner == "etl_owner")
        self.check_access("public")

    def test_local_views(self):
        """Оба установщика проверяют закрытый список операций без исполнения выражений."""
        self.cur.execute(_configured())
        self.cur.execute("""
            CREATE ROLE project_owner;
            CREATE SCHEMA crm AUTHORIZATION project_owner;
            SET ROLE project_owner;
            CREATE TABLE crm.items(id integer, amount numeric(9,2), qty integer);
            INSERT INTO crm.items VALUES (1, 12.50, 2);
            CREATE TABLE crm.labels(id integer, label varchar(20));
            CREATE VIEW crm.good AS SELECT l.id, l.label, sum(i.qty * i.amount), count(*)
                FROM ONLY crm.items i JOIN ONLY crm.labels l ON i.id=l.id
                WHERE l.label <> 'draft' GROUP BY l.id, l.label HAVING sum(i.qty*i.amount)>0;
            CREATE MATERIALIZED VIEW crm.cached AS SELECT id FROM ONLY crm.items;
            CREATE VIEW crm.nested AS SELECT id FROM ONLY crm.good;
            CREATE VIEW crm.empty_definition AS SELECT 1 AS id;
            CREATE VIEW crm.pinned AS SELECT id FROM ONLY crm.items, ONLY pg_catalog.pg_class;
            CREATE VIEW crm.setting AS SELECT id, set_config('test.view_effect','1',true) FROM ONLY crm.items;
            CREATE VIEW crm.quoted AS SELECT id AS "{FUNCEXPR :funcid 1}" FROM ONLY crm.items;
            CREATE FUNCTION crm.other(integer, integer) RETURNS integer LANGUAGE sql IMMUTABLE AS 'SELECT 1';
            CREATE OPERATOR crm.+ (FUNCTION=crm.other, LEFTARG=integer, RIGHTARG=integer);
            CREATE AGGREGATE crm.sum(integer) (SFUNC=crm.other, STYPE=integer);
            CREATE VIEW crm.op AS SELECT id OPERATOR(crm.+) qty FROM ONLY crm.items;
            CREATE VIEW crm.agg AS SELECT crm.sum(id) FROM ONLY crm.items;
            CREATE MATERIALIZED VIEW crm.fn AS SELECT crm.other(id,qty) FROM ONLY crm.items;
            GRANT USAGE ON SCHEMA crm TO etl_owner;
            GRANT SELECT ON ALL TABLES IN SCHEMA crm TO etl_owner;
            RESET ROLE;
        """)
        marker = "SELECT current_setting('test.view_effect', true)"
        # До первого set_config параметр неизвестен, после ROLLBACK в том же сеансе он пуст.
        for install, initial in ((self.psql, None), (lambda: self.cur.execute(_configured()), "")):
            install()
            self.cur.execute("BEGIN READ ONLY; SET LOCAL ROLE etl_owner")
            try:
                self.assertEqual(self.rows(marker), [(initial,)])
                self.assertEqual(self.rows("""
                    SELECT relname FROM pg_class WHERE relnamespace='crm'::regnamespace
                    AND relkind IN ('v','m') AND etl.safe_view_expression(oid) ORDER BY 1
                """), [("cached",), ("good",)])
                self.assertEqual(self.rows(marker), [(initial,)])
                self.assertEqual(self.rows("SELECT * FROM crm.setting"), [(1, "1")])
                self.assertEqual(self.rows(marker), [("1",)])
            finally:
                self.cur.execute("ROLLBACK")
            self.assertEqual(self.rows(marker), [("",)])

    def test_transfer_cycle(self):
        self.prepare_transfer()
        target = self.login("airflow_fdw")
        change = _configured(**SINGLE, allow_role_change="true")
        state = self.transfer_state()
        before = self.snapshot()
        with self.assertRaisesRegex(psycopg2.Error, "наслед"):
            target.execute(change)
        self.cur.execute("GRANT etl_owner TO airflow_fdw WITH INHERIT TRUE, SET FALSE")
        with self.assertRaisesRegex(psycopg2.Error, "allow_role_change"):
            target.execute(_configured(**SINGLE))
        self.cur.execute("BEGIN; SELECT FROM etl.table_config")
        try:
            with self.assertRaises(psycopg2.errors.LockNotAvailable):
                target.execute(change)
        finally:
            self.cur.execute("ROLLBACK")
        with self.assertRaisesRegex(psycopg2.Error, "Списки FDW"):
            target.execute(_configured(**SINGLE, allow_role_change="true", read_servers="[]"))
        self.assertEqual(self.snapshot(), before)
        self.cur.execute("""
            CREATE FUNCTION public.stop_transfer() RETURNS event_trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF (SELECT count(DISTINCT relowner) FROM pg_class
                    WHERE relnamespace='etl'::regnamespace AND relkind='r') = 2 THEN
                    RAISE EXCEPTION 'Сбой в середине передачи';
                END IF;
            END $$;
            CREATE EVENT TRIGGER stop_transfer ON ddl_command_end WHEN TAG IN ('ALTER TABLE')
                EXECUTE FUNCTION public.stop_transfer();
        """)
        with self.assertRaisesRegex(psycopg2.Error, "Сбой в середине передачи"):
            target.execute(change)
        self.assertEqual(self.snapshot(), before)
        self.assertEqual(self.transfer_state(), state)
        self.cur.execute("DROP EVENT TRIGGER stop_transfer")
        target.execute(change)
        self.cur.execute("REVOKE etl_owner FROM airflow_fdw")
        self.assertEqual(self.rows(ROLES), [("single", "airflow_fdw", "airflow_fdw")])
        self.check_transfer("airflow_fdw", state)
        installed = self.snapshot()
        self.psql(user="airflow_fdw", **SINGLE)
        self.assertEqual(self.snapshot(), installed)
        self.cur.execute("""
            GRANT airflow_fdw TO etl_owner WITH INHERIT TRUE, SET FALSE;
            REVOKE CONNECT ON DATABASE postgres FROM PUBLIC;
            GRANT CONNECT ON DATABASE postgres TO airflow_fdw;
            GRANT etl_owner TO etl_admin WITH INHERIT TRUE, SET TRUE;
        """)
        # Сейчас администратор входит только через временную цепочку до airflow_fdw.
        with self.assertRaisesRegex(psycopg2.Error, "CONNECT.*прежнего владельца"):
            self.login("etl_admin").execute(_configured(allow_role_change="true"))
        self.assertEqual(self.snapshot(), installed)
        self.cur.execute("""
            GRANT CONNECT ON DATABASE postgres TO etl_admin;
            GRANT etl_owner TO etl_admin WITH INHERIT FALSE, SET TRUE;
        """)
        with self.assertRaises(subprocess.CalledProcessError) as caught:
            self.psql(user="etl_admin")
        self.assertIn("allow_role_change", caught.exception.stderr)
        self.assertEqual(self.snapshot(), installed)
        self.psql(user="etl_admin", allow_role_change="true")
        self.cur.execute("REVOKE airflow_fdw FROM etl_owner")
        self.assertEqual(self.rows("SELECT has_database_privilege('etl_owner','postgres','CONNECT')"), [(False,)])
        self.assertEqual(self.rows(ROLES), SPLIT)
        self.check_transfer("etl_owner", state)
        restored = self.snapshot()
        self.login("etl_admin").execute(_configured())
        self.assertEqual(self.snapshot(), restored)

    def test_transfer_without_public(self):
        self.prepare_transfer()
        self.cur.execute("""
            ALTER SCHEMA public RENAME TO "FDW Test";
            REVOKE USAGE ON SCHEMA "FDW Test" FROM PUBLIC;
            REVOKE EXECUTE ON FUNCTION "FDW Test".oracle_close_connections() FROM PUBLIC;
            GRANT USAGE ON SCHEMA "FDW Test" TO etl_owner, airflow_fdw;
            GRANT EXECUTE ON FUNCTION "FDW Test".oracle_close_connections() TO etl_owner, airflow_fdw;
            GRANT etl_owner TO airflow_fdw WITH INHERIT TRUE, SET FALSE;
        """)
        target = self.login("airflow_fdw")
        change = _configured(**SINGLE, allow_role_change="true")
        state = self.transfer_state()
        for right in ('USAGE ON SCHEMA "FDW Test"', 'EXECUTE ON FUNCTION "FDW Test".oracle_close_connections()'):
            self.cur.execute(f"REVOKE {right} FROM airflow_fdw")
            with self.assertRaisesRegex(psycopg2.Error, "USAGE.*oracle_fdw.*EXECUTE"):
                target.execute(change)
            self.assertEqual(self.rows(ROLES), SPLIT)
            self.cur.execute(f"GRANT {right} TO airflow_fdw")
        target.execute(change)
        self.cur.execute("REVOKE etl_owner FROM airflow_fdw")
        self.check_transfer("airflow_fdw", state)

    def test_transfer_rejections(self):
        self.prepare_transfer()
        self.cur.execute("""
            GRANT etl_owner TO airflow_fdw WITH INHERIT TRUE, SET FALSE;
            ALTER FOREIGN TABLE app.src ADD COLUMN changed_at timestamp;
            ALTER TABLE app.items ADD COLUMN changed_at timestamp;
            GRANT DELETE ON app.items TO etl_owner;
            UPDATE etl.oracle_policy SET filter_schemas = ARRAY['app'];
        """)
        change = _configured(**SINGLE, allow_role_change="true", filter_schemas='["app"]')
        before, state = self.snapshot(), self.transfer_state()
        for command, error in (
            ("REVOKE CREATE ON DATABASE postgres FROM airflow_fdw", "CREATE"),
            ("REVOKE CONNECT ON DATABASE postgres FROM PUBLIC; GRANT CONNECT ON DATABASE postgres TO etl_owner",
             "CONNECT.*прежнего владельца"),
            ('DROP USER MAPPING FOR airflow_fdw SERVER "write"', "USER MAPPING"),
            ('REVOKE USAGE ON FOREIGN SERVER "read" FROM airflow_fdw', "USAGE"),
            ("REVOKE SELECT ON app.src FROM airflow_fdw", "SELECT"),
            ("REVOKE DELETE ON app.dst FROM airflow_fdw", "DELETE"),
            ("ALTER TABLE app.items OWNER TO etl_owner; ALTER TABLE app.items ENABLE ROW LEVEL SECURITY", "RLS"),
            ("""
                CREATE TABLE app.local_src AS TABLE app.items;
                GRANT SELECT ON app.local_src TO etl_owner;
                GRANT SELECT(id,label,changed_at) ON app.local_src TO airflow_fdw;
                UPDATE etl.table_config SET source='app.local_src' WHERE id='crm__out';
            """, "право блокировки источника app.local_src"),
            ("""
                REVOKE SELECT ON app.src FROM airflow_fdw;
                GRANT SELECT(id) ON app.src TO airflow_fdw;
                ALTER TABLE app.items DROP CONSTRAINT items_pkey, ADD COLUMN load_id bigint,
                    ADD COLUMN loaded_at timestamptz, ADD COLUMN row_hash text;
                UPDATE etl.table_config SET profile='History-diff', write_mode='diff_append',
                    delete_check_mode='by_hash', key_cols=NULL, load_cols=ARRAY['id'] WHERE id='crm__in';
            """, "SELECT на app.src.label"),
            ("""
                CREATE VIEW app.invoker WITH (security_invoker=true) AS SELECT id,label FROM ONLY app.items;
                GRANT SELECT ON app.invoker TO etl_owner, airflow_fdw;
                REVOKE SELECT ON app.items FROM airflow_fdw;
                GRANT SELECT(id,label,changed_at) ON app.items TO airflow_fdw;
                UPDATE etl.table_config SET source='app.invoker', profile='State-replace', write_mode='replace',
                    key_cols=NULL WHERE id='crm__out';
            """, "SELECT на базы security_invoker"),
            ("""
                CREATE MATERIALIZED VIEW app.saved AS SELECT id,label FROM ONLY app.items;
                GRANT SELECT ON app.saved TO etl_owner;
                GRANT SELECT(id,label) ON app.saved TO airflow_fdw;
                UPDATE etl.table_config SET source='app.saved', profile='State-replace', write_mode='replace',
                    key_cols=NULL WHERE id='crm__out';
            """, "SELECT на представление app.saved"),
            ("""
                CREATE VIEW app.filtered AS SELECT id FROM app.src WHERE label IS NOT NULL;
                ALTER VIEW app.filtered OWNER TO etl_owner;
                GRANT SELECT(id) ON app.filtered TO airflow_fdw;
                UPDATE etl.table_config SET source='app.filtered' WHERE id='crm__in';
            """, "SELECT на представление app.filtered"),
            ("""
                CREATE VIEW app.filtered WITH (security_invoker=true) AS SELECT id FROM app.src WHERE label IS NOT NULL;
                GRANT SELECT ON app.filtered TO etl_owner, airflow_fdw;
                REVOKE SELECT ON app.src FROM airflow_fdw;
                GRANT SELECT(id) ON app.src TO airflow_fdw;
                UPDATE etl.table_config SET source='app.filtered' WHERE id='crm__in';
            """, "SELECT на app.src .*колонки 2"),
            ("""
                REVOKE SELECT ON app.dst FROM airflow_fdw;
                UPDATE etl.table_config SET profile='Event-append', write_mode='append_only',
                    load_mode='incremental', watermark_col='changed_at', key_cols=NULL WHERE id='crm__out';
            """, "SELECT на app.dst"),
            ("""
                ALTER TABLE app.items ADD COLUMN serial_id serial;
                GRANT USAGE ON SEQUENCE app.items_serial_id_seq TO etl_owner;
            """, "USAGE или UPDATE последовательности для app.items.serial_id"),
            ("""
                CREATE SEQUENCE app.extra_seq;
                ALTER TABLE app.items ADD COLUMN extra bigint DEFAULT nextval('app.extra_seq');
                GRANT UPDATE ON SEQUENCE app.extra_seq TO etl_owner;
                GRANT SELECT ON SEQUENCE app.extra_seq TO airflow_fdw;
            """, "USAGE или UPDATE последовательности для app.items.extra"),
            ("""
                GRANT DELETE ON app.items TO airflow_fdw;
                REVOKE SELECT ON app.items FROM airflow_fdw;
                GRANT SELECT(id,label,changed_at) ON app.items TO airflow_fdw;
                UPDATE etl.table_config SET retention_col='changed_at', retention_interval='1 day' WHERE id='crm__in';
            """, "SELECT и DELETE на таблицу app.items"),
            ("UPDATE etl.table_config SET retention_col='changed_at', retention_interval='1 day' WHERE id='crm__in'",
             "SELECT и DELETE на таблицу app.items"),
            ("ALTER TABLE etl.schema_migrations DROP CONSTRAINT schema_migrations_checksum_check, "
             "ADD CONSTRAINT schema_migrations_checksum_check CHECK (true)", "Несовместимые ограничения"),
            ("ALTER TABLE etl.core_version DROP CONSTRAINT core_version_release_version_check, "
             "ADD CONSTRAINT core_version_release_version_check CHECK (true)", "Несовместимые ограничения"),
            ("ALTER TABLE etl.schema_migrations DROP CONSTRAINT schema_migrations_revision_check, "
             "ADD CONSTRAINT schema_migrations_revision_check CHECK (revision > 0) NOT VALID",
             "Несовместимые ограничения"),
            ("ALTER TABLE etl.core_version DROP CONSTRAINT core_version_schema_revision_check, "
             "ADD CONSTRAINT core_version_schema_revision_check CHECK (schema_revision > 0) NOT VALID",
             "Несовместимые ограничения"),
            ("CREATE TABLE etl.surprise(id int)", "перечень"),
            ("CREATE INDEX surprise ON etl.table_config(profile)", "перечень"),
            ("ALTER TABLE etl.run_log ADD CHECK (run_id>0)", "ограничение"),
            ("CREATE TYPE etl.surprise AS ENUM ('x')", "Неизвестный тип"),
            ('CREATE COLLATION etl.surprise FROM "C"', "Неизвестный объект"),
            ("CREATE FUNCTION etl.oracle_key(int) RETURNS int LANGUAGE sql AS 'SELECT 1'", "Неизвестный объект"),
            ("ALTER FUNCTION etl.oracle_key(text[]) OWNER TO postgres", "неожиданный владелец"),
            ("ALTER FUNCTION etl.sample_loads() OWNER TO postgres", "неожиданный владелец"),
            ("ALTER VIEW etl.load_step_history OWNER TO postgres", "перечень"),
            ("ALTER TABLE etl.load_activity OWNER TO postgres", "Несовместимая структура"),
            ("ALTER TABLE etl.row_state OWNER TO postgres", "Несовместимая структура"),
            ("GRANT SELECT ON etl.run_log TO etl_runner", "доступ к etl.run_log"),
            ("UPDATE etl.core_version SET owner_role='reader'", "Прежние роли"),
            ("UPDATE etl.core_version SET runner_role='reader'", "Прежние выдачи"),
        ):
            with self.subTest(command=command):
                self.cur.execute("BEGIN")
                try:
                    self.cur.execute(command)
                    self.cur.execute("SET LOCAL SESSION AUTHORIZATION airflow_fdw")
                    with self.assertRaisesRegex(psycopg2.Error, error):
                        self.cur.execute(change)
                finally:
                    self.cur.execute("ROLLBACK")
                self.assertEqual(self.snapshot(), before)
                self.assertEqual(self.transfer_state(), state)

    def test_transfer_permanent_access(self):
        """Членство в прикладной роли сохраняет права на поля и последовательности после отзыва временной выдачи."""
        self.prepare_transfer()
        self.cur.execute("""
            CREATE ROLE app_access;
            GRANT app_access, etl_owner TO airflow_fdw WITH INHERIT TRUE, SET FALSE;
            REVOKE CONNECT ON DATABASE postgres FROM PUBLIC;
            GRANT CONNECT ON DATABASE postgres TO app_access;
            REVOKE SELECT ON app.src, app.dst FROM airflow_fdw;
            GRANT SELECT(id,label) ON app.src TO app_access;
            GRANT SELECT(label) ON app.dst TO app_access;
            ALTER FOREIGN TABLE app.src ADD COLUMN unused int;
            CREATE VIEW app.filtered WITH (security_invoker=true) AS SELECT id FROM app.src WHERE label IS NOT NULL;
            GRANT SELECT ON app.filtered TO etl_owner, app_access;
            UPDATE etl.oracle_policy SET filter_schemas=ARRAY['app'];
            UPDATE etl.table_config SET source='app.filtered' WHERE id='crm__in';
            CREATE SEQUENCE app.extra_seq;
            ALTER TABLE app.items ADD COLUMN serial_id serial, ADD COLUMN extra bigint DEFAULT nextval('app.extra_seq'),
                ADD COLUMN changed_at timestamp;
            GRANT UPDATE ON SEQUENCE app.extra_seq TO etl_owner, app_access;
            GRANT USAGE ON SEQUENCE app.items_serial_id_seq TO etl_owner, app_access;
            UPDATE etl.table_config SET profile='Event-append', write_mode='append_only',
                load_mode='incremental', watermark_col='changed_at', key_cols=NULL WHERE id='crm__out';
        """)
        before = self.transfer_state()
        seq = ("SELECT last_value, is_called FROM app.extra_seq UNION ALL "
               "SELECT last_value, is_called FROM app.items_serial_id_seq")
        initial = self.rows(seq)
        self.login("airflow_fdw").execute(_configured(**SINGLE, allow_role_change="true", filter_schemas='["app"]'))
        self.cur.execute("REVOKE etl_owner FROM airflow_fdw")
        self.check_transfer("airflow_fdw", before)
        self.assertEqual(self.rows(seq), initial)
        target = self.login("airflow_fdw")
        target.execute("""
            SELECT EXISTS (SELECT FROM etl.oracle_sources WHERE oid='app.filtered'::regclass),
                   EXISTS (SELECT FROM etl.oracle_targets WHERE oid='app.dst'::regclass),
                   has_sequence_privilege('app.extra_seq','UPDATE'),
                   has_sequence_privilege('app.items_serial_id_seq','USAGE')
        """)
        self.assertEqual(target.fetchone(), (True,) * 4)

    def test_view_runner_change(self):
        """Смена исполнителя и возврат в split должны сохранить доступность представления."""
        self.prepare_transfer()
        self.cur.execute("""
            CREATE ROLE project_owner;
            CREATE ROLE new_runner;
            CREATE ROLE worker LOGIN;
            GRANT new_runner TO worker;
            CREATE SCHEMA crm AUTHORIZATION project_owner;
            SET ROLE project_owner;
            CREATE TABLE crm.items(id integer, label text);
            CREATE VIEW crm.export AS SELECT id,label FROM ONLY crm.items;
            GRANT USAGE ON SCHEMA crm TO etl_owner, airflow_fdw;
            GRANT SELECT ON crm.export TO etl_owner, airflow_fdw;
            RESET ROLE;
            UPDATE etl.table_config SET source='crm.export', profile='State-replace', write_mode='replace',
                key_cols=NULL WHERE id='crm__out';
        """)
        options = dict(etl_runner="new_runner", allow_role_change="true")
        change = _configured(**options)
        for single in (False, True):
            if single:
                self.cur.execute("GRANT etl_owner TO airflow_fdw WITH INHERIT TRUE, SET FALSE")
                self.login("airflow_fdw").execute(_configured(**SINGLE, allow_role_change="true"))
                self.cur.execute("""
                    REVOKE etl_owner FROM airflow_fdw;
                    GRANT airflow_fdw TO etl_owner WITH INHERIT TRUE, SET FALSE;
                """)
            self.cur.execute("GRANT project_owner TO worker WITH INHERIT FALSE, SET TRUE")
            before, state = self.snapshot(), self.transfer_state()
            with self.assertRaisesRegex(psycopg2.Error, "владельца схемы представления"):
                self.login("etl_admin").execute(change)
            with self.assertRaises(subprocess.CalledProcessError) as error:
                self.psql(user="etl_admin", **options)
            self.assertIn("владельца схемы представления", error.exception.stderr)
            self.assertEqual(self.snapshot(), before)
            self.assertEqual(self.transfer_state(), state)
            self.cur.execute("REVOKE project_owner FROM worker")
            self.psql(user="etl_admin", **options)
            if single:
                self.cur.execute("REVOKE airflow_fdw FROM etl_owner")
            self.assertEqual(self.rows(ROLES), [("split", "etl_owner", "new_runner")])
            self.cur.execute("""
                SET ROLE etl_owner;
                SELECT etl.validate_local_view(id, source) FROM etl.table_config WHERE id='crm__out';
                RESET ROLE;
            """)

    def test_change_runner(self):
        self.psql()
        self.cur.execute("CREATE ROLE new_runner; GRANT SELECT ON etl.run_log TO new_runner")
        change = _configured(etl_runner="new_runner", allow_role_change="true")
        before = self.snapshot()
        with self.assertRaisesRegex(psycopg2.Error, "allow_role_change"):
            self.cur.execute(_configured(etl_runner="new_runner"))
        with self.assertRaisesRegex(psycopg2.Error, "доступ к etl.run_log"):
            self.cur.execute(change)
        self.assertEqual(self.snapshot(), before)
        self.cur.execute("REVOKE SELECT ON etl.run_log FROM new_runner")
        self.cur.execute(change)
        self.assertEqual(self.rows(ROLES), [("split", "etl_owner", "new_runner")])
        self.check_access("new_runner", runner=True)
        self.check_access("etl_runner")

    def test_upgrade_from_first_release(self):
        self.upgrade("0.1.0")

    def test_upgrade_from_second_release(self):
        self.upgrade("0.2.0")

    def test_upgrade_from_third_release(self):
        self.upgrade("0.3.0", revision=2)

    def test_upgrade_from_fourth_release(self):
        self.upgrade("0.4.0", revision=3)

    def test_upgrade_from_fifth_release(self):
        self.upgrade("0.5.0", revision=3)

    def test_upgrade_from_previous_release(self):
        self.upgrade("0.5.1", revision=3)

    def test_upgrade_single(self):
        old = subprocess.check_output(["git", "show", "v0.5.1:etl/sql/install.sql"], cwd=ROOT, text=True)
        self.cur.execute("CREATE ROLE airflow_fdw LOGIN; GRANT CREATE ON DATABASE postgres TO airflow_fdw")
        login = self.login("airflow_fdw")
        login.execute(_configured(old, **SINGLE))
        self.assertEqual(self.rows(VERSION), [("0.5.1", 3)])
        login.execute("""
            INSERT INTO etl.run_log(id, status) VALUES ('crm__old','ok');
            CALL etl.log_load_error('crm__old', clock_timestamp(), 'unknown', 'test');
        """)
        before = self.snapshot(versioned=False, definitions=False)
        history = "SELECT xmin, * FROM etl.schema_migrations ORDER BY revision"
        old_rows = self.rows(history)
        self.psql(user="airflow_fdw", **SINGLE)
        self.assertEqual(self.rows(VERSION), [(RELEASE, REVISION)])
        self.assertEqual(self.rows(ROLES), [("single", "airflow_fdw", "airflow_fdw")])
        self.assertEqual(self.rows(history)[:3], old_rows)
        self.check_upgrade(before)
        self.check_access("airflow_fdw", owner=True)
        self.check_access("public")
        installed = self.snapshot()
        login.execute(_configured(**SINGLE))
        self.assertEqual(self.snapshot(), installed)

    def test_preserve_original_roles(self):
        old = subprocess.check_output(["git", "show", "v0.3.0:etl/sql/install.sql"], cwd=ROOT, text=True)
        self.cur.execute(_configured(old))
        self.cur.execute("""
            ALTER ROLE etl_owner LOGIN;
            CREATE ROLE app_login LOGIN;
            GRANT etl_runner TO app_login WITH INHERIT TRUE;
            INSERT INTO etl.run_log(id, status) VALUES ('crm__before', 'ok');
        """)
        before = self.snapshot()
        with self.assertRaisesRegex(psycopg2.Error, "прежнюю установку в split"):
            self.login("etl_owner").execute(_configured(single_user_mode="true", etl_runner="etl_owner",
                                                       allow_role_change="true"))
        self.assertEqual(self.snapshot(), before)
        with self.assertRaisesRegex(psycopg2.Error, "права исполнителя"):
            self.cur.execute(_configured(etl_runner="app_login", allow_role_change="true"))
        self.assertEqual(self.snapshot(), before)
        for sql in (
            "REVOKE USAGE ON SCHEMA etl FROM etl_runner",
            "REVOKE EXECUTE ON PROCEDURE etl.retention(text) FROM etl_runner",
            "ALTER PROCEDURE etl.load(text,text,text,text) OWNER TO postgres",
            "ALTER TABLE etl.table_config OWNER TO postgres",
        ):
            with self.subTest(sql=sql):
                self.cur.execute("BEGIN")
                self.cur.execute(sql)
                with self.assertRaisesRegex(psycopg2.Error, "прежнего владельца и права исполнителя"):
                    self.cur.execute(_configured())
                self.cur.execute("ROLLBACK")
                self.assertEqual(self.snapshot(), before)

        self.psql()
        self.assertEqual(self.rows(ROLES), SPLIT)
        installed = self.snapshot()
        with self.assertRaises(subprocess.CalledProcessError) as caught:
            self.psql(etl_runner="app_login")
        self.assertIn("etl.core_version", caught.exception.stderr)
        self.assertEqual(self.snapshot(), installed)

    def upgrade(self, version, revision=1):
        old = subprocess.check_output(["git", "show", f"v{version}:etl/sql/install.sql"], cwd=ROOT, text=True)
        self.cur.execute(_configured(old))
        self.assertEqual(self.rows(VERSION), [(version, revision)])
        self.cur.execute("""
            INSERT INTO etl.run_log(id, status) VALUES ('crm__old','ok');
            INSERT INTO etl.table_state(id, last_run_id) VALUES ('crm__old',1);
        """)
        history = "SELECT xmin, * FROM etl.schema_migrations ORDER BY revision"
        original = self.rows(history)
        self.assertEqual(len(original), revision)
        self.cur.execute("""
            INSERT INTO etl.table_config(id, source, target, profile, load_mode, write_mode, delete_check_mode)
            VALUES ('crm__old', 'etl.table_state', 'etl.run_log', 'State-full', 'full', 'upsert', 'none');
        """)
        before = self.snapshot(versioned=False, definitions=False)
        self.cur.execute(_configured())
        self.assertEqual(self.rows(VERSION), [(RELEASE, REVISION)])
        self.assertEqual(self.rows(ROLES), SPLIT)
        self.assertEqual(self.rows(history)[:revision], original)
        self.assertEqual(self.rows(f"SELECT revision, release_version FROM etl.schema_migrations "
                                   f"WHERE revision > {revision} ORDER BY 1"),
                         [(i, RELEASE) for i in range(revision + 1, REVISION + 1)])
        self.check_upgrade(before, revision=revision)
        installed = self.snapshot()
        self.psql()
        self.assertEqual(self.snapshot(), installed)
        with self.assertRaisesRegex(psycopg2.Error, "Понижение версии"):
            self.cur.execute(_configured(old))
        self.assertEqual(self.snapshot(), installed)

    def check_upgrade(self, before, *, revision=3):
        """Разрешает только ожидаемые дополнения, сверяет xmin, данные, старые OID и ACL."""
        after = self.snapshot(versioned=False, definitions=False)
        expected = MONITORING.copy()
        if revision == 0:
            expected.update({"core_version", "core_version_pkey", "schema_migrations", "schema_migrations_pkey"})
        if revision < 2:
            self.assertEqual(after[4], [(*row, None, None, "rolling") for row in before[4]])
            after[4] = before[4]
        additions = {row[1] for row in set(after[1]) - set(before[1])}
        self.assertEqual(additions, expected)
        after[1] = [row for row in after[1] if row[1] not in additions]
        old_oids = {row[0] for row in before[2]}
        signatures = {row[3:] for row in before[2]}
        added = {row[3:] for row in after[2] if row[0] not in old_oids}
        self.assertEqual(added, _added_signatures(signatures, revision))
        after[2] = [row for row in after[2] if row[0] in old_oids]
        self.assertEqual(after[7], [(*row, None) for row in before[7]])
        self.assertEqual(self.rows("TABLE etl.load_step_history"), [])
        self.assertEqual(self.rows("TABLE etl.load_activity"), [])
        after[7] = before[7]
        self.assertEqual(before, after)

    def test_unversioned_r11(self):
        self.install_r11()
        before = self.snapshot(versioned=False, definitions=False)
        self.psql(quoted=True)
        self.check_upgrade(before, revision=0)
        self.assertEqual(self.rows(VERSION), [(RELEASE, REVISION)])
        self.assertEqual(self.rows(ROLES), SPLIT)
        snapshot = self.snapshot()
        self.cur.execute(_configured())
        self.assertEqual(self.snapshot(), snapshot)

    def test_version_privileges(self):
        self.install_r11()
        self.cur.execute("""
            CREATE ROLE extra_version_access;
            GRANT extra_version_access TO etl_runner WITH INHERIT TRUE;
            ALTER DEFAULT PRIVILEGES FOR ROLE etl_owner IN SCHEMA etl
                GRANT UPDATE ON TABLES TO extra_version_access;
        """)
        for versioned in (False, True):
            before = self.snapshot(versioned=versioned)
            for method in ("driver", "psql"):
                with self.subTest(versioned=versioned, method=method):
                    with self.assertRaises((psycopg2.Error, subprocess.CalledProcessError)) as caught:
                        if method == "driver":
                            self.cur.execute(_configured())
                        else:
                            self.psql()
                    error = caught.exception
                    message = error.stderr if isinstance(error, subprocess.CalledProcessError) else str(error)
                    self.assertIn("доступ к таблицам версий", message)
                    self.assertEqual(self.snapshot(versioned=versioned), before)
            if not versioned:
                self.cur.execute("""
                    ALTER DEFAULT PRIVILEGES FOR ROLE etl_owner IN SCHEMA etl
                        REVOKE UPDATE ON TABLES FROM extra_version_access;
                """)
                self.psql()
                self.cur.execute("GRANT UPDATE(checksum) ON etl.schema_migrations TO extra_version_access")
        self.cur.execute("REVOKE extra_version_access FROM etl_runner")
        with self.assertRaisesRegex(psycopg2.Error, "доступ к таблицам версий"):
            self.cur.execute(_configured())
        self.assertEqual(self.rows("""
            SELECT has_column_privilege('extra_version_access','etl.schema_migrations','checksum','UPDATE')
        """), [(True,)])
        self.cur.execute("REVOKE UPDATE(checksum) ON etl.schema_migrations FROM extra_version_access")
        self.cur.execute(_configured())

    def test_unknown_schema_and_history(self):
        self.cur.execute("CREATE ROLE etl_owner; CREATE SCHEMA etl AUTHORIZATION etl_owner; CREATE TABLE etl.other(id int)")
        with self.assertRaisesRegex(psycopg2.Error, "Неизвестная структура"):
            self.cur.execute(_configured())
        self.assertEqual(self.rows("SELECT to_regclass('etl.core_version')"), [(None,)])
        self.cur.execute("DROP TABLE etl.other")
        self.psql()
        original = self.snapshot()
        for statement, message in (
            ("UPDATE etl.core_version SET schema_revision=schema_revision+1", "Понижение версии"),
            (f"UPDATE etl.core_version SET release_version='{NEXT_MAJOR}.0.0'", "Понижение версии"),
            ("DELETE FROM etl.schema_migrations", "История миграций"),
            ("DELETE FROM etl.core_version", "Повреждена запись"),
            ("UPDATE etl.core_version SET runner_role='other'", "etl.core_version"),
            ("ALTER TABLE etl.core_version DROP CONSTRAINT core_version_roles", "Несовместимые ограничения"),
            (f"UPDATE etl.schema_migrations SET release_version='{NEXT_MAJOR}.0.0'", "Версия выпуска в истории"),
            ("UPDATE etl.schema_migrations SET checksum=repeat('0',64)", "контрольную сумму"),
            ("DROP TABLE etl.core_version", "Повреждены таблицы"),
            ("ALTER TABLE etl.row_state DROP COLUMN last_seen_load", "Несовместимая структура"),
            ("ALTER TABLE etl.run_log ALTER steps SET DEFAULT '[]'", "Несовместимая структура"),
            ("ALTER TABLE etl.run_log ALTER steps SET NOT NULL", "Несовместимая структура"),
            ("ALTER TABLE etl.load_activity DROP CONSTRAINT load_activity_pkey", "Несовместимая структура"),
            ("INSERT INTO etl.load_activity VALUES (true)", "должна быть пустой"),
            ("CREATE ROLE viewer; GRANT SELECT(step_name) ON etl.load_progress TO viewer", "мониторинга"),
            ("ALTER TABLE etl.table_config ALTER enabled SET DEFAULT false", "Несовместимая структура"),
            ("ALTER TABLE etl.oracle_bindings ALTER target DROP NOT NULL", "Несовместимая структура"),
        ):
            with self.subTest(statement=statement):
                self.cur.execute("BEGIN")
                self.cur.execute(statement)
                with self.assertRaisesRegex(psycopg2.Error, message):
                    self.cur.execute(_configured())
                self.cur.execute("ROLLBACK")
                self.assertEqual(original, self.snapshot())

        self.cur.execute("BEGIN")
        self.cur.execute(_configured())
        with self.assertRaises(subprocess.CalledProcessError) as caught:
            self.psql()
        self.assertIn("уже выполняется установка", caught.exception.stderr)
        self.cur.execute("COMMIT")
        self.assertEqual(original, self.snapshot())

    def test_release_and_multiple_migrations(self):
        self.psql(quoted=True)
        self.cur.execute("INSERT INTO etl.table_state(id, last_run_id) VALUES ('crm__old',1)")
        state = "SELECT xmin, * FROM etl.table_state"
        initial_state = self.rows(state)
        schema = self.directory / "01_schema.sql"
        base = schema.read_text(encoding="utf-8")
        history = "SELECT xmin, * FROM etl.schema_migrations ORDER BY revision"
        first = self.rows(history)
        patch_release, next_release = f"{NEXT_MAJOR}.9.0", f"{NEXT_MAJOR}.10.0"
        create, insert = REVISION + 1, REVISION + 2
        # Патч выпуска без миграций должен заменить код процедур и сохранить журнал.
        schema.write_text(base.replace(f"'{RELEASE}'", f"'{patch_release}'"), encoding="utf-8")
        retention = self.directory / "04_retention.sql"
        marker = "PROCEDURE etl.retention(p_id text)\nLANGUAGE plpgsql SECURITY INVOKER AS $$"
        retention.write_text(retention.read_text(encoding="utf-8").replace(marker, marker + f"\n-- {patch_release}"),
                             encoding="utf-8")
        self.cur.execute(_configured(installer.build(self.directory)))
        self.assertEqual(self.rows(VERSION), [(patch_release, REVISION)])
        code = self.rows("SELECT prosrc FROM pg_proc WHERE oid='etl.retention(text)'::regprocedure")[0][0]
        self.assertIn(f"-- {patch_release}", code)
        self.assertEqual(self.rows(history), first)
        self.assertEqual(self.rows(state), initial_state)
        before = self.snapshot()
        last = sorted((self.directory / "migrations").glob("*.sql"))[-1].name
        include = f"\\ir migrations/{last}"
        schema.write_text(base.replace(f"'{RELEASE}'", f"'{next_release}'").replace(
            f"v_target_revision constant integer := {REVISION};", f"v_target_revision constant integer := {insert};"
        ).replace(include, f"{include}\n\\ir migrations/{create:03d}_test.sql\n\\ir migrations/{insert:03d}_test.sql"),
                          encoding="utf-8")
        for step, command in (
            (create, "CREATE TABLE etl.example(id int PRIMARY KEY);"),
            (insert, "INSERT INTO etl.example VALUES (1);"),
        ):
            (self.directory / f"migrations/{step:03d}_test.sql").write_text(
                f"CREATE FUNCTION pg_temp.etl_migration_{step:03d}() RETURNS void LANGUAGE plpgsql\n"
                f"SET search_path = pg_catalog, pg_temp AS $migration$\n-- Шаг {step}\n"
                f"BEGIN\n    {command}\nEND;\n$migration$;\n", encoding="utf-8")
        script = installer.build(self.directory)
        with self.assertRaisesRegex(psycopg2.Error, "Списки FDW"):
            self.cur.execute(_configured(script, read_servers='["new"]'))
        self.assertEqual(self.snapshot(), before)
        self.assertEqual(self.rows("SELECT to_regclass('etl.example')"), [(None,)])
        self.cur.execute(_configured(script))
        self.assertEqual(self.rows("TABLE etl.example"), [(1,)])
        self.assertEqual(self.rows(VERSION), [(next_release, insert)])
        self.assertEqual(self.rows(state), initial_state)
        self.assertEqual(self.rows(history)[:REVISION], first)
        self.assertEqual(self.rows("SELECT revision, release_version FROM etl.schema_migrations ORDER BY 1"),
                         [(i, RELEASE) for i in range(1, REVISION + 1)] + [(create, next_release), (insert, next_release)])
        after = self.snapshot()
        self.psql()
        self.assertEqual(self.snapshot(), after)
        changed = self.directory / f"migrations/{create:03d}_test.sql"
        changed.write_text(changed.read_text(encoding="utf-8").replace("id int", "id bigint"), encoding="utf-8")
        with self.assertRaises(subprocess.CalledProcessError) as caught:
            self.psql()
        message = f"Миграция {create} отсутствует или изменена"
        self.assertIn(message, caught.exception.stderr)
        with self.assertRaisesRegex(psycopg2.Error, message):
            self.cur.execute(_configured(installer.build(self.directory)))
        self.assertEqual(self.snapshot(), after)

    def test_failed_upgrade(self):
        self.install_r11()
        self.cur.execute("""
            ALTER TABLE etl.oracle_policy ADD CONSTRAINT distinct_fdw_servers
                CHECK (NOT read_servers && write_servers);
            ALTER TYPE etl.load_result ADD ATTRIBUTE extra text;
        """)
        # Несовместимый тип обнаруживается после снятия ограничения и смены политики.
        before = self.snapshot(versioned=False)
        policy = "SELECT xmin, * FROM etl.oracle_policy"
        lists = self.rows(policy)
        with self.assertRaisesRegex(psycopg2.Error, "Несовместимая структура"):
            self.cur.execute(_configured(read_servers='["write"]', allow_policy_change="true"))
        self.assertEqual(self.snapshot(versioned=False), before)
        self.assertEqual(self.rows("SELECT to_regclass('etl.core_version'), to_regclass('etl.schema_migrations')"),
                         [(None, None)])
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
