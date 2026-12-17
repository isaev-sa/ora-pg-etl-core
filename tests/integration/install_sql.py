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


class Install(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(TemporaryDirectory())) / "sql"
        shutil.copytree(SQL, self.directory)
        self.container, self.cur = self.enterContext(_postgres(self.directory))
        self.assertEqual(self.cur.connection.server_version, 170005)

    def rows(self, sql):
        self.cur.execute(sql)
        return self.cur.fetchall()

    def psql(self, *, quoted=False, **options):
        settings = "PGOPTIONS=-c client_min_messages=warning" + (" -c quote_all_identifiers=on" if quoted else "")
        args = ["docker", "exec", "-e", settings, self.container,
                "psql", "-Xq", "-h", "/socket",
                "-d", "postgres", "-v", "ON_ERROR_STOP=1", "--single-transaction"]
        for key, value in (LISTS | options).items():
            args.extend(["-v", f"{key}={value}"])
        for name in installer.SOURCES:
            args.extend(["-f", f"/etl/{name}"])
        subprocess.run(args, check=True, stderr=subprocess.PIPE, text=True, timeout=30)

    def snapshot(self, *, versioned=True, definitions=True):
        # Проверяем в том числе OID, права, определения процедур и отсутствие
        # перезаписи неизменённых строк. У последовательности важен и is_called.
        queries = (
            "SELECT oid, nspowner, nspacl FROM pg_namespace WHERE nspname='etl'",
            "SELECT oid, relname, relowner, relacl FROM pg_class WHERE relnamespace='etl'::regnamespace ORDER BY oid",
            "SELECT oid, proowner, proacl FROM pg_proc WHERE pronamespace='etl'::regnamespace ORDER BY oid",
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
            queries += ("SELECT xmin, * FROM etl.core_version",
                        "SELECT xmin, * FROM etl.schema_migrations ORDER BY revision")
        return [self.rows(query) for query in queries]

    def test_driver_and_psql(self):
        self.cur.execute("SET quote_all_identifiers = on")
        self.cur.execute(_configured())
        self.assertEqual(self.rows("SHOW quote_all_identifiers"), [("on",)])
        self.assertEqual(self.rows(VERSION), [(RELEASE, REVISION)])
        body = (SQL / "migrations/001_initial.sql").read_text(encoding="utf-8").split("$migration$")[1]
        self.assertEqual(self.rows("SELECT revision, release_version, checksum FROM etl.schema_migrations WHERE revision=1"),
                         [(1, RELEASE, sha256(body.encode()).hexdigest())])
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

    def install_r11(self):
        old = subprocess.check_output(["git", "show", f"{R11}:etl/sql/install.sql"], cwd=ROOT, text=True)
        self.cur.execute(_configured(old))
        self.cur.execute("""
            INSERT INTO etl.run_log(id, status) VALUES ('crm__old','ok');
            INSERT INTO etl.table_state(id, last_run_id) VALUES ('crm__old',1);
            INSERT INTO etl.row_state VALUES ('crm__history','test',1,2);
        """)

    def test_upgrade_from_first_release(self):
        self.upgrade("0.1.0")

    def test_upgrade_from_previous_release(self):
        self.upgrade("0.2.0")

    def upgrade(self, version):
        old = subprocess.check_output(["git", "show", f"v{version}:etl/sql/install.sql"], cwd=ROOT, text=True)
        self.cur.execute(_configured(old))
        self.assertEqual(self.rows(VERSION), [(version, 1)])
        self.cur.execute("""
            INSERT INTO etl.run_log(id, status) VALUES ('crm__old','ok');
            INSERT INTO etl.table_state(id, last_run_id) VALUES ('crm__old',1);
        """)
        history = "SELECT xmin, * FROM etl.schema_migrations ORDER BY revision"
        original = self.rows(history)
        self.assertEqual(len(original), 1)
        self.cur.execute("""
            INSERT INTO etl.table_config(id, source, target, profile, load_mode, write_mode, delete_check_mode)
            VALUES ('crm__old', 'etl.table_state', 'etl.run_log', 'State-full', 'full', 'upsert', 'none');
        """)
        before = self.snapshot(versioned=False, definitions=False)
        self.cur.execute(_configured())
        self.assertEqual(self.rows(VERSION), [(RELEASE, REVISION)])
        self.assertEqual(self.rows(history)[:1], original)
        self.assertEqual(self.rows("SELECT revision, release_version FROM etl.schema_migrations WHERE revision=2"),
                         [(2, RELEASE)])
        after = self.snapshot(versioned=False, definitions=False)
        self.assertEqual(after[4], [(*before[4][0], None, None, "rolling")])
        after[4] = before[4]
        self.assertTrue(set(before[2]).issubset(after[2]))  # OID и права прежних подпрограмм
        after[2] = before[2]
        self.assertEqual(after, before)
        installed = self.snapshot()
        self.psql()
        self.assertEqual(self.snapshot(), installed)
        with self.assertRaisesRegex(psycopg2.Error, "Понижение версии"):
            self.cur.execute(_configured(old))
        self.assertEqual(self.snapshot(), installed)

    def test_unversioned_r11(self):
        self.install_r11()
        # При обновлении разрешена замена кода с сохранением OID и прав.
        before = self.snapshot(versioned=False, definitions=False)
        self.psql(quoted=True)
        after = self.snapshot(versioned=False, definitions=False)
        # В Р11 добавились только две таблицы и их первичные ключи.
        additions = {row[1] for row in set(after[1]) - set(before[1])}
        self.assertEqual(additions, {"core_version", "core_version_pkey", "schema_migrations", "schema_migrations_pkey"})
        after[1] = [row for row in after[1] if row[1] not in additions]
        self.assertTrue(set(before[2]).issubset(after[2]))
        after[2] = before[2]
        self.assertEqual(before, after)
        self.assertEqual(self.rows(VERSION), [(RELEASE, REVISION)])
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
        self.cur.execute(_configured())
        self.assertEqual(self.rows("""
            SELECT has_column_privilege('extra_version_access','etl.schema_migrations','checksum','UPDATE')
        """), [(True,)])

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
            (f"UPDATE etl.schema_migrations SET release_version='{NEXT_MAJOR}.0.0'", "Версия выпуска в истории"),
            ("UPDATE etl.schema_migrations SET checksum=repeat('0',64)", "контрольную сумму"),
            ("DROP TABLE etl.core_version", "Повреждены таблицы"),
            ("ALTER TABLE etl.row_state DROP COLUMN last_seen_load", "Несовместимая структура"),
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
        self.psql()
        self.cur.execute("""
            DROP TABLE etl.core_version, etl.schema_migrations;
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
