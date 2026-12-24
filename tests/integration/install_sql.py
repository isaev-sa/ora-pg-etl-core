"""Проверяет поставку одним запросом через psycopg2 на одноразовом PostgreSQL 17.5."""

from contextlib import closing, contextmanager
import gzip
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
from etl.airflow_dags.ora_pg_etl.core.scripts.access_policy import PolicyError, verify_owner

SQL = ROOT / "etl/sql"
SCRIPT = (SQL / "install.sql").read_text(encoding="utf-8")
RELEASE, REVISION = installer.target((SQL / "01_schema.sql").read_text(encoding="utf-8"))
NEXT_MAJOR = int(RELEASE.split(".")[0]) + 1
VERSION = "SELECT release_version, schema_revision FROM etl.core_version"
LEGACY_SINGLE = dict(single_user_mode="true", etl_owner="airflow_fdw", etl_runner="airflow_fdw")
LISTS = dict(read_servers='["read"]', write_servers='["write"]', filter_schemas='["filter_crm"]')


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

    def login(self, user):
        # Настоящий вход нужен для проверок session_user без привилегий postgres.
        environment = {key: val for key, val in os.environ.items() if not key.startswith("PG")}
        with patch.dict(os.environ, environment, clear=True):
            conn = self.enterContext(closing(psycopg2.connect(
                host=self.cur.connection.info.host, port=5432, user=user, dbname="postgres",
            )))
        conn.autocommit = True
        return self.enterContext(conn.cursor())

    def psql(self, *, user="airflow_fdw", quoted=False, before=None, after=None, **options):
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
        if self.rows("SELECT to_regclass('etl.oracle_bulk_targets') IS NOT NULL") == [(True,)]:
            queries += ("SELECT xmin, * FROM etl.oracle_bulk_targets",)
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

    def prepare(self, *, create=True):
        self.cur.execute("""
            CREATE ROLE airflow_fdw LOGIN NOSUPERUSER NOCREATEROLE;
            CREATE ROLE outside LOGIN;
            REVOKE TEMPORARY ON DATABASE postgres FROM PUBLIC;
            GRANT TEMPORARY ON DATABASE postgres TO airflow_fdw;
            CREATE EXTENSION oracle_fdw;
            CREATE SERVER "read" FOREIGN DATA WRAPPER oracle_fdw OPTIONS (dbserver 'test');
            CREATE SERVER "write" FOREIGN DATA WRAPPER oracle_fdw OPTIONS (dbserver 'test');
            CREATE SERVER other FOREIGN DATA WRAPPER oracle_fdw OPTIONS (dbserver 'test');
            GRANT USAGE ON FOREIGN SERVER "read", "write" TO airflow_fdw;
            -- Только тестовые реквизиты. Oracle при этих проверках не подключается.
            CREATE USER MAPPING FOR airflow_fdw SERVER "read" OPTIONS (user 'reader', password 'test');
            CREATE USER MAPPING FOR airflow_fdw SERVER "write" OPTIONS (user 'writer', password 'test');
            CREATE SCHEMA filter_crm AUTHORIZATION airflow_fdw;
            CREATE SCHEMA crm AUTHORIZATION airflow_fdw;
        """)
        if create:
            self.cur.execute("GRANT CREATE ON DATABASE postgres TO airflow_fdw")
        return self.login("airflow_fdw")

    def populate(self, cursor, *, prepared_binding=True):
        cursor.execute("""
            CREATE FOREIGN TABLE crm.destination (id int OPTIONS (key 'true'), label text)
                SERVER "write" OPTIONS (schema 'CRM', table 'DESTINATION');
            CREATE TABLE crm.source (id int, label text);
            INSERT INTO crm.source VALUES (1, 'one'), (2, 'two');
            CREATE VIEW crm.visible AS SELECT * FROM crm.source;
            INSERT INTO etl.table_config(id, direction, source, target, profile, load_mode, write_mode, delete_check_mode)
            VALUES ('crm__old', 'pg2oracle', 'crm.visible', 'crm.destination',
                    'State-replace', 'full', 'replace', 'none');
            INSERT INTO etl.run_log(id, status) VALUES ('crm__old', 'ok');
            INSERT INTO etl.table_state(id, last_run_id, last_watermark) VALUES ('crm__old', 1, '2026-01-02');
            INSERT INTO etl.oracle_bindings(id, target, server_name, remote_schema, remote_table)
            VALUES ('crm__old', 'crm.destination'::regclass, 'write', 'CRM', 'DESTINATION');
            GRANT USAGE ON SCHEMA etl TO outside;
            GRANT SELECT ON etl.table_config, etl.core_version TO outside;
            GRANT SELECT ON crm.source TO outside;
        """)
        if prepared_binding:
            cursor.execute("""UPDATE etl.oracle_bindings SET view_source='crm.visible'::regclass,
                              view_schema='crm', view_name='visible'""")

    def protected_state(self):
        return [self.rows(query) for query in (
            "SELECT c.xmin, to_jsonb(c) - ARRAY['registered_route','delete_check_strategy','oracle_bulk_delete'] FROM etl.table_config c",
            "SELECT xmin,* FROM etl.table_state",
            "SELECT xmin,* FROM etl.row_state",
            "SELECT xmin,* FROM etl.run_log",
            "SELECT id,target,server_name,remote_schema,remote_table FROM etl.oracle_bindings",
            "SELECT xmin,* FROM etl.oracle_policy",
            "SELECT last_value,is_called FROM etl.run_log_run_id_seq",
            "SELECT oid,relname,relacl FROM pg_class WHERE relnamespace IN ('etl'::regnamespace,'crm'::regnamespace)"
            " AND relname IN ('source','visible','destination','oracle_bindings','table_config','run_log') ORDER BY oid",
            "SELECT * FROM crm.source ORDER BY id",
            "SELECT oid,xmin,* FROM pg_user_mapping ORDER BY oid",
            "SELECT oid,xmin,* FROM pg_foreign_server ORDER BY oid",
            "SELECT oid,xmin,* FROM pg_default_acl ORDER BY oid",
        )]

    def assert_version(self):
        self.assertEqual(self.rows(VERSION), [(RELEASE, REVISION)])
        self.assertEqual(self.rows("SELECT owner_role FROM etl.core_version"), [("airflow_fdw",)])
        self.assertEqual(self.rows("""SELECT attname FROM pg_attribute WHERE attrelid='etl.core_version'::regclass
                   AND NOT attisdropped AND attnum>0 ORDER BY attnum"""), [
                       ("singleton",), ("release_version",), ("schema_revision",), ("installed_at",), ("owner_role",)
                   ])
        self.assertEqual(self.rows("SELECT revision FROM etl.schema_migrations ORDER BY revision"),
                         [(i,) for i in range(1, REVISION + 1)])

    def test_autonomous_and_psql_reinstall_filled_database(self):
        login = self.prepare()
        session = "SELECT session_user,current_user,current_setting('search_path'),current_setting('quote_all_identifiers')"
        login.execute("SET search_path=crm,pg_catalog; SET quote_all_identifiers=on")
        login.execute(session)
        initial = login.fetchone()
        login.execute("BEGIN")
        login.execute(_configured())
        login.execute(session)
        self.assertEqual(login.fetchone(), initial)
        login.execute("ROLLBACK")
        self.assertEqual(self.rows("SELECT to_regnamespace('etl') IS NULL"), [(True,)])
        login.execute(_configured())
        login.execute(session)
        self.assertEqual(login.fetchone(), initial)
        self.assert_version()
        self.populate(login)
        self.assertEqual(self.rows("SELECT oracle_bulk_delete FROM etl.table_config"), [(False,)])
        login.execute("""
            UPDATE etl.table_config SET oracle_bulk_delete=true;
            INSERT INTO etl.oracle_bulk_targets
            SELECT target, 1, repeat('0',64), 'test', 'PDB', 'CRM', 'DESTINATION', 2, 'TESTDB', 'WRITER', 3
            FROM etl.table_config WHERE id='crm__old';
        """)
        original = self.snapshot()
        preserved = self.protected_state()
        self.psql(quoted=True)
        login.execute(_configured())
        self.assertEqual(self.snapshot(), original)
        self.assertEqual(self.protected_state(), preserved)
        with self.assertRaisesRegex(psycopg2.Error, "Списки FDW"):
            login.execute(_configured(read_servers="[]"))
        self.assertEqual(self.snapshot(), original)
        self.psql(read_servers="[]")
        self.assertEqual(self.rows("SELECT read_servers FROM etl.oracle_policy"), [([],)])
        login.execute(_configured(allow_policy_change="true"))
        self.assertEqual(self.rows("SELECT read_servers FROM etl.oracle_policy"), [(["read"],)])
        self.assertEqual(self.rows("SELECT to_regrole('etl_owner'), to_regrole('etl_runner')"), [(None, None)])

    def test_install_with_quoted_login(self):
        self.prepare()
        self.cur.execute('ALTER ROLE airflow_fdw RENAME TO "ETL Owner"')
        login = self.login("ETL Owner")
        login.execute(_configured())
        self.psql(user="ETL Owner")
        login.execute("CREATE DOMAIN crm.text AS pg_catalog.text")
        login.execute("SET search_path = crm, pg_catalog")
        verify_owner(login, "ETL Owner")
        self.assertEqual(self.rows("SELECT owner_role FROM etl.core_version"), [("ETL Owner",)])

    def test_psql_install_in_prepared_schema_without_create(self):
        self.prepare(create=False)
        self.cur.execute("CREATE SCHEMA etl AUTHORIZATION airflow_fdw")
        self.psql(quoted=True)
        self.assert_version()

    def test_permissions_and_refuse_set_role(self):
        login = self.prepare(create=False)
        with self.assertRaisesRegex(psycopg2.Error, "CREATE на БД"):
            login.execute(_configured())
        self.cur.execute("REVOKE TEMPORARY ON DATABASE postgres FROM airflow_fdw")
        with self.assertRaisesRegex(psycopg2.Error, "TEMPORARY"):
            login.execute(_configured())
        self.cur.execute("GRANT TEMPORARY ON DATABASE postgres TO airflow_fdw")
        self.cur.execute("SET ROLE airflow_fdw")
        with self.assertRaisesRegex(psycopg2.Error, "непосредственно"):
            self.cur.execute(_configured())
        self.cur.execute("RESET ROLE")
        self.cur.execute("CREATE SCHEMA etl")
        with self.assertRaisesRegex(psycopg2.Error, "владельца схемы"):
            login.execute(_configured())

    def test_fdw_lists_and_grants_validated(self):
        login = self.prepare()
        with self.assertRaisesRegex(psycopg2.Error, "Заполните"):
            login.execute(SCRIPT)
        for read in (None, "null", "{}", "[null]", '[""]', '["read","read"]', '["missing"]', '["other"]'):
            with self.subTest(read=read), self.assertRaises(psycopg2.Error):
                login.execute(_configured(read_servers=read))
            self.assertEqual(self.rows("SELECT to_regnamespace('etl') IS NULL"), [(True,)])
        self.cur.execute('GRANT USAGE ON FOREIGN SERVER other TO airflow_fdw')
        with self.assertRaisesRegex(psycopg2.Error, "явный mapping"):
            login.execute(_configured(read_servers='["other"]'))
        with self.assertRaisesRegex(psycopg2.Error, "схему фильтров"):
            login.execute(_configured(filter_schemas='["missing"]'))
        for option in ("etl_owner", "etl_runner", "single_user_mode", "allow_role_change"):
            with self.subTest(option=option), self.assertRaises(subprocess.CalledProcessError) as error:
                self.psql(**{option: "false"})
            self.assertIn("запрещены", error.exception.stderr)
            self.assertEqual(self.rows("SELECT to_regnamespace('etl') IS NULL"), [(True,)])

    def test_defaults_public_and_other_role_privileges(self):
        login = self.prepare()
        self.cur.execute("""
            CREATE SCHEMA etl AUTHORIZATION airflow_fdw;
            ALTER DEFAULT PRIVILEGES FOR ROLE airflow_fdw GRANT ALL ON TABLES TO PUBLIC;
            ALTER DEFAULT PRIVILEGES FOR ROLE airflow_fdw GRANT ALL ON SEQUENCES TO PUBLIC;
            ALTER DEFAULT PRIVILEGES FOR ROLE airflow_fdw IN SCHEMA etl GRANT UPDATE ON TABLES TO outside;
        """)
        with self.assertRaisesRegex(psycopg2.Error, "доступ к таблицам версий"):
            login.execute(_configured())
        self.assertEqual(self.rows("SELECT to_regclass('etl.core_version') IS NULL"), [(True,)])
        self.cur.execute("ALTER DEFAULT PRIVILEGES FOR ROLE airflow_fdw IN SCHEMA etl REVOKE UPDATE ON TABLES FROM outside")
        defaults = self.rows("SELECT oid,xmin,* FROM pg_default_acl ORDER BY oid")
        self.psql()
        self.populate(login)
        self.psql()
        self.assertEqual(self.rows("SELECT oid,xmin,* FROM pg_default_acl ORDER BY oid"), defaults)
        self.assertEqual(self.rows("""
            SELECT NOT has_schema_privilege('public','etl','USAGE'),
                   NOT has_table_privilege('public','etl.table_config','SELECT'),
                   NOT has_function_privilege('public','etl.load(text,text,text,text)','EXECUTE'),
                   NOT has_sequence_privilege('public','etl.run_log_run_id_seq','USAGE'),
                   NOT has_function_privilege('outside','etl.load(text,text,text,text)','EXECUTE'),
                   has_table_privilege('outside','etl.table_config','SELECT'),
                   has_table_privilege('outside','etl.core_version','SELECT')
        """), [(True,) * 7])
        self.assertEqual(self.rows("""
            SELECT proname FROM pg_proc WHERE pronamespace='etl'::regnamespace AND (
                proowner <> 'airflow_fdw'::regrole
                OR prosecdef <> (proname IN ('load','retention_batch','log_load_error'))
                OR (proname <> 'retention' AND NOT coalesce('search_path=pg_catalog, pg_temp'=ANY(proconfig), false))
            )
        """), [])

    def test_installation_lock_and_corrupt_history_or_owner(self):
        login = self.prepare()
        login.execute(_configured())
        initial = self.snapshot()
        login.execute("BEGIN")
        login.execute(_configured())
        with self.assertRaises(subprocess.CalledProcessError) as error:
            self.psql()
        self.assertIn("уже выполняется установка", error.exception.stderr)
        login.execute("COMMIT")
        for statement, message in (
            ("UPDATE etl.core_version SET schema_revision=schema_revision+1", "Понижение версии"),
            (f"UPDATE etl.core_version SET release_version='{NEXT_MAJOR}.0.0'", "Понижение версии"),
            ("DELETE FROM etl.schema_migrations", "История миграций"),
            ("DELETE FROM etl.core_version", "Повреждена запись"),
            ("UPDATE etl.core_version SET owner_role='outside'", "Владелец в etl.core_version"),
            (f"UPDATE etl.schema_migrations SET release_version='{NEXT_MAJOR}.0.0'", "Версия выпуска в истории"),
            ("UPDATE etl.schema_migrations SET checksum=repeat('0',64)", "контрольную сумму"),
            ("DROP TABLE etl.core_version", "Повреждены таблицы"),
            ("ALTER TABLE etl.row_state DROP COLUMN last_seen_load", "Несовместимая структура"),
            ("ALTER TABLE etl.run_log ALTER steps SET DEFAULT '[]'", "Несовместимая структура"),
            ("ALTER TABLE etl.run_log ALTER steps SET NOT NULL", "Несовместимая структура"),
            ("ALTER TABLE etl.load_activity DROP CONSTRAINT load_activity_pkey", "Несовместимая структура"),
            ("INSERT INTO etl.load_activity VALUES (true)", "должна быть пустой"),
            ("GRANT SELECT(step_name) ON etl.load_progress TO outside", "мониторинга"),
            ("GRANT UPDATE(checksum) ON etl.schema_migrations TO outside", "доступ к таблицам версий"),
            ("GRANT UPDATE(pdb_name) ON etl.oracle_server_identity TO outside", "подтверждённых серверов"),
            ("GRANT UPDATE(object_id) ON etl.oracle_bulk_targets TO outside", "выделенных целей"),
            ("ALTER TABLE etl.oracle_bulk_targets DROP CONSTRAINT oracle_bulk_targets_physical_key",
             "Несовместимая структура"),
            ("ALTER TABLE etl.table_config ALTER enabled SET DEFAULT false", "Несовместимая структура"),
            ("ALTER TABLE etl.oracle_bindings ALTER target DROP NOT NULL", "Несовместимая структура"),
        ):
            with self.subTest(statement=statement):
                login.execute("BEGIN")
                login.execute(statement)
                with self.assertRaisesRegex(psycopg2.Error, message):
                    login.execute(_configured())
                login.execute("ROLLBACK")
                self.assertEqual(self.snapshot(), initial)

    def test_runtime_refuses_revoked_rights_and_wrong_owner(self):
        login = self.prepare()
        login.execute(_configured())
        self.assertIsNotNone(verify_owner(login, "airflow_fdw"))
        for statement in (
            "REVOKE EXECUTE ON PROCEDURE etl.load(text,text,text,text) FROM airflow_fdw",
            "REVOKE EXECUTE ON PROCEDURE etl.retention(text) FROM airflow_fdw",
            "REVOKE EXECUTE ON FUNCTION etl.retention_batch(text,timestamptz,text) FROM airflow_fdw",
            "REVOKE EXECUTE ON PROCEDURE etl.log_load_error(text,timestamptz,text,text,text,text) FROM airflow_fdw",
            "REVOKE SELECT ON etl.core_version FROM airflow_fdw",
            "REVOKE TEMPORARY ON DATABASE postgres FROM airflow_fdw",
            "UPDATE etl.core_version SET owner_role='outside'",
            "UPDATE etl.core_version SET release_version='0.7.0', schema_revision=5",
            "ALTER TABLE etl.table_config OWNER TO outside",
        ):
            with self.subTest(statement=statement):
                self.cur.execute("BEGIN")
                try:
                    self.cur.execute(statement)
                    # DDL блокирует чтение объекта из другого сеанса.
                    self.cur.execute("SET LOCAL ROLE airflow_fdw")
                    with self.assertRaises(PolicyError):
                        verify_owner(self.cur, "airflow_fdw")
                finally:
                    self.cur.execute("ROLLBACK")
        self.assertIsNotNone(verify_owner(login, "airflow_fdw"))

    def test_upgrade_from_060(self):
        self.upgrade(self.reference("v0.6.0"), ("0.6.0", 4))

    def test_upgrade_from_070(self):
        source = os.getenv("ETL_PREVIOUS_INSTALL_SQL")
        if source:
            script = Path(source).read_text(encoding="utf-8")
        else:
            fixture = ROOT / "tests/fixtures/releases/install-0.7.0.sql.gz"
            data = gzip.decompress(fixture.read_bytes())
            self.assertEqual(sha256(data).hexdigest(), "2a1ec58d737c8ca33c9c05d92bfe08e6b11c4e1a4292b535a16e0859ece2e122")
            script = data.decode("utf-8")
        self.upgrade(script, ("0.7.0", 5))

    def test_old_split_is_untouched(self):
        legacy_options = dict(etl_owner="etl_owner", etl_runner="etl_runner")
        self.cur.execute(_configured(self.reference("v0.6.0"), **legacy_options))
        self.cur.execute("ALTER ROLE etl_owner LOGIN; GRANT TEMPORARY ON DATABASE postgres TO etl_owner")
        before = self.snapshot()
        with self.assertRaisesRegex(psycopg2.Error, "Для split нужна"):
            self.login("etl_owner").execute(_configured())
        self.assertEqual(self.snapshot(), before)

    def test_old_single_with_ambiguous_owner_is_untouched(self):
        login = self.prepare()
        login.execute(_configured(self.reference("v0.6.0"), **LEGACY_SINGLE))
        before = self.snapshot()
        with self.assertRaisesRegex(psycopg2.Error, "владельца схемы"):
            self.login("outside").execute(_configured())
        self.assertEqual(self.snapshot(), before)
        self.cur.execute("UPDATE etl.core_version SET owner_role='outside',runner_role='outside'")
        before = self.snapshot()
        with self.assertRaisesRegex(psycopg2.Error, "текущим владельцем"):
            login.execute(_configured())
        self.assertEqual(self.snapshot(), before)

    @staticmethod
    def reference(release):
        return subprocess.check_output(["git", "show", f"{release}:etl/sql/install.sql"], cwd=ROOT, text=True)

    def upgrade(self, old, version):
        login = self.prepare()
        login.execute(_configured(old, **LEGACY_SINGLE))
        self.assertEqual(self.rows(VERSION), [version])
        self.populate(login, prepared_binding=version[1] == 5)
        original = self.snapshot()
        preserved = self.protected_state()
        history = self.rows("SELECT xmin,* FROM etl.schema_migrations ORDER BY revision")
        # При переходе новые таблицы наследуют текущие выдачи по умолчанию.
        if version[1] == 5:
            self.cur.execute("ALTER DEFAULT PRIVILEGES FOR ROLE airflow_fdw IN SCHEMA etl "
                             "GRANT UPDATE ON TABLES TO outside")
            with self.assertRaisesRegex(psycopg2.Error, "подтверждённых серверов"):
                login.execute(_configured())
            self.assertEqual(self.snapshot(), original)
            self.cur.execute("ALTER DEFAULT PRIVILEGES FOR ROLE airflow_fdw IN SCHEMA etl "
                             "REVOKE UPDATE ON TABLES FROM outside")
        # Ошибка в конце установки проверяет откат схемы и истории миграций.
        with self.assertRaises(subprocess.CalledProcessError) as error:
            self.psql(after="SELECT 1/0")
        self.assertIn("division by zero", error.exception.stderr)
        self.assertEqual(self.snapshot(), original)
        self.assertEqual(self.protected_state(), preserved)
        self.psql()
        self.assert_version()
        self.assertEqual(self.rows("SELECT xmin,* FROM etl.schema_migrations ORDER BY revision")[:version[1]], history)
        self.assertEqual(self.protected_state(), preserved)
        self.assertEqual(self.rows("SELECT oracle_bulk_delete FROM etl.table_config"), [(False,)])
        self.assertEqual(self.rows("SELECT count(*) FROM etl.oracle_bulk_targets"), [(0,)])
        self.assertEqual(self.rows("SELECT view_source='crm.visible'::regclass,view_schema,view_name FROM etl.oracle_bindings"),
                         [(True, "crm", "visible")])
        upgraded = self.snapshot()
        login.execute(_configured())
        self.assertEqual(self.snapshot(), upgraded)


if __name__ == "__main__":
    unittest.main(verbosity=2)
