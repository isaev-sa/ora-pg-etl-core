"""Проверка отказа init при совпадении имён серверов. Запуск из docker/."""

import argparse

from replace import execute, pg, prepare


def check_servers():
    """Одинаковые имена должны прервать init до изменения привязок и данных."""
    query = """
        SELECT s.srvname, f.ftrelid::regclass FROM pg_foreign_table f
        JOIN pg_foreign_server s ON s.oid=f.ftserver ORDER BY 1,2;
        SELECT row_to_json(c) FROM etl.table_config c ORDER BY id;
    """
    before = pg(query)
    error = execute("postgres", "bash", "-ec", """
        export WRITE_SERVER="$READ_SERVER"
        exec bash /docker-entrypoint-initdb.d/01_lab.sh
    """, failure=True)
    assert "READ_SERVER" in error and "WRITE_SERVER" in error, error
    error = execute("postgres", "bash", "-ec", """
        prefix=$(printf 's%.0s' {1..63})
        export READ_SERVER="${prefix}r" WRITE_SERVER="${prefix}w"
        exec bash /docker-entrypoint-initdb.d/01_lab.sh
    """, failure=True)
    assert "READ_SERVER" in error and "WRITE_SERVER" in error, error
    error = execute("postgres", "bash", "-ec", """
        export LAB_WRITER="$LAB_READER"
        exec bash /docker-entrypoint-initdb.d/01_lab.sh
    """, failure=True)
    assert "mappings oracle_fdw" in error, error
    assert pg(query) == before
    print("distinct FDW servers OK")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xe", action="store_true")
    prepare(parser.parse_args().xe)
    check_servers()
