FROM apache/airflow:2.9.3-python3.11
COPY requirements.txt dist/*.whl /tmp/admin-build/
# В образе Airflow сам установлен в venv. Добавляем его после собственных
# пакетов admin, чтобы оба процесса видели один Airflow и разные драйверы.
RUN python -m venv --without-pip /opt/airflow/admin \
    && site_dir=/opt/airflow/admin/lib/python3.11/site-packages \
    && python -m pip install --no-deps --no-index --find-links=/tmp/admin-build \
       --target "$site_dir" --require-hashes -r /tmp/admin-build/requirements.txt \
    && python -c 'import sysconfig; print(sysconfig.get_path("purelib"))' > "$site_dir/airflow.pth" \
    && /opt/airflow/admin/bin/python -c 'import airflow, pglast, psycopg2; from airflow.providers.postgres.hooks.postgres import PostgresHook' \
    && python -c 'import importlib.util; assert importlib.util.find_spec("pglast") is None'
