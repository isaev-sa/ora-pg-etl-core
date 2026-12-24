CREATE FUNCTION pg_temp.etl_migration_004() RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $migration$
-- История шагов успешных загрузок и отдельный объект для наблюдения за вызовом
BEGIN
    -- У старых попыток нет измерений. Не переписываем журнал и не меняем run_id.
    ALTER TABLE etl.run_log ADD COLUMN steps jsonb;

    -- Для наблюдения нужен только OID объекта блокировки. Строки здесь не храним.
    CREATE TABLE etl.load_activity (singleton boolean PRIMARY KEY);
END;
$migration$;
