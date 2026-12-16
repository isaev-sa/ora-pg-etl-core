# Р10.12 · Граница хранения после последней порции

Дополнение к [сквозным проверкам](r10-12.md#5-очистка-и-изоляция-отказов).
На входе `4774602bf371fbf54e382552086ae66d931217f5` проверка сверяла
ключи при ожидании последней порции и печатала их после завершения CALL.
Теперь [тест](../integration/r10_12_retention.py) сверяет остаток также
после завершения обеих задач. Изменений поставки, SQL и данных предыдущих
протоколов нет. Версия [тестового комплекта extended](r10-12.md)
`e9e3548031916c0d1045aa4970db082370147b0452b4671cef9bb7bb10f74c26`.
SHA-256 его манифеста
`a55cfeacf44e796d3eb1379e328291800ff8329096c88028bce921495ddc93f8`.

## Воспроизведение

Повторите [подготовку 12](r10-12.md#воспроизведение) с новыми томами
до `r10_12_lab.py prepare` включительно. Использованы по очереди
`orar1012edge` и `orar1012edge2`, порты 15444/11544/18044, сеть
10.241.44.0/24. Общий экземпляр подготовленного дерева прошёл проверку
контрольных сумм. PostgreSQL 17.5, Oracle XE 21.3, Airflow 2.9.3 LocalExecutor.
Доступ к образу 19c по-прежнему отсутствует.

```bash
set -eo pipefail
python3 -u tests/integration/r10_12_lab.py extended
PYTHONPATH=tests/integration python3 -u - <<'PY'
from r10_12_e2e import _serialized, admin, manual, CRM, PAYMENTS, pg
from r10_12_lab import check_context
check_context()
_serialized(extended=True)
assert pg("analytics", "SELECT has_table_privilege('etl_owner','billing.payments','DELETE')") == "f"
pg("analytics","GRANT DELETE ON billing.payments TO etl_owner")
for project, groups in (("crm",1), ("billing",2)):
    admin(project, "apply", ["committed"] * groups)
manual(CRM)
manual(PAYMENTS)
PY
python3 -u tests/integration/r10_12_retention.py
```

Отрицательная проба скрывает ключ 6 только от последнего чтения
тестом. СУБД и планировщик выполняют тот же сценарий. Ожидается отказ
проверки с ключами 7 и 8 и восстановление исходных данных в finally.

```bash
PYTHONPATH=tests/integration python3 -u - <<'PY'
import r10_12_retention as test
from unittest.mock import patch
test.check_context()
completed = False
finish, rows = test.finish, test._rows

def observe(*args, **kwargs):
    global completed
    result = finish(*args, **kwargs)
    completed = True
    return result

def without_boundary():
    actual = rows()
    if not completed:
        return actual
    assert actual == [6, 7, 8]
    print("observed", actual)
    return actual[1:]

with patch.object(test, "finish", observe), patch.object(test, "_rows", without_boundary):
    try:
        test.retention()
    except AssertionError as error:
        assert completed and error.args == ([7, 8],), error
        print("rejected", error.args[0])
    else:
        raise AssertionError("Ожидался отказ при потере граничной строки")
assert rows() == [1, 2]
PY
docker compose exec -T postgres psql -XqAt -v ON_ERROR_STOP=1 -U postgres -d analytics \
    -c "REVOKE DELETE ON billing.payments FROM etl_owner; SELECT has_table_privilege('etl_owner','billing.payments','DELETE');"
python3 tests/integration/r10_12_evidence.py >test-results/retention-runs.csv
```

Проверьте время и результат каждой попытки. Сохраните наблюдения,
затем снимите только собственный проект по [инструкции 12](r10-12.md#воспроизведение).

## Наблюдения

На каждом стенде в DEV было 8 DagRun и 12 попыток. Все задачи
выполнились по одному разу (попытка 1). При подготовке четыре
запуска завершились успешно. В таблице приведены их run_id Airflow.

| dag_id | Действие | orar1012edge | orar1012edge2 |
|---|---|---|---|
| `ora_pg_etl_admin` | apply CRM в dwh | `manual__8d8151cce8744e77ac4cafc5ee81ba5b` | `manual__c4e5b75f4c984447837efd8930f0424a` |
| `ora_pg_etl_admin` | apply Billing в dwh и analytics | `manual__d4a6752e384646ef9e937f02ca299510` | `manual__5996ec753716405c910db24acb396638` |
| `crm_load_clients` | `crm__clients` в dwh | `manual__d3d1d4ecaffb4bf0b5f87fa974c51e3c` | `manual__ae285dc8a64341e0b859d439648c544b` |
| `billing_load_payments` | `billing__payments` в analytics | `manual__001cf18dab4b4b6b9ef1d3fd513d5334` | `manual__e51ee1a5b48e4fe89e6c5037400b820e` |

Затем на каждом стенде четыре раза запустили `ora_pg_etl_retention`.
Каждый запуск включал `clean_crm__clients` и `clean_billing__payments`
для тех же потоков и БД. Обе задачи завершились успешно, кроме
ожидаемых отказов CRM с кодом 23503. При каждом таком отказе
Billing завершился успешно, а общий DagRun получил статус failed.
Записей ETL у apply и очистки нет.

* На первом стенде `manual__d8e5d611bf494093a035e2c8653ebf2d`
  с порогом 13 декабря 2026 12:50:56.373911 UTC дал порции 2/2/1/0.
  XID 1691, 1693, 1697. Сразу перед нулевой порцией и по окончании
  сохранились ключ 6 ровно на границе, более свежий 7 и 8 с NULL.
  В `manual__e50cec4200df4b8ab2bbab315b45d32c` отказ на внешнем
  ключе 23503 сохранил 3–8. При последующем вызове после
  ожидания общей блокировки порог сдвинулся, остались 7 и 8. Набор вернул 0.
  В отрицательной пробе `manual__9ef3d644a1ca4ee98a70ac8e79950615`
  подстановка вызвала ожидаемый AssertionError, фикстуры восстановлены.
* Отдельная выгрузка первого стенда вернула 1 при проверке интервалов.
  В задаче CRM для ожидания общей блокировки
  `manual__d669d99288d247f4ade6d304a7b69e9b` метки Airflow
  12:51:17.075090 → 12:51:16.968906 UTC идут в обратном порядке.
  Результат измерения времени не засчитан. Повтор проведён на новых томах.
* Во втором прогоне `manual__02edeca7041a492a99d8d90350927258`
  с порогом 13 декабря 2026 12:55:16.424707 UTC дал 2/2/1/0,
  XID 1699, 1704, 1706 и остаток 6–8 после CALL. На внешнем ключе
  `manual__1749466e743c42d9a2be35e18a995935` ожидаемо завершился
  с ошибкой CRM 23503 и успехом Billing, сохранились ключи 3–8.
  После ожидания `manual__a453aec9ddcf40ee9221559ed31aed1e` успешен,
  остались 7 и 8. В `manual__588e170b82ff4c348a22793ea3b3c63b` обе
  задачи успешны. Контрольный сеанс увидел 6–8. Тест обнаружил
  подмену результата на 7–8 и восстановил 1 и 2.
* На втором стенде выгрузка прошла без исключений по времени.
  На обоих стендах в dwh для `crm__clients` и analytics для `billing__payments`
  осталось по одной записи ok (run_id 1, счётчики 2/0/0/0).
  Очистка не изменила watermark и журнал. На обоих стендах проверены
  отзыв DELETE, отсутствие снятых пауз, активных задач, XCom, ошибок
  импорта и признаков сверки. Проекты сняты вместе с томами.

Проверенный файл после дополнения, SHA-256

```text
f18ccf6a9acb3ddd9ed1cbdeed5f975c1e1d58a49dfd0007f0a6ef4313fed89f  tests/integration/r10_12_retention.py
```
