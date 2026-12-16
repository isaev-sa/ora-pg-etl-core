"""Признак сверки в БД метаданных Airflow. При импорте нет обращений к БД."""

from dataclasses import dataclass, field
from hashlib import sha256
import json
from uuid import uuid4


def variable_key(env: str, flow_id: str) -> str:
    """Возвращает ключ короче 250 символов даже для максимального id DAG."""
    pair = json.dumps([env, flow_id]).encode()
    return "etl_reconcile_" + sha256(pair).hexdigest()


def marker(env: str, flow_id: str, *, release_attempt: str | None = None):
    """Читает признак или снимает его для указанной попытки под блокировкой.

    При обычном чтении возвращает None только для отсутствующей записи.
    Ошибка метаданных, повреждение значения и несовпадение при снятии
    передаются вызывающему коду.
    """
    from airflow.models.variable import Variable
    from airflow.utils.session import create_session

    # Variable.get может вернуть default после сбоя backend или взять
    # кэшированное значение. Здесь важна именно запись в metastore.
    with create_session() as session:
        query = session.query(Variable).filter_by(key=variable_key(env, flow_id))
        if release_attempt is not None:
            query = query.with_for_update()
        row = query.one_or_none()
        if row is None and release_attempt is None:
            return None
        if row is None:
            raise ValueError("Признак уже отсутствует")
        value = json.loads(row.val)
        if (value["env"], value["flow_id"]) != (env, flow_id) or not value["attempt_id"]:
            raise ValueError("Повреждён признак сверки")
        if release_attempt is not None:
            if value["attempt_id"] != release_attempt:
                raise ValueError("Признак принадлежит другой попытке")
            session.delete(row)
        return value


@dataclass(frozen=True)
class Guard:
    """Один экземпляр на исполнение задачи, в том числе после очистки TaskInstance."""

    env: str
    flow_id: str
    run_id: str
    try_number: int
    attempt_id: str = field(default_factory=lambda: uuid4().hex, init=False)

    def pending(self) -> bool:
        """Проверяет наличие признака, передаёт сбои чтения вызывающему коду."""
        return marker(self.env, self.flow_id) is not None

    def hold(self, started_at, phase: str) -> None:
        """Фиксирует признак отдельно от загрузки. Конфликт ключа запрещает COMMIT."""
        from airflow.models.variable import Variable
        from airflow.utils.session import create_session

        value = dict(env=self.env, flow_id=self.flow_id, run_id=self.run_id,
                     try_number=self.try_number, attempt_id=self.attempt_id,
                     started_at=started_at.isoformat(), reason=f"{phase} не подтверждён")
        # Variable.set заменил бы чужой признак, появившийся за время CALL.
        with create_session() as session:
            session.add(Variable(key=variable_key(self.env, self.flow_id),
                                 val=json.dumps(value, ensure_ascii=False)))

    def release(self) -> None:
        """После успеха снимает только свой признак. При сбое передаёт исключение."""
        marker(self.env, self.flow_id, release_attempt=self.attempt_id)


if __name__ == "__main__":
    import argparse
    import os

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("flow_id")
    parser.add_argument("--release-attempt", help="Снять признак после сверки этой попытки")
    args = parser.parse_args()
    result = marker(os.environ["ETL_ENV"], args.flow_id, release_attempt=args.release_attempt)
    print(json.dumps(result, ensure_ascii=False))
