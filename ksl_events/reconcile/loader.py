"""Kafka의 기록을 Spark로 읽어 MongoDB 원장에 넣습니다.

원장의 _id는 event_id입니다. 같은 ID가 다시 오면 덮어쓰지 않고, 내용이 같으면 중복으로 세고
다르면 load_conflicts에 남깁니다. skip과 wrong_target은 실험에서 문제를 일부러 넣을 때만 씁니다.
"""
from collections import Counter
from dataclasses import asdict, dataclass
import json
from pathlib import Path

from ..contract.fingerprint import fingerprint

CONFLICTS = "load_conflicts"
COUNTERS = ("read", "dropped_injected", "inserted_ledger", "inserted_wrong_target",
            "duplicate_same_content", "duplicate_conflict")


@dataclass(frozen=True)
class LoadPlan:
    """위치 목록은 [[파티션, 오프셋], …]입니다. only가 없으면 토픽 전체를 읽습니다."""
    label: str
    topic: str
    broker: str
    mongo: str
    database: str
    ledger: str
    wrong_collection: str
    output: str
    only: list = None
    skip: list = None
    wrong_target: list = None

    def to_json(self):
        return {name: value for name, value in asdict(self).items() if value is not None}


class LedgerWriter:
    """기록 하나를 어디에 넣을지 정해 넣고, 무엇을 했는지 셉니다."""

    def __init__(self, database, plan):
        self.database = database
        self.plan = plan
        self.only = None if plan.only is None else _positions(plan.only)
        self.skip = _positions(plan.skip or [])
        self.wrong_target = _positions(plan.wrong_target or [])
        self.stats = Counter()

    def write(self, row):
        place = (row.partition, row.offset)
        if self.only is not None and place not in self.only:
            return
        self.stats["read"] += 1
        if place in self.skip:
            self.stats["dropped_injected"] += 1
        elif place in self.wrong_target:
            self._insert(row, self.plan.wrong_collection, "inserted_wrong_target")
        else:
            self._insert(row, self.plan.ledger, "inserted_ledger")

    def _insert(self, row, collection, counter):
        from pymongo.errors import DuplicateKeyError
        event_id = json.loads(row.value)["event_id"]
        digest = fingerprint(json.loads(row.value))
        try:
            self.database[collection].insert_one(dict(
                _id=event_id, topic=self.plan.topic, partition=row.partition, offset=row.offset,
                payload=row.value, payload_sha256=digest, loaded_by=self.plan.label))
            self.stats[counter] += 1
        except DuplicateKeyError:
            stored = self.database[collection].find_one({"_id": event_id}, {"payload_sha256": 1})["payload_sha256"]
            self._count_duplicate(row, event_id, digest, stored)

    def _count_duplicate(self, row, event_id, digest, stored):
        if stored == digest:
            self.stats["duplicate_same_content"] += 1
            return
        self.stats["duplicate_conflict"] += 1
        self.database[CONFLICTS].insert_one(dict(
            event_id=event_id, partition=row.partition, offset=row.offset,
            payload_sha256=digest, ledger_sha256=stored, loaded_by=self.plan.label))


def _positions(places):
    return {tuple(place) for place in places}


def partition_writer(plan):
    """Spark 파티션마다 실행할 함수입니다. Kafka 파티션 하나의 기록이 오프셋 순서로 들어옵니다."""
    def write(rows):
        from ..services.mongo import connect
        with connect(plan.mongo) as client:
            writer = LedgerWriter(client[plan.database], plan)
            for row in rows:
                writer.write(row)
        yield dict(writer.stats)
    return write


def load(plan):
    """적재하고 건수를 plan.output에 저장합니다."""
    from ..services.spark import local_session, read_topic
    spark = local_session()
    try:
        records = read_topic(spark, plan.broker, plan.topic).selectExpr(
            "partition", "offset", "CAST(value AS STRING) AS value").rdd
        partitions = records.getNumPartitions()
        totals = Counter()
        for stats in records.mapPartitions(partition_writer(plan)).collect():
            totals.update(stats)
    finally:
        spark.stop()
    result = dict(label=plan.label, spark_partitions=partitions, **{name: totals[name] for name in COUNTERS})
    Path(plan.output).write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    return result
