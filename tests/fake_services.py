"""Kafka와 MongoDB를 메모리에서 흉내 냅니다. 실험 코드가 쓰는 동작만 있습니다."""
from collections import Counter
from contextlib import contextmanager
import copy
import json
from types import SimpleNamespace

from pymongo.errors import DuplicateKeyError

from ksl_events.reconcile.fixtures import USERS, uid
from ksl_events.reconcile.loader import COUNTERS, LedgerWriter, LoadPlan
from ksl_events.reconcile.loader_process import LEDGER, STAGING

# 실제 Kafka가 키(user_id)의 해시로 고른 파티션입니다. 공개한 실행 요약과 위치까지 비교하려고 적어 둡니다.
PARTITION_OF_USER = dict(zip((uid("user", number) for number in range(USERS)), (2, 0, 1, 0, 1, 0, 0, 2, 2, 2)))


class FakeTopic:
    """발행기와 토픽 읽기를 함께 합니다."""

    def __init__(self, partitions=3):
        self.records = {number: [] for number in range(partitions)}

    def send(self, topic, key, value, headers=()):
        partition = PARTITION_OF_USER[key.decode("utf-8")]
        self.records[partition].append(value.decode("utf-8"))
        sent = SimpleNamespace(partition=partition, offset=len(self.records[partition]) - 1)
        return SimpleNamespace(get=lambda timeout: sent)

    def flush(self):
        """메모리에 바로 쓰므로 기다릴 것이 없습니다."""

    def end_offsets(self):
        return {partition: len(values) for partition, values in self.records.items()}

    def rows(self):
        return [SimpleNamespace(partition=partition, offset=offset, value=value)
                for partition, values in self.records.items() for offset, value in enumerate(values)]

    def read_all(self):
        return [(row.partition, row.offset, json.loads(row.value)) for row in self.rows()]


class FakeCollection:
    def __init__(self):
        self.documents = {}

    def create_index(self, field):
        """인덱스는 흉내 내지 않습니다."""

    def insert_one(self, document):
        key = document.get("_id", len(self.documents))
        if key in self.documents:
            raise DuplicateKeyError(f"duplicate key {key}")
        self.documents[key] = dict(document, _id=key)

    def update_one(self, query, change, upsert, session=None):
        created = query["_id"] not in self.documents
        if created and upsert:
            self.documents[query["_id"]] = {**query, **change.get("$setOnInsert", {})}
        for field, amount in change.get("$inc", {}).items():
            document = self.documents[query["_id"]]
            document[field] = document.get(field, 0) + amount
        return SimpleNamespace(upserted_id=query["_id"] if created else None)

    def find_one(self, query, fields=None, session=None):
        return self.documents.get(query["_id"])

    def find(self, query=None, fields=None):
        return list(self.documents.values())

    def count_documents(self, query):
        return len(self.documents)


class FakeDatabase(dict):
    def __missing__(self, name):
        self[name] = FakeCollection()
        return self[name]

    def create_collection(self, name):
        return self[name]


class FakeClient(dict):
    """트랜잭션 안에서 오류가 나면 DB를 시작 전으로 되돌립니다."""

    def __missing__(self, name):
        self[name] = FakeDatabase()
        return self[name]

    @contextmanager
    def start_session(self):
        yield SimpleNamespace(with_transaction=self._transaction)

    def _transaction(self, work, write_concern):
        before = copy.deepcopy({name: {key: rows.documents for key, rows in database.items()}
                                for name, database in self.items()})
        try:
            return work("session")
        except Exception:
            for name, database in self.items():
                for key, rows in database.items():
                    rows.documents = before[name].get(key, {})
            raise


class FakeLoader:
    """별도 프로세스와 Spark 대신, 실제 LedgerWriter로 메모리의 토픽을 읽습니다."""

    def __init__(self, topic, database):
        self.topic = topic
        self.database = database

    def load(self, label, **positions):
        plan = LoadPlan(label=label, topic="fake", broker="", mongo="", database="", ledger=LEDGER,
                        wrong_collection=STAGING, output="", **positions)
        writer = LedgerWriter(self.database, plan)
        for row in self.topic.rows():
            writer.write(row)
        totals = Counter(writer.stats)
        return dict(label=label, spark_partitions=len(self.topic.records),
                    **{name: totals[name] for name in COUNTERS})
