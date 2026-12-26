"""원장과 종류별 건수를 한 MongoDB 트랜잭션으로 저장합니다."""
import json

from ..checks import require
from ..services.mongo import DURABLE


class TransactionalLedger:
    """원장에 처음 들어간 이벤트만 건수에 더합니다.

    두 쓰기를 따로 하면 사이에서 실패했을 때 원장에는 있고 건수에는 없는 이벤트가 생깁니다.
    """

    def __init__(self, client, database):
        self.client = client
        self.ledger = client[database].create_collection("ledger")
        self.counts = client[database].create_collection("event_counts")

    def apply(self, rows):
        """새로 반영한 건수를 돌려줍니다."""
        with self.client.start_session() as session:
            return session.with_transaction(
                lambda active: sum(self._apply_row(row, active) for row in rows), write_concern=DURABLE)

    def _apply_row(self, row, session):
        event = json.loads(row.payload)
        key = {"_id": event["event_id"]}
        saved = self.ledger.update_one(
            key, {"$setOnInsert": {"payload": row.payload, "offset": row.offset}}, upsert=True, session=session)
        if saved.upserted_id is None:
            stored = self.ledger.find_one(key, session=session)["payload"]
            require(stored == row.payload, f"event {event['event_id']} was stored with other content")
            return False
        self.counts.update_one({"_id": event["event_type"]}, {"$inc": {"count": 1}}, upsert=True, session=session)
        return True

    def events(self):
        return {row["_id"]: json.loads(row["payload"]) for row in self.ledger.find()}

    def type_counts(self):
        return {row["_id"]: row["count"] for row in self.counts.find()}
