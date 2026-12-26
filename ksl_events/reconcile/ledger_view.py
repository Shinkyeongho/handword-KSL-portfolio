"""대사에 필요한 원장 쪽 자료를 읽습니다."""
import json

from .loader import CONFLICTS
from .loader_process import LEDGER, STAGING


class LedgerView:
    def __init__(self, database):
        self.database = database

    def create_collections(self):
        """이벤트 ID는 _id라서 따로 인덱스가 필요 없습니다."""
        for name in (LEDGER, STAGING):
            self.database[name].create_index("offset")

    def positions(self):
        fields = {"payload_sha256": 1, "partition": 1, "offset": 1}
        return {row["_id"]: dict(sha256=row["payload_sha256"], partition=row["partition"], offset=row["offset"])
                for row in self.database[LEDGER].find({}, fields)}

    def events(self):
        return [json.loads(row["payload"]) for row in self.database[LEDGER].find({}, {"payload": 1})]

    def other_targets(self):
        """원장 기록이 있으면 안 되는 컬렉션과 거기에 있는 이벤트 ID입니다."""
        return {STAGING: {row["_id"] for row in self.database[STAGING].find({}, {"_id": 1})}}

    def conflict_rows(self):
        return self.database[CONFLICTS].count_documents({})
