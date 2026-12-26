"""수락 기록을 이벤트 ID와 Kafka 위치로 찾습니다.

- 이벤트 ID: 어느 이벤트인지 구분합니다. 내용 해시가 같으면 같은 이벤트입니다.
- 위치(파티션, 오프셋): Kafka의 어느 기록인지 구분합니다.
- 재전송: 한 이벤트 ID가 같은 내용으로 두 번 이상 수락된 것입니다.
"""
from collections import defaultdict


def position(row):
    return row["partition"], row["offset"]


class AcceptLog:
    """rows는 수락한 전달 하나마다 {event_id, sha256, partition, offset, status}가 한 줄씩 있습니다."""

    def __init__(self, rows):
        self.rows = rows
        self.by_event = defaultdict(list)
        for row in rows:
            self.by_event[row["event_id"]].append(row)
        self.content = {event_id: self._only_content(event_id) for event_id in self.by_event}
        self.event_at = {position(row): row["event_id"] for row in rows}

    def _only_content(self, event_id):
        digests = {row["sha256"] for row in self.by_event[event_id]}
        if len(digests) != 1:
            raise ValueError(f"accept log holds two contents for {event_id}")
        return digests.pop()

    def __contains__(self, event_id):
        return event_id in self.content

    def first_position(self, event_id):
        """처음 수락한 위치입니다. 빠진 이벤트는 여기서 다시 읽습니다."""
        return position(self.by_event[event_id][0])

    def retransmitted(self):
        return [event_id for event_id, rows in self.by_event.items() if len(rows) > 1]
