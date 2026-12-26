"""POST /v1/events를 대신하는 코드입니다. 실제 HTTP 서버가 아니라 같은 입력 검사기를 씁니다."""

from ..contract.batch import validate_batch
from ..contract.errors import Invalid
from .fixtures import events_of, to_bytes

ACCEPTED = 202
REFUSED = 422


class AcceptStandIn:
    """배치의 모든 이벤트를 Kafka가 받은 뒤에만 202로 답하고, 이벤트마다 위치와 내용 해시를 남깁니다."""

    def __init__(self, producer, topic):
        self.producer = producer
        self.topic = topic
        self.seen = {}
        self.log, self.responses = [], []

    def accept(self, batch_id, raw):
        try:
            checked = validate_batch(raw, self.seen)
        except Invalid as error:
            self.responses.append(dict(batch_id=batch_id, status=REFUSED, code=error.code, field=error.field))
            return REFUSED
        for result, sent in zip(checked["events"], self._publish(events_of(raw))):
            self.log.append(dict(batch_id=batch_id, event_id=result["event_id"], sha256=result["sha256"],
                                 status=result["status"], partition=sent.partition, offset=sent.offset))
        self.responses.append(dict(batch_id=batch_id, status=ACCEPTED, counts=checked["counts"]))
        return ACCEPTED

    def _publish(self, events):
        """사용자를 키로 써서 한 사람의 이벤트를 같은 파티션에 순서대로 둡니다."""
        waiting = [self.producer.send(self.topic, key=event["user_id"].encode("utf-8"), value=to_bytes(event),
                                      headers=[("event_id", event["event_id"].encode("ascii"))])
                   for event in events]
        self.producer.flush()
        return [future.get(timeout=30) for future in waiting]

    def publish_unaccepted(self, event):
        """수락 기록을 남기지 않고 Kafka에 바로 씁니다. 대사가 이런 기록을 찾는지 보려고 넣습니다."""
        future = self.producer.send(self.topic, key=event["user_id"].encode("utf-8"), value=to_bytes(event))
        return future.get(timeout=30)
