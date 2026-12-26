"""발행 확인과 MongoDB 쓰기 확인을 이벤트별로 기록합니다."""
from threading import Lock

from .latency import Sample


class DeliveryTracker:
    """발행하는 스레드와 Spark가 부르는 스레드가 함께 쓰므로, 잠근 뒤에 읽고 씁니다."""

    def __init__(self):
        self.lock = Lock()
        self.sent, self.written, self.backlogs = {}, {}, []

    def record_sent(self, event_id, started, kafka_ack):
        with self.lock:
            self.sent[event_id] = (started, kafka_ack)

    def record_written(self, event_ids, spark_ready, mongo_ack):
        """같은 이벤트가 다시 처리되면 처음 확인된 시각을 남깁니다."""
        with self.lock:
            for event_id in event_ids:
                self.written.setdefault(event_id, (spark_ready, mongo_ack))

    def is_written(self, event_id):
        with self.lock:
            return event_id in self.written

    def sample(self, phase):
        """발행은 확인됐지만 MongoDB 쓰기 확인을 기다리는 건수를 재고 출력합니다."""
        with self.lock:
            sent = len(self.sent)
            stored = sum(event_id in self.written for event_id in self.sent)
        self.backlogs.append(sent - stored)
        print(f"{phase}: sent={sent} stored={stored} backlog={sent - stored}", flush=True)
        return sent - stored

    def samples(self):
        with self.lock:
            return [Sample(*times, *self.written[event_id]) for event_id, times in self.sent.items()]
