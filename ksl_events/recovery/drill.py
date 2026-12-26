"""DB에 확정한 직후, 체크포인트를 남기기 전에 실패시키고 같은 체크포인트로 다시 실행합니다."""
from collections import Counter
import json
from uuid import uuid4

from ..checks import require
from ..services.kafka import create_topic, open_producer
from ..services.mongo import connect
from ..services.spark import cluster_session, running, stream_topic
from ..settings import COMPOSE, FIXTURE_BATCH, RUNTIME
from .ledger import TransactionalLedger

MARKER = "LAB_FAILURE_AFTER_DB_COMMIT"
QUERY_TIMEOUT_SECONDS = 120


def fail_after_commit():
    raise RuntimeError(MARKER)


def continue_normally():
    """아무 문제도 일으키지 않습니다."""


class RecoveryDrill:
    """원장, 스트림, 체크포인트를 밖에서 받습니다. after_commit으로 실패시킬 지점을 고릅니다."""

    def __init__(self, events, ledger, stream, checkpoint):
        self.events = events
        self.ledger = ledger
        self.stream = stream
        self.checkpoint = checkpoint

    def run(self):
        first_commit = self.checkpoint / "commits" / "0"
        self._expect_injected_failure()
        self.check_outputs()
        require(not first_commit.exists(), "the checkpoint was committed before the failure")
        print("after_failure: db_committed=True checkpoint_commit=False", flush=True)
        self._run_query(expected_new=0, after_commit=continue_normally)
        self.check_outputs()
        require(first_commit.exists(), "the replay did not commit its checkpoint")
        print("PASS: replay preserved the ledger and all 7 event-type counts", flush=True)

    def _expect_injected_failure(self):
        from pyspark.errors import StreamingQueryException
        try:
            self._run_query(expected_new=len(self.events), after_commit=fail_after_commit)
        except StreamingQueryException as error:
            if MARKER not in str(error):
                raise
        else:
            raise AssertionError("Expected the injected query failure")

    def _run_query(self, expected_new, after_commit):
        """토픽에 남은 기록을 모두 처리하고 끝나는 스트리밍 작업을 한 번 실행합니다."""
        def sink(batch, batch_id):
            self.write_batch(batch.collect(), batch_id, expected_new, after_commit)
        writer = (self.stream.writeStream.foreachBatch(sink)
                  .option("checkpointLocation", self.checkpoint.as_uri()).trigger(availableNow=True))
        with running(writer.start()) as query:
            if not query.awaitTermination(QUERY_TIMEOUT_SECONDS):
                raise TimeoutError("Recovery query did not finish")

    def write_batch(self, rows, batch_id, expected_new, after_commit):
        if not rows:
            return
        require(sorted(row.offset for row in rows) == list(range(len(self.events))),
                "the batch does not hold every offset exactly once")
        applied = self.ledger.apply(rows)
        print(f"batch={batch_id} read={len(rows)} applied={applied}", flush=True)
        require(applied == expected_new, f"applied {applied} events instead of {expected_new}")
        after_commit()

    def check_outputs(self):
        """원장의 본문과 종류별 건수가 보낸 이벤트와 같은지 봅니다."""
        require(self.ledger.events() == {event["event_id"]: event for event in self.events},
                "the ledger differs from the published events")
        require(self.ledger.type_counts() == dict(Counter(event["event_type"] for event in self.events)),
                "the event-type counts differ from the published events")


def publish(broker, topic, events):
    """Kafka가 받은 것을 한 건씩 확인하며 순서대로 보냅니다."""
    create_topic(broker, topic)
    with open_producer(broker) as producer:
        for event in events:
            producer.send(topic, partition=0, key=event["user_id"].encode(),
                          value=json.dumps(event).encode()).get(timeout=15)


def run(endpoints=COMPOSE):
    events = json.loads(FIXTURE_BATCH.read_text(encoding="utf-8"))["events"]
    run_id = uuid4().hex[:8]
    topic = f"ksl-recovery-{run_id}"
    publish(endpoints.broker, topic, events)
    print(f"scenario=db_commit_before_checkpoint topic={topic} events={len(events)}", flush=True)
    spark = cluster_session()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        with connect(endpoints.mongo) as client:
            ledger = TransactionalLedger(client, f"sign_public_recovery_{run_id}")
            stream = stream_topic(spark, endpoints.broker, topic).selectExpr(
                "offset", "CAST(value AS STRING) AS payload")
            RecoveryDrill(events, ledger, stream, RUNTIME / topic).run()
    finally:
        spark.stop()
