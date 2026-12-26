"""정한 속도로 발행하면서 Kafka → Spark → MongoDB의 지연과 대기량을 잽니다."""
from dataclasses import dataclass
import json
import time
from uuid import uuid4

from ..checks import require
from ..services.kafka import create_topic, open_producer
from ..services.mongo import DURABLE, connect
from ..services.spark import cluster_session, running, stream_topic
from ..settings import COMPOSE, RUNTIME
from .latency import stage_p95
from .tracker import DeliveryTracker

WARMUP = "warmup"
DRAIN_TIMEOUT_SECONDS = 90
clock = time.perf_counter_ns


@dataclass(frozen=True)
class LoadPlan:
    total: int
    rate: int
    trigger_ms: int


class LedgerSink:
    """마이크로배치 하나를 MongoDB에 쓰고, 앞뒤 시각을 기록합니다. 같은 ID는 한 번만 들어갑니다."""

    def __init__(self, ledger, topic, tracker):
        self.ledger = ledger
        self.topic = topic
        self.tracker = tracker

    def write(self, batch, batch_id):
        from pymongo import UpdateOne
        rows = batch.collect()
        if not rows:
            return
        spark_ready = clock()
        require(all(row.event_id for row in rows), "a Kafka record has no event_id")
        self.ledger.bulk_write([
            UpdateOne({"_id": row.event_id},
                      {"$setOnInsert": {"topic": self.topic, "partition": row.partition, "offset": row.offset}},
                      upsert=True)
            for row in rows])
        self.tracker.record_written([row.event_id for row in rows], spark_ready, clock())


class LoadDrill:
    """발행 함수(publish)와 스트리밍 작업(query)을 밖에서 받습니다."""

    def __init__(self, plan, publish, query, tracker):
        self.plan = plan
        self.publish = publish
        self.query = query
        self.tracker = tracker

    def warm_up(self):
        """첫 배치에는 준비 시간이 섞이므로, 한 건을 먼저 보내고 측정에서 뺍니다."""
        self.publish(WARMUP)
        self.query.processAllAvailable()
        require(self.tracker.is_written(WARMUP), "the warmup event did not reach MongoDB")

    def publish_all(self):
        """발행이 느려져도 뒤의 발행 시각을 미루지 않습니다. 걸린 시간(초)을 돌려줍니다."""
        start = time.perf_counter()
        for index in range(self.plan.total):
            time.sleep(max(0, start + index / self.plan.rate - time.perf_counter()))
            event_id = f"load-{index:04d}"
            self.tracker.record_sent(event_id, *self.publish(event_id))
            if (index + 1) % self.plan.rate == 0:
                self.tracker.sample("load")
        return time.perf_counter() - start

    def drain(self):
        """모든 이벤트의 쓰기 확인을 받을 때까지 기다립니다."""
        deadline = time.monotonic() + DRAIN_TIMEOUT_SECONDS
        while self.tracker.sample("drain") > 0:
            if not self.query.isActive:
                raise RuntimeError(self.query.exception())
            if time.monotonic() >= deadline:
                raise TimeoutError("Some Kafka records did not reach MongoDB in time")
            time.sleep(1)
        self.query.processAllAvailable()


def timed_publisher(producer, topic):
    """event_id 하나를 보내고 (요청 직전, 발행 확인) 시각을 돌려주는 함수를 만듭니다."""
    def publish(event_id):
        payload = json.dumps({"event_id": event_id}).encode("utf-8")
        started = clock()
        producer.send(topic, partition=0, value=payload).get(timeout=15)
        return started, clock()
    return publish


def report(plan, samples, publish_seconds, peak_backlog):
    p95 = " ".join(f"{name}={value:.1f}" for name, value in stage_p95(samples).items())
    print(f"actual_publish_rate={plan.total / publish_seconds:.1f}/s peak_sampled_backlog={peak_backlog}")
    print(f"p95_ms {p95}")
    print(f"PASS: all {plan.total} measured events persisted")


def query_writer(spark, broker, topic, sink, trigger_ms):
    source = stream_topic(spark, broker, topic).selectExpr(
        "partition", "offset", "get_json_object(CAST(value AS STRING), '$.event_id') AS event_id")
    return (source.writeStream.foreachBatch(sink.write)
            .option("checkpointLocation", (RUNTIME / topic).as_uri())
            .trigger(processingTime=f"{trigger_ms} milliseconds"))


def run(plan, endpoints=COMPOSE):
    print(f"config: total={plan.total} target_rate={plan.rate}/s trigger_ms={plan.trigger_ms}", flush=True)
    run_id = uuid4().hex[:8]
    topic, database = f"mobile-load-{run_id}", f"sign_mobile_load_{run_id}"
    create_topic(endpoints.broker, topic)
    spark = cluster_session()
    spark.sparkContext.setLogLevel("WARN")
    tracker = DeliveryTracker()
    try:
        with connect(endpoints.mongo) as client:
            ledger = client[database].get_collection("events", write_concern=DURABLE)
            writer = query_writer(spark, endpoints.broker, topic, LedgerSink(ledger, topic, tracker), plan.trigger_ms)
            with running(writer.start()) as query:
                with open_producer(endpoints.broker) as producer:
                    drill = LoadDrill(plan, timed_publisher(producer, topic), query, tracker)
                    drill.warm_up()
                    print(f"topic={topic} database={database} warmup=done", flush=True)
                    publish_seconds = drill.publish_all()
                drill.drain()
                samples = tracker.samples()
                require(len(samples) == plan.total, "some events were not measured")
                stored = ledger.count_documents({"_id": {"$ne": WARMUP}})
                require(stored == plan.total, f"the ledger holds {stored} events instead of {plan.total}")
                report(plan, samples, publish_seconds, max(tracker.backlogs))
    finally:
        spark.stop()
