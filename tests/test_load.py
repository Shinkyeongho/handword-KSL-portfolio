"""지연과 대기량을 재는 코드입니다."""
import contextlib
import io
from types import SimpleNamespace
import unittest
from unittest import mock

from ksl_events.load.latency import Sample, p95_ms, stage_p95
from ksl_events.load.tracker import DeliveryTracker

from .support import needs

MS = 1_000_000


def quiet():
    return contextlib.redirect_stdout(io.StringIO())


class LatencyTest(unittest.TestCase):
    def test_p95_is_an_observed_value(self):
        self.assertEqual(p95_ms([number * MS for number in range(100, 0, -1)]), 95)
        self.assertEqual(p95_ms([number * MS for number in range(1, 22)]), 20)
        self.assertEqual(p95_ms([7 * MS]), 7)

    def test_stages_are_measured_between_the_right_points(self):
        self.assertEqual(stage_p95([Sample(10 * MS, 13 * MS, 30 * MS, 35 * MS)]), {
            "kafka_ack": 3, "send_to_spark_ready": 20, "spark_ready_to_mongo_ack": 5, "end_to_end": 25})


class TrackerTest(unittest.TestCase):
    def setUp(self):
        self.tracker = DeliveryTracker()

    def test_backlog_is_what_kafka_has_and_mongodb_does_not(self):
        for event_id in "abc":
            self.tracker.record_sent(event_id, 1, 2)
        self.tracker.record_written(["a", "warmup"], 3, 4)
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(self.tracker.sample("load"), 2)
        self.assertEqual(output.getvalue(), "load: sent=3 stored=1 backlog=2\n")
        self.assertEqual(self.tracker.backlogs, [2])

    def test_a_replayed_batch_keeps_the_first_time(self):
        self.tracker.record_sent("a", 1, 2)
        self.tracker.record_written(["a"], 3, 4)
        self.tracker.record_written(["a"], 30, 40)
        self.assertEqual(self.tracker.samples(), [Sample(1, 2, 3, 4)])


@needs("pymongo", "kafka")
class LoadDrillTest(unittest.TestCase):
    """멈춰 있는 시계를 써서 발행 간격을 정확히 확인합니다."""

    def setUp(self):
        from ksl_events.load import drill
        self.module = drill
        self.now = 0.0
        self.tracker = DeliveryTracker()
        self.published = []
        timer = SimpleNamespace(perf_counter=lambda: self.now, monotonic=lambda: self.now, sleep=self.sleep)
        patch = mock.patch.object(drill, "time", timer)
        patch.start()
        self.addCleanup(patch.stop)

    def sleep(self, seconds):
        self.now += seconds

    def drill(self, total, rate, publish_seconds=0.0, query=None):
        def publish(event_id):
            self.published.append((event_id, round(self.now, 3)))
            self.now += publish_seconds
            return 1, 2
        return self.module.LoadDrill(self.module.LoadPlan(total, rate, 100), publish, query, self.tracker)

    def test_events_are_sent_at_the_target_rate(self):
        with quiet():
            self.drill(total=5, rate=2).publish_all()
        self.assertEqual(self.published, [("load-0000", 0), ("load-0001", .5), ("load-0002", 1),
                                          ("load-0003", 1.5), ("load-0004", 2)])
        self.assertEqual(len(self.tracker.backlogs), 2)

    def test_a_slow_publish_does_not_shift_the_schedule(self):
        with quiet():
            seconds = self.drill(total=3, rate=2, publish_seconds=.2).publish_all()
        self.assertEqual([when for _, when in self.published], [0, .5, 1])
        self.assertAlmostEqual(seconds, 1.2)

    def test_warmup_is_not_measured(self):
        query = SimpleNamespace(processAllAvailable=lambda: self.tracker.record_written(["warmup"], 3, 4))
        self.drill(1, 1, query=query).warm_up()
        self.assertEqual((self.published, self.tracker.samples()), ([("warmup", 0)], []))
        with self.assertRaisesRegex(AssertionError, "warmup"):
            self.tracker = DeliveryTracker()
            self.drill(1, 1, query=SimpleNamespace(processAllAvailable=lambda: None)).warm_up()

    def test_drain_waits_for_every_event_but_not_forever(self):
        self.tracker.record_sent("a", 1, 2)
        query = SimpleNamespace(isActive=True, processAllAvailable=lambda: None, exception=lambda: "Spark 오류")
        with quiet(), self.assertRaises(TimeoutError):
            self.drill(1, 1, query=query).drain()
        self.assertGreaterEqual(self.now, 90)
        query.isActive = False
        with quiet(), self.assertRaisesRegex(RuntimeError, "Spark 오류"):
            self.drill(1, 1, query=query).drain()
        self.tracker.record_written(["a"], 3, 4)
        with quiet():
            self.drill(1, 1, query=query).drain()

    def test_sink_writes_each_event_once_and_records_the_time(self):
        written = []
        ledger = SimpleNamespace(bulk_write=written.extend)
        sink = self.module.LedgerSink(ledger, "topic", self.tracker)
        self.tracker.record_sent("a", 1, 2)
        rows = [SimpleNamespace(event_id="a", partition=0, offset=4)]
        with mock.patch.object(self.module, "clock", side_effect=[3, 4]):
            sink.write(SimpleNamespace(collect=lambda: rows), 0)
        sink.write(SimpleNamespace(collect=list), 1)
        from pymongo import UpdateOne
        self.assertEqual(written, [UpdateOne({"_id": "a"}, {"$setOnInsert": {
            "topic": "topic", "partition": 0, "offset": 4}}, upsert=True)])
        self.assertEqual(self.tracker.samples(), [Sample(1, 2, 3, 4)])


if __name__ == "__main__":
    unittest.main()
