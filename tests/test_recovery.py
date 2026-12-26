"""DB 확정 뒤, 체크포인트 앞에서 실패했을 때의 재처리입니다."""
import contextlib
import io
import json
from pathlib import Path
import sys
import tempfile
from types import ModuleType, SimpleNamespace
import unittest
from unittest import mock
from urllib.parse import urlsplit
from urllib.request import url2pathname

from .support import fixture_events, needs


class QueryStopped(Exception):
    """pyspark의 StreamingQueryException을 대신합니다."""


class FakeStream:
    """배치가 끝까지 처리됐을 때만 체크포인트를 남기는 스트리밍 작업입니다."""

    def __init__(self, rows):
        self.rows = rows
        self.writeStream = self
        self.isActive = False

    def foreachBatch(self, sink):
        self.sink = sink
        return self

    def option(self, name, value):
        self.commit = Path(url2pathname(urlsplit(value).path)) / "commits/0"
        return self

    def trigger(self, availableNow):
        return self

    def start(self):
        return self

    def awaitTermination(self, seconds):
        try:
            self.sink(SimpleNamespace(collect=lambda: self.rows), 0)
        except RuntimeError as error:
            raise QueryStopped(str(error)) from error
        self.commit.parent.mkdir(parents=True, exist_ok=True)
        self.commit.touch()
        return True


@needs("pymongo", "kafka")
class RecoveryTest(unittest.TestCase):
    def setUp(self):
        from ksl_events.recovery.drill import RecoveryDrill
        from ksl_events.recovery.ledger import TransactionalLedger
        from .fake_services import FakeClient
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.events = fixture_events()
        self.rows = [SimpleNamespace(offset=offset, payload=json.dumps(event))
                     for offset, event in enumerate(self.events)]
        self.client = FakeClient()
        self.ledger = TransactionalLedger(self.client, "db")
        self.drill = RecoveryDrill(self.events, self.ledger, FakeStream(self.rows), Path(folder.name))
        errors = ModuleType("pyspark.errors")
        errors.StreamingQueryException = QueryStopped
        patch = mock.patch.dict(sys.modules, {"pyspark": ModuleType("pyspark"), "pyspark.errors": errors})
        patch.start()
        self.addCleanup(patch.stop)

    def run_drill(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.drill.run()
        return output.getvalue().splitlines()

    def test_second_run_reads_everything_and_adds_nothing(self):
        self.assertEqual(self.run_drill(), [
            "batch=0 read=10 applied=10", "after_failure: db_committed=True checkpoint_commit=False",
            "batch=0 read=10 applied=0", "PASS: replay preserved the ledger and all 7 event-type counts"])

    def test_counting_a_replayed_event_again_is_noticed(self):
        with mock.patch.object(self.ledger, "apply", side_effect=[10, 10]), \
                mock.patch.object(self.drill, "check_outputs"), self.assertRaises(AssertionError):
            self.run_drill()

    def test_other_failures_are_not_mistaken_for_the_injected_one(self):
        with mock.patch.object(self.ledger, "apply", side_effect=RuntimeError("other")), \
                self.assertRaisesRegex(QueryStopped, "other"):
            self.run_drill()

    def test_wrong_counts_and_contents_are_noticed(self):
        self.run_drill()
        self.client["db"]["event_counts"].documents["retry"]["count"] += 1
        with self.assertRaisesRegex(AssertionError, "counts"):
            self.drill.check_outputs()
        self.client["db"]["ledger"].documents.popitem()
        with self.assertRaisesRegex(AssertionError, "ledger"):
            self.drill.check_outputs()

    def test_checkpoint_must_not_exist_before_the_replay(self):
        """실패하기 전에 체크포인트가 남았다면 재처리를 시험한 것이 아닙니다."""
        commit = self.drill.checkpoint / "commits/0"
        commit.parent.mkdir()
        commit.touch()
        with self.assertRaisesRegex(AssertionError, "before the failure"):
            self.run_drill()

    def test_replay_must_leave_a_checkpoint(self):
        with mock.patch.object(Path, "touch"), self.assertRaisesRegex(AssertionError, "did not commit"):
            self.run_drill()

    def test_ledger_and_counts_are_rolled_back_together(self):
        """중간의 이벤트에서 실패하면 앞서 넣은 원장과 건수도 남지 않아야 합니다."""
        broken = [*self.rows[:3], SimpleNamespace(offset=3, payload="{")]
        with self.assertRaises(ValueError):
            self.ledger.apply(broken)
        self.assertEqual((self.ledger.events(), self.ledger.type_counts()), ({}, {}))

    def test_same_id_with_other_content_stops_the_batch(self):
        self.ledger.apply(self.rows)
        changed = json.dumps(dict(self.events[0], device="other"))
        with self.assertRaisesRegex(AssertionError, "other content"):
            self.ledger.apply([SimpleNamespace(offset=0, payload=changed)])


if __name__ == "__main__":
    unittest.main()
