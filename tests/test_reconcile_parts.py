"""대사 실험의 부품입니다: 수락, 넣을 문제 고르기, 원장 적재, 적재기 프로세스."""
import json
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

from ksl_events.contract.event import validate_event
from ksl_events.contract.fingerprint import fingerprint
from ksl_events.reconcile import loader_process
from ksl_events.reconcile.accept import AcceptStandIn
from ksl_events.reconcile.fixtures import build_batches, conflicting_copy, events_of
from ksl_events.reconcile.injection import altered_copy, plan_injection
from ksl_events.reconcile.loader import LedgerWriter, LoadPlan
from ksl_events.settings import Endpoints

from .support import needs

PLAN = dict(label="test", topic="topic", broker="kafka", mongo="mongo", database="db", ledger="ledger",
            wrong_collection="other", output="out.json")


def record(offset, event_id="a", **fields):
    return SimpleNamespace(partition=0, offset=offset, value=json.dumps(dict(event_id=event_id, **fields)))


@needs("pymongo")
class AcceptTest(unittest.TestCase):
    def setUp(self):
        from .fake_services import FakeTopic
        self.topic = FakeTopic()
        self.api = AcceptStandIn(self.topic, "topic")
        self.batch = build_batches()[0]

    def test_position_and_content_of_every_event_are_logged(self):
        self.assertEqual(self.api.accept("first", self.batch), 202)
        stored = {(row.partition, row.offset): json.loads(row.value) for row in self.topic.rows()}
        self.assertEqual(len(stored), len(events_of(self.batch)))
        for row in self.api.log:
            event = stored[row["partition"], row["offset"]]
            self.assertEqual((row["event_id"], row["sha256"]), (event["event_id"], fingerprint(event)))

    def test_conflicting_batch_is_refused_without_publishing(self):
        self.api.accept("first", self.batch)
        before = self.topic.end_offsets(), len(self.api.log)
        self.assertEqual(self.api.accept("conflict", conflicting_copy(self.batch)), 422)
        self.assertEqual((self.topic.end_offsets(), len(self.api.log)), before)
        self.assertEqual(self.api.responses[-1], dict(batch_id="conflict", status=422, code="EVENT_ID_CONFLICT",
                                                      field="events[0].event_id"))


class InjectionTest(unittest.TestCase):
    def test_chosen_events_do_not_overlap(self):
        """문제를 넣은 이벤트가 재전송이나 다시 읽는 구간과 겹치면 예상 건수가 어긋납니다."""
        rows = [dict(event_id=f"e{number:03d}", sha256="s", partition=number % 3, offset=number // 3, status="new")
                for number in range(150)]
        again = [dict(row, offset=row["offset"] + 50, status="retransmission") for row in rows[96:105]]
        plan = plan_injection(rows + again, altered_event_id="e001")
        chosen = [*plan.dropped, *plan.wrong_target]
        self.assertEqual((len(plan.dropped), len(plan.wrong_target), len(set(chosen))), (6, 5, 11))
        self.assertFalse(set(chosen) & ({row["event_id"] for row in again} | {"e001"}))
        self.assertEqual(plan.replay, [[0, offset] for offset in range(30)])
        self.assertFalse([place for place in plan.skipped_positions if place in plan.replay])
        self.assertIn(plan.rescued_event_id, {row["event_id"] for row in again})

    def test_altered_event_still_follows_the_contract(self):
        for raw in build_batches():
            for event in events_of(raw):
                if event["event_type"] == "recognition_result":
                    altered = altered_copy(event)
                    self.assertEqual(altered["event_id"], event["event_id"])
                    self.assertNotEqual(validate_event(altered)["sha256"], fingerprint(event))


@needs("pymongo")
class LedgerWriterTest(unittest.TestCase):
    def write(self, rows, **positions):
        from .fake_services import FakeDatabase
        database = FakeDatabase()
        writer = LedgerWriter(database, LoadPlan(**PLAN, **positions))
        for row in rows:
            writer.write(row)
        return database, dict(writer.stats)

    def test_first_content_stays_and_a_different_one_is_logged(self):
        database, stats = self.write([record(0, word="커피"), record(1, word="커피"), record(2, word="우유")])
        self.assertEqual(stats, dict(read=3, inserted_ledger=1, duplicate_same_content=1, duplicate_conflict=1))
        saved = database["ledger"].documents["a"]
        self.assertEqual((json.loads(saved["payload"])["word"], saved["offset"], saved["loaded_by"]),
                         ("커피", 0, "test"))
        conflict = database["load_conflicts"].documents[0]
        self.assertEqual((conflict["offset"], conflict["ledger_sha256"]), (2, saved["payload_sha256"]))
        self.assertNotEqual(conflict["payload_sha256"], saved["payload_sha256"])

    def test_injected_positions(self):
        rows = [record(offset, event_id=f"e{offset}") for offset in range(4)]
        database, stats = self.write(rows, skip=[[0, 1]], wrong_target=[[0, 2]])
        self.assertEqual(stats, dict(read=4, dropped_injected=1, inserted_ledger=2, inserted_wrong_target=1))
        self.assertEqual((list(database["ledger"].documents), list(database["other"].documents)),
                         (["e0", "e3"], ["e2"]))

    def test_only_the_named_positions_are_read(self):
        rows = [record(offset, event_id=f"e{offset}") for offset in range(4)]
        self.assertEqual(self.write(rows, only=[[0, 3], [1, 0]])[1], dict(read=1, inserted_ledger=1))
        self.assertEqual(self.write(rows, only=[])[1], {})


class LoaderProcessTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        (self.folder / "plans").mkdir()
        self.loader = loader_process.LoaderProcess(Endpoints("broker", "mongo"), "topic", "db", self.folder)

    def load(self, code, **positions):
        def run(arguments, **options):
            (self.folder / "loader-first.json").write_text('{"read": 1}', encoding="utf-8")
            return subprocess.CompletedProcess(arguments, code, "출력", "오류 내용")
        with mock.patch.object(loader_process.subprocess, "run", run):
            return self.loader.load("first", **positions)

    def test_plan_holds_only_what_was_asked(self):
        self.assertEqual(self.load(0, skip=[[0, 1]]), {"read": 1})
        plan = json.loads((self.folder / "plans/plan-first.json").read_text(encoding="utf-8"))
        self.assertEqual(LoadPlan(**plan).skip, [[0, 1]])
        self.assertEqual((plan["broker"], plan["mongo"], plan["ledger"]), ("broker", "mongo", "ledger"))
        self.assertNotIn("only", plan)
        self.assertEqual((self.loader.commands[0]["label"], self.loader.commands[0]["exit_code"]), ("first", 0))

    def test_failed_loader_stops_the_drill_with_its_message(self):
        with self.assertRaisesRegex(RuntimeError, "loader first exited 3: 오류 내용"):
            self.load(3)
        self.assertEqual((self.folder / "plans/loader-first.log").read_text(encoding="utf-8"), "출력오류 내용")


if __name__ == "__main__":
    unittest.main()
