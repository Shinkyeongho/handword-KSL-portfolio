"""대사 실험의 전체 순서를 메모리에서 실행하고, 실제 서비스로 실행해 공개한 결과와 비교합니다."""
import unittest

from .support import PUBLISHED_SUMMARY, needs, read_json


class Results(dict):
    def save(self, name, value):
        self[name] = value


@needs("pymongo")
class ReconcileDrillTest(unittest.TestCase):
    """공개한 요약은 정리하기 전 코드를 2026-12-21에 Compose에서 실행한 결과입니다."""

    def setUp(self):
        from ksl_events.reconcile.accept import AcceptStandIn
        from ksl_events.reconcile.drill import ReconcileDrill
        from ksl_events.reconcile.ledger_view import LedgerView
        from .fake_services import FakeDatabase, FakeLoader, FakeTopic
        self.topic, self.database, self.results = FakeTopic(), FakeDatabase(), Results()
        ledger = LedgerView(self.database)
        ledger.create_collections()
        self.loader = FakeLoader(self.topic, self.database)
        self.drill = ReconcileDrill(AcceptStandIn(self.topic, "fake"), self.topic, ledger, self.loader, self.results)

    def test_same_counts_as_the_published_run(self):
        outcome = self.drill.run()
        published = read_json(PUBLISHED_SUMMARY)
        self.assertEqual(self.drill.checks.failed(), [])
        self.assertEqual([row["check"] for row in self.drill.checks.rows],
                         [row["check"] for row in published["checks"]])
        for name, value in outcome.items():
            with self.subTest(name=name):
                self.assertEqual(value, published[name])

    def test_metrics_in_the_document(self):
        """docs/experiments.md에 적은 복구 전후 지표입니다."""
        self.drill.run()
        saved = self.results["metrics.json"]
        shown = {name: (sum(value["practice_attempts_per_minute_word"].values()),
                        sum(window["numerator"] for window in value["unrecognized_5min"].values()),
                        sum(window["denominator"] for window in value["unrecognized_5min"].values()),
                        round(value["answer_selected"]["rate"], 3)) for name, value in saved.items()}
        self.assertEqual(shown, {"accepted_oracle": (46, 30, 76, 0.789), "ledger_before_repair": (43, 29, 73, 0.778),
                                 "ledger_after_repair": (46, 30, 76, 0.789)})

    def test_a_loader_that_loses_more_events_fails_the_checks(self):
        """검사가 늘 통과하는 것이 아니라 예상과 다르면 실패하는지 봅니다."""
        load = self.loader.load
        self.loader.load = lambda label, **places: load(label, **{**places, "skip": places.get("skip", []) + [[1, 0]]})
        self.drill.run()
        self.assertIn("before repair: missing_load_not_loaded", [row["check"] for row in self.drill.checks.failed()])

    def test_metrics_check_notices_both_kinds_of_mistake(self):
        """복구 전에도 지표가 같거나, 복구한 뒤에도 지표가 다르면 실패입니다."""
        self.drill.compare_metrics({"total": 1}, {"total": 1}, {"total": 2})
        self.assertEqual([row["check"] for row in self.drill.checks.failed()], [
            "metrics before repair differ from accepted events", "metrics after repair equal accepted events"])

    def test_result_files(self):
        self.drill.run()
        self.assertEqual(list(self.results), ["injection-plan.json", "accept-responses.json", "accept-log.json",
                                              "reconcile-before-repair.json", "reconcile-after-repair.json",
                                              "metrics.json"])


if __name__ == "__main__":
    unittest.main()
