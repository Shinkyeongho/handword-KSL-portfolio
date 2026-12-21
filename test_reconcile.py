"""Service-free tests for the reconciliation fixtures, classifier and metrics."""
import unittest

import mobile_batch
from reconcile_core import classify, metrics
from reconcile_fixtures import build_batches, conflicting_copy, events_of
from reconcile_loader import fingerprint


def row(event_id, sha, partition, offset, status="new"):
    return dict(event_id=event_id, sha256=sha, partition=partition, offset=offset, status=status)


class FixtureTest(unittest.TestCase):
    def test_batches_pass_contract_and_are_deterministic(self):
        batches = build_batches()
        self.assertEqual(batches, build_batches())
        seen = {}
        kinds = set()
        for raw in batches:
            result = mobile_batch.validate_batch(raw, seen)
            self.assertEqual(result["counts"], {"new": len(events_of(raw))})
            kinds |= {e["event_type"] for e in events_of(raw)}
        self.assertEqual(kinds, set(mobile_batch.REQUIRED))
        self.assertEqual(len(seen), sum(len(events_of(raw)) for raw in batches))

    def test_resend_and_conflict(self):
        batches = build_batches()
        seen = {}
        mobile_batch.validate_batch(batches[0], seen)
        again = mobile_batch.validate_batch(batches[0], seen)
        self.assertEqual(again["counts"], {"retransmission": len(events_of(batches[0]))})
        with self.assertRaises(mobile_batch.Invalid) as caught:
            mobile_batch.validate_batch(conflicting_copy(batches[0]), seen)
        self.assertEqual(caught.exception.code, "EVENT_ID_CONFLICT")

    def test_loader_digest_matches_validator(self):
        for event in events_of(build_batches()[1]):
            self.assertEqual(fingerprint(event), mobile_batch.fingerprint(event))


class ClassifyTest(unittest.TestCase):
    def setUp(self):
        self.accepted = [row("a", "s1", 0, 0), row("b", "s2", 0, 1), row("c", "s3", 1, 0),
                         row("d", "s4", 1, 1), row("b", "s2", 0, 2, "retransmission")]
        self.kafka = [dict(r) for r in self.accepted] + [dict(event_id="c", sha256="bad", partition=1, offset=2)]

    def test_each_case_is_counted(self):
        ledger = {"a": dict(sha256="s1", partition=0, offset=0), "b": dict(sha256="s2", partition=0, offset=2)}
        report, details = classify(self.accepted, self.kafka, ledger, {"staging": {"d"}})
        self.assertEqual(report["matched"], 2)
        self.assertEqual(report["matched_from_retransmission"], 1)
        self.assertEqual(details["missing_load_not_loaded"], ["c"])
        self.assertEqual(details["missing_load_wrong_target"], ["d"])
        self.assertEqual(report["unaccepted_kafka_records"], 1)
        self.assertEqual(report["kafka_content_conflicts"], 1)
        self.assertEqual(details["repair_positions"], [[1, 0], [1, 1]])
        self.assertFalse(report["ledger_complete_and_correct"])

    def test_wrong_content_and_unknown_ids(self):
        ledger = {"a": dict(sha256="other", partition=0, offset=0), "b": dict(sha256="s2", partition=0, offset=1),
                  "c": dict(sha256="s3", partition=1, offset=0), "d": dict(sha256="s4", partition=1, offset=1),
                  "x": dict(sha256="s9", partition=2, offset=0)}
        report, details = classify(self.accepted, self.kafka, ledger, {})
        self.assertEqual(details["ledger_content_mismatch"], ["a"])
        self.assertEqual(details["unexpected_ledger_ids"], ["x"])
        self.assertFalse(report["ledger_complete_and_correct"])

    def test_missing_publish(self):
        report, details = classify(self.accepted, self.kafka[1:], {}, {})
        self.assertEqual(details["missing_publish"], ["a"])


class MetricsTest(unittest.TestCase):
    def test_wrong_word_is_not_unrecognized_and_loss_changes_metrics(self):
        events = [e for raw in build_batches() for e in events_of(raw)]
        result = metrics(events)
        failures = sum(1 for e in events if e["event_type"] == "recognition_result"
                       and e["outcome"] in mobile_batch.FAILURES)
        self.assertEqual(sum(w["numerator"] for w in result["unrecognized_5min"].values()), failures)
        self.assertGreater(result["wrong_word_results"], 0)
        answers = [e for e in events if e["event_type"] == "answer_selected"]
        self.assertEqual(result["answer_selected"]["without_correction"],
                         sum(1 for e in answers if not e["was_corrected"]))
        self.assertNotEqual(metrics(events[1:]), result)
        self.assertEqual(metrics(list(reversed(events))), result)


if __name__ == "__main__":
    unittest.main()
