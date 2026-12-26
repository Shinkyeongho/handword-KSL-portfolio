"""이벤트 계약과 재전송의 경계를 확인합니다."""
import copy
import json
import unittest

from ksl_events.contract.batch import MAX_BYTES, validate_batch
from ksl_events.contract.errors import Invalid
from ksl_events.contract.fields import SHAPES
from ksl_events.settings import FIXTURE_BATCH


class MobileBatchTests(unittest.TestCase):
    def setUp(self):
        self.batch = json.loads(FIXTURE_BATCH.read_text(encoding="utf-8"))
        self.seen = {}

    def check(self, batch=None):
        raw = json.dumps(self.batch if batch is None else batch, ensure_ascii=False).encode("utf-8")
        return validate_batch(raw, self.seen)

    def rejects(self, code, batch=None):
        before = self.seen.copy()
        with self.assertRaises(Invalid) as caught:
            self.check(batch)
        self.assertEqual(caught.exception.code, code)
        self.assertEqual(self.seen, before)

    def test_all_seven_types_and_both_sources(self):
        result = self.check()
        self.assertEqual({row["event_type"] for row in result["events"]}, set(SHAPES))
        self.assertEqual(result["counts"], {"new": 10})

    def test_retransmit_with_different_batch_time_and_key_order(self):
        self.check()
        self.batch["sent_at"] = "2026-12-02T11:00:00+09:00"
        self.batch["events"].reverse()
        self.batch["events"] = [dict(reversed(list(row.items()))) for row in self.batch["events"]]
        result = self.check()
        self.assertEqual(result["counts"], {"retransmission": 10})
        self.assertEqual(result["sent_at_utc"], "2026-12-02T02:00:00Z")

    def test_every_fraction_length_is_read_the_same(self):
        """계약은 소수점 아래 6자리까지 받습니다. Python 버전에 따라 결과가 달라지면 안 됩니다."""
        for digits in ("1", "12", "123", "1234", "12345", "123456"):
            with self.subTest(digits=digits):
                self.batch["sent_at"] = f"2026-12-02T11:00:00.{digits}+09:00"
                self.assertEqual(self.check()["sent_at_utc"], f"2026-12-02T02:00:00.{digits:0<6}Z")

    def test_conflict_rolls_back_earlier_new_id(self):
        self.check()
        fresh = dict(self.batch["events"][0], event_id="synthetic-new")
        changed = dict(self.batch["events"][1], attempt=2)
        self.rejects("EVENT_ID_CONFLICT", dict(self.batch, count=2, events=[fresh, changed]))
        self.assertNotIn("synthetic-new", self.seen)

    def test_in_batch_retransmission(self):
        event = self.batch["events"][0]
        self.assertEqual(self.check(dict(self.batch, count=2, events=[event, event]))["counts"],
                         {"new": 1, "retransmission": 1})

    def test_batch_size_boundary(self):
        sample = self.batch["events"][0]
        rows = [dict(sample, event_id=f"synthetic-{i}") for i in range(101)]
        self.assertEqual(self.check(dict(self.batch, count=100, events=rows[:100]))["counts"], {"new": 100})
        self.rejects("BATCH_SIZE", dict(self.batch, count=101, events=rows))
        self.rejects("BATCH_SIZE", dict(self.batch, count=0, events=[]))

    def test_count_and_body_limit(self):
        self.rejects("BATCH_COUNT", dict(self.batch, count=9))
        self.rejects("BATCH_COUNT", dict(self.batch, count=True))
        raw = FIXTURE_BATCH.read_bytes()
        exactly = raw + b" " * (MAX_BYTES - len(raw))
        self.assertTrue(validate_batch(exactly, self.seen)["passed"])
        with self.assertRaisesRegex(Invalid, "BODY_LIMIT"):
            validate_batch(exactly + b" ", self.seen)

    def test_mode_specific_and_historical_extra_fields(self):
        for i, changes, error in [
            (2, {"is_correct": True}, "OUTCOME_MISMATCH"),
            (6, {"attempt": 2}, "EXTRA_FIELD"),
            (9, {"duration_ms": 10}, "EXTRA_FIELD"),
            (9, {"source": "practice"}, "SOURCE"),
            (8, {"outcome": "wrong_word"}, "OUTCOME"),
            (6, {"success_count": 3}, "COUNT_RELATION"),
            (0, {"schema_version": True}, "SCHEMA_VERSION"),
            (0, {"event_time": "2026-02-29T00:00:00Z"}, "TIMESTAMP"),
            (8, {"confidence": 1.1}, "RATIO"),
            (9, {"probabilities": {"invalid": 1}}, "PROBABILITIES"),
        ]:
            with self.subTest(index=i, changes=changes):
                batch = copy.deepcopy(self.batch)
                batch["events"][i].update(changes)
                self.rejects(error, batch)

    def test_missing_field_and_short_translation(self):
        self.batch["events"][1].pop("attempt")
        self.rejects("MISSING_FIELD")
        event = self.batch["events"][8]
        for field in ("reading_id", "predicted_word", "confidence", "probabilities"):
            event.pop(field)
        event["outcome"] = "too_short"
        self.assertTrue(self.check(dict(self.batch, count=1, events=[event]))["passed"])

    def test_bad_json_is_rejected(self):
        for raw, code in [
            (b"\xff", "JSON"),
            (b'{"count":1,"count":2}', "DUPLICATE_JSON_KEY"),
            (b'{"count":NaN}', "NONFINITE_JSON"),
        ]:
            with self.subTest(raw=raw), self.assertRaisesRegex(Invalid, code):
                validate_batch(raw, self.seen)


if __name__ == "__main__":
    unittest.main()
