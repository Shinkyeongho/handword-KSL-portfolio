"""정리하기 전 코드로 미리 기록해 둔 답과 지금 코드의 답이 같은지 봅니다."""
import contextlib
import io
import json
import sys
import unittest
from unittest import mock

import mobile_batch
from ksl_events.contract.batch import validate_batch
from ksl_events.contract.errors import Invalid
from ksl_events.reconcile.fixtures import build_batches
from ksl_events.reconcile.metrics import metrics

from .golden_inputs import answers, synthetic_answers, unpack
from .support import FIXTURE_BATCH, GOLDEN, fixture_events, read_json


class OriginalAnswers(unittest.TestCase):
    def test_every_field_with_every_value(self):
        """이벤트 10건의 필드를 하나씩 바꾸고, 깨진 배치와 여러 보낸 시각도 넣습니다."""
        golden = unpack(read_json(GOLDEN / "contract.json"))
        now = answers(validate_batch, Invalid, fixture_events())
        self.assertEqual(list(now), list(golden))
        for name, expected in golden.items():
            with self.subTest(name=name):
                self.assertEqual(now[name], expected)

    def test_synthetic_batches_and_their_metrics(self):
        self.assertEqual(synthetic_answers(build_batches(), metrics), read_json(GOLDEN / "synthetic.json"))


class CommandTest(unittest.TestCase):
    def run_command(self, *paths):
        output = io.StringIO()
        with mock.patch.object(sys, "argv", ["mobile_batch.py", *map(str, paths)]), \
                contextlib.redirect_stdout(output):
            code = mobile_batch.main()
        return code, [json.loads(line) for line in output.getvalue().splitlines()]

    def test_second_file_with_the_same_events_is_a_retransmission(self):
        """README의 실행 예시입니다."""
        code, results = self.run_command(FIXTURE_BATCH, FIXTURE_BATCH)
        self.assertEqual((code, [row["counts"] for row in results]), (0, [{"new": 10}, {"retransmission": 10}]))
        self.assertEqual(list(results[0]), ["file", "passed", "sent_at_utc", "counts", "events"])
        self.assertEqual(list(results[0]["events"][0]),
                         ["event_time_utc", "sha256", "event_id", "event_type", "status"])

    def test_bad_files_are_reported_and_the_rest_is_still_checked(self):
        code, results = self.run_command("none.json", __file__, FIXTURE_BATCH)
        self.assertEqual(code, 1)
        self.assertEqual(results[0], {"file": "none.json", "passed": False, "code": "FILE_READ"})
        self.assertEqual((results[1]["code"], results[1]["field"]), ("JSON", "body"))
        self.assertTrue(results[2]["passed"])


if __name__ == "__main__":
    unittest.main()
