"""여러 시험이 함께 쓰는 준비 작업입니다."""
import importlib.util
import json
import unittest

from ksl_events.settings import FIXTURE_BATCH, ROOT

GOLDEN = ROOT / "tests/golden"
PUBLISHED_SUMMARY = ROOT / "evidence/reconcile-summary.json"


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def fixture_events():
    return read_json(FIXTURE_BATCH)["events"]


def needs(*packages):
    """필요한 라이브러리가 없으면 그 시험을 건너뜁니다."""
    missing = [name for name in packages if importlib.util.find_spec(name) is None]
    return unittest.skipIf(missing, f"설치되지 않은 라이브러리: {', '.join(missing)}")
