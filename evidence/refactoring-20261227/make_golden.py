"""정리하기 전 코드(a0160ef)의 답을 tests/golden에 저장합니다. 자동 시험은 지금 코드의 답이 같은지 봅니다.

사용: python evidence/refactoring-20261227/make_golden.py (git 전체 기록이 필요합니다)
"""
import json
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
ORIGINAL = "a0160ef"
sys.path.insert(0, str(ROOT))

from tests.golden_inputs import answers, pack, synthetic_answers

MODULES = ("mobile_batch.py", "reconcile_core.py", "reconcile_fixtures.py")


def original_file(name):
    return subprocess.run(["git", "show", f"{ORIGINAL}:{name}"], cwd=ROOT, check=True, capture_output=True).stdout


def save(name, value):
    target = ROOT / "tests/golden" / name
    target.write_text(json.dumps(value, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8")
    print(target.relative_to(ROOT), target.stat().st_size)


def main():
    with tempfile.TemporaryDirectory() as folder:
        for name in MODULES:
            (Path(folder) / name).write_bytes(original_file(name))
        sys.path.insert(0, folder)
        import mobile_batch
        import reconcile_core
        import reconcile_fixtures
        events = json.loads(original_file("fixtures/mobile_v1_batch.json"))["events"]
        save("contract.json", pack(answers(mobile_batch.validate_batch, mobile_batch.Invalid, events)))
        save("synthetic.json", synthetic_answers(reconcile_fixtures.build_batches(), reconcile_core.metrics))


if __name__ == "__main__":
    main()
