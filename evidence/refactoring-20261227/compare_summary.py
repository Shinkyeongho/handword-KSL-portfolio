"""대사 실험의 요약이 공개한 2026-12-21 실행 요약과 같은지 봅니다.

사용: python evidence/refactoring-20261227/compare_summary.py runtime/reconcile_<실행 시각>/summary.json
"""
import json
from pathlib import Path
import sys

PUBLISHED = Path(__file__).resolve().parents[1] / "reconcile-summary.json"
# 실행 시각과 이름, 걸린 시간처럼 실행할 때마다 달라지는 항목입니다.
CHANGES_EVERY_RUN = {"created_at", "executed_by", "session", "topic", "database", "commands"}


def read(path):
    summary = json.loads(Path(path).read_text(encoding="utf-8"))
    return {name: value for name, value in summary.items() if name not in CHANGES_EVERY_RUN}


def main():
    published, now = read(PUBLISHED), read(sys.argv[1])
    different = sorted(name for name in published.keys() | now.keys() if published.get(name) != now.get(name))
    print(json.dumps(dict(compared=len(published), checks=len(now["checks"]), different=different)))
    return int(bool(different))


if __name__ == "__main__":
    raise SystemExit(main())
