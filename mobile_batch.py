"""모바일 이벤트 배치 파일이 계약에 맞는지 검사하고, 처음 온 이벤트와 재전송을 구분합니다."""
import argparse
import json
from pathlib import Path

from ksl_events.contract.files import check_files


def main():
    parser = argparse.ArgumentParser(
        description="Validate synthetic KSL Board v1 batches and classify event IDs across files.")
    parser.add_argument("batches", type=Path, nargs="+",
                        help="Ordered UTF-8 JSON files. IDs are tracked within this run.")
    failed = False
    for result in check_files(parser.parse_args().batches):
        print(json.dumps(result, ensure_ascii=True))
        failed = failed or not result["passed"]
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
