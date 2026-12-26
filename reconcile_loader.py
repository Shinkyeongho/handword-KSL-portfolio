"""계획 파일(JSON)에 적힌 대로 Kafka 기록을 MongoDB 원장에 적재합니다. reconcile_lab.py가 실행합니다."""
import argparse
import json
from pathlib import Path

DESCRIPTION = """Spark batch loader: Kafka positions -> MongoDB ledger
(_id=event_id, topic, partition, offset, payload). Runs inside the Compose driver container (local Spark).
A JSON plan names the topic, the positions to read and, for the drill only, positions to drop
(accepted but never written) or to write to a wrong collection. The ledger is insert-first:
a later record with the same event_id and the same content is counted as a duplicate;
a different content is kept out of the ledger and logged as a conflict."""


def main():
    parser = argparse.ArgumentParser(description=DESCRIPTION)
    parser.add_argument("--plan", required=True)
    plan = json.loads(Path(parser.parse_args().plan).read_text(encoding="utf-8"))
    # 사용법 확인은 Spark 라이브러리가 없는 환경에서도 됩니다.
    from ksl_events.reconcile.loader import LoadPlan, load
    print(json.dumps(load(LoadPlan(**plan))))


if __name__ == "__main__":
    main()
