"""수락 기록, Kafka, 원장을 맞대어 빠진 이벤트를 찾고 그 이벤트만 다시 적재하는 실험입니다."""
from ksl_events.reconcile.session import run

if __name__ == "__main__":
    raise SystemExit(run())
