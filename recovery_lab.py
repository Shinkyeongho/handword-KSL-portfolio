"""합성 이벤트를 DB에 확정한 뒤 체크포인트 앞에서 실패시키고, 다시 처리해도 중복이 없는지 확인합니다."""
from ksl_events.recovery.drill import run

if __name__ == "__main__":
    run()
