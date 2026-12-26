"""이벤트 하나가 지나간 네 시점과 구간별 p95입니다."""
import math
from typing import NamedTuple

NANOSECONDS_PER_MS = 1_000_000


class Sample(NamedTuple):
    """모두 같은 프로세스의 시계(perf_counter_ns)로 잰 값입니다."""
    started: int
    kafka_ack: int
    spark_ready: int
    mongo_ack: int


# 화면에 나오는 이름 → (시작, 끝). 앞의 세 구간은 서로 겹칠 수 있고, end_to_end가 전체입니다.
STAGES = {
    "kafka_ack": ("started", "kafka_ack"),
    "send_to_spark_ready": ("started", "spark_ready"),
    "spark_ready_to_mongo_ack": ("spark_ready", "mongo_ack"),
    "end_to_end": ("started", "mongo_ack"),
}


def p95_ms(values):
    """정렬했을 때 95% 자리에 있는 실제 관측값입니다. 두 값을 섞어 계산하지 않습니다."""
    ordered = sorted(values)
    return ordered[math.ceil(0.95 * len(ordered)) - 1] / NANOSECONDS_PER_MS


def stage_p95(samples):
    return {name: p95_ms(getattr(sample, end) - getattr(sample, start) for sample in samples)
            for name, (start, end) in STAGES.items()}
