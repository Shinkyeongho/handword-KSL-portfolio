"""적재 중에 일부러 넣을 문제를 수락 기록에서 고릅니다. 같은 기록이면 항상 같은 것을 고릅니다."""
from dataclasses import dataclass

from ..contract.batch import RETRANSMISSION
from .accept_log import position

DROPPED = 6
WRONG_TARGET = 5
REPLAY_PARTITION = 0
REPLAY_OFFSETS = 30


@dataclass(frozen=True)
class Injection:
    """위치는 [파티션, 오프셋]입니다. rescued는 처음 위치를 빠뜨려도 재전송 덕분에 적재되는 이벤트입니다."""
    dropped: dict
    wrong_target: dict
    rescued_event_id: str
    rescued_position: list
    replay: list

    @property
    def skipped_positions(self):
        return [*self.dropped.values(), self.rescued_position]


def plan_injection(accept_rows, altered_event_id):
    """재전송된 이벤트, 내용이 바뀐 이벤트, 다시 읽을 구간은 피해서 골고루 고릅니다."""
    first = {}
    for row in accept_rows:
        first.setdefault(row["event_id"], row)
    resent = {row["event_id"] for row in accept_rows if row["status"] == RETRANSMISSION}
    replay = sorted(list(position(row)) for row in accept_rows
                    if row["partition"] == REPLAY_PARTITION and row["offset"] < REPLAY_OFFSETS)
    ordered = sorted((list(position(row)), event_id) for event_id, row in first.items()
                     if list(position(row)) not in replay)
    candidates = [(place, event_id) for place, event_id in ordered
                  if event_id not in resent and event_id != altered_event_id]
    wanted = DROPPED + WRONG_TARGET
    chosen = candidates[::max(1, len(candidates) // wanted)][:wanted]
    rescued_position, rescued = next((place, event_id) for place, event_id in ordered if event_id in resent)
    return Injection(dropped={event_id: place for place, event_id in chosen[:DROPPED]},
                     wrong_target={event_id: place for place, event_id in chosen[DROPPED:]},
                     rescued_event_id=rescued, rescued_position=rescued_position, replay=replay)


def altered_copy(event):
    """이벤트 ID는 그대로 두고 인식 결과만 바꿉니다. 바꾼 뒤에도 계약에는 맞습니다."""
    altered = dict(event, outcome="unknown" if event["outcome"] != "unknown" else "unsure")
    if "is_correct" in altered:
        altered["is_correct"] = False
        altered.pop("predicted_word", None)
        altered.pop("confidence", None)
    return altered
