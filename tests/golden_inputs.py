"""정리하기 전 코드의 답을 기록할 때와 시험할 때 함께 쓰는 입력과 질문입니다."""
import copy
import hashlib
import json

FIELDS = (
    "event_id schema_version event_type event_time seq user_id session_id app_version model_version device source "
    "lesson_id word attempt outcome previous_outcome is_correct total_attempts success_count predicted_word "
    "selected_word was_corrected confidence probabilities duration_ms hand_missing_ratio reading_id sample_id "
    "target_probability unknown_field").split()
REMOVED = "<없음>"
VALUES = (REMOVED, None, True, 0, 1, -1, 0.5, 1.1, "", " ", "text", "커피", "기타", "read", "correct", "unsure",
          "practice", "translate", "retry", [], ["practice"], {}, {"커피": 0.5}, {"커피": 2}, {"text": 0.5},
          "2026-12-21T09:00:00Z", "2026-12-21T09:00:00", "2026-02-29T00:00:00+09:00", "2026-12-21T09:00:00.123-05:30",
          "2026-12-21T09:00:00+09:00:30")
BATCHES = (b"", b"null", b"[]", b"{", b"\xff", b'{"count":NaN}', b'{"count":1,"count":1}', b"[" * 100_000,
           b" " * 1_000_001, b'{"events":[],"count":0}')


def changed(event, field, value):
    event = copy.deepcopy(event)
    if value == REMOVED:
        event.pop(field, None)
    else:
        event[field] = value
    return event


def one_event_batch(event):
    batch = {"events": [event], "count": 1, "sent_at": "2026-12-21T09:00:00Z"}
    return json.dumps(batch, ensure_ascii=False).encode("utf-8")


def answers(validate_batch, invalid, events):
    """{이벤트 번호와 필드: 값의 순서대로 적은 답}입니다. 통과하면 ok, 아니면 오류 문구입니다."""
    def answer(raw):
        try:
            return "ok " + validate_batch(raw, {})["sent_at_utc"]
        except invalid as error:
            return str(error)
    found = {f"{index} {field}": [answer(one_event_batch(changed(event, field, value))) for value in VALUES]
             for index, event in enumerate(events) for field in FIELDS}
    found["batches"] = [answer(raw) for raw in BATCHES]
    found["sent_at"] = [answer(json.dumps({"events": events[:1], "count": 1, "sent_at": value}).encode("utf-8"))
                        for value in VALUES]
    return found


def pack(found):
    """같은 문구가 많아서, 문구는 한 번만 적고 답에는 번호를 적습니다."""
    texts = sorted({text for row in found.values() for text in row})
    return {"texts": texts, "answers": {name: [texts.index(text) for text in row] for name, row in found.items()}}


def unpack(packed):
    return {name: [packed["texts"][number] for number in row] for name, row in packed["answers"].items()}


def synthetic_answers(batches, metrics):
    """대사 실험의 합성 배치는 바이트까지 같아야 하고, 지표는 모든 칸이 같아야 합니다."""
    events = [event for raw in batches for event in json.loads(raw)["events"]]
    return {"batches_sha256": [hashlib.sha256(raw).hexdigest() for raw in batches], "metrics": metrics(events)}
