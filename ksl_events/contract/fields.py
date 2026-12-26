"""이벤트 7종의 필드 표입니다. 이벤트나 필드가 늘어나면 이 파일의 표만 고칩니다."""
from dataclasses import dataclass

from .values import any_text, at_least, boolean, filled_text, one_of, probabilities, ratio

PRACTICE = "practice"
TRANSLATE = "translate"

WORDS = ("커피", "춥다", "우유", "감사", "자다")
LABELS = (*WORDS, "기타")

# 손을 읽지 못했거나 단어를 정하지 못한 결과입니다. 다른 단어로 읽은 wrong_word는 넣지 않습니다.
FAILURES = frozenset({"unknown", "unsure", "hands_unseen", "no_hands", "too_short"})
OUTCOMES = {
    PRACTICE: FAILURES | {"correct", "wrong_word"},
    TRANSLATE: FAILURES | {"read"},
}


def names(text):
    return frozenset(text.split())


COMMON = names("event_id schema_version event_type event_time seq user_id session_id "
               "app_version model_version device source")
LESSON = names("lesson_id word")
TOTALS = names("total_attempts success_count")
READING = names("predicted_word confidence probabilities duration_ms hand_missing_ratio reading_id sample_id")


@dataclass(frozen=True)
class Shape:
    """이벤트에 꼭 있어야 하는 필드와 있어도 되는 필드입니다. 둘 다 아니면 거부합니다."""
    required: frozenset
    optional: frozenset


def shape(required, optional=frozenset()):
    """모든 이벤트에 있는 공통 필드에, 그 이벤트의 필드를 더합니다."""
    return Shape(COMMON | required, optional)


# 이벤트 종류 → 화면(source) → 필드. 표에 없는 화면에서 온 이벤트는 거부합니다.
SHAPES = {
    "lesson_started": {PRACTICE: shape(LESSON)},
    "practice_attempt": {PRACTICE: shape(LESSON | {"attempt"})},
    "recognition_result": {
        PRACTICE: shape(LESSON | {"outcome", "is_correct"}, READING | {"target_probability", "attempt"}),
        TRANSLATE: shape(names("outcome"), READING),
    },
    "retry": {PRACTICE: shape(LESSON | {"attempt", "previous_outcome"})},
    "lesson_completed": {PRACTICE: shape(LESSON | TOTALS)},
    "lesson_ended": {PRACTICE: shape(LESSON | TOTALS)},
    "answer_selected": {
        TRANSLATE: shape(names("reading_id predicted_word selected_word was_corrected confidence probabilities"),
                         names("sample_id")),
    },
}

# (오류 코드, 필드별 검사). 위에서부터 차례로 보고 처음 어긋난 필드를 알립니다.
VALUE_CHECKS = (
    ("TEXT", {
        "app_version": filled_text, "device": filled_text, "event_id": filled_text, "lesson_id": filled_text,
        "model_version": any_text, "reading_id": filled_text, "sample_id": filled_text,
        "session_id": filled_text, "user_id": filled_text,
    }),
    ("INTEGER", {
        "seq": at_least(1), "attempt": at_least(1), "total_attempts": at_least(0), "success_count": at_least(0),
        "duration_ms": at_least(0),
    }),
    ("LABEL", {"word": one_of(WORDS), "predicted_word": one_of(LABELS), "selected_word": one_of(LABELS)}),
    ("RATIO", {"confidence": ratio, "hand_missing_ratio": ratio, "target_probability": ratio}),
    ("PROBABILITIES", {"probabilities": probabilities(LABELS)}),
    ("BOOLEAN", {"was_corrected": boolean, "is_correct": boolean}),
)
