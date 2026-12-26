"""대사 실험에 넣는 합성 배치입니다. 실행할 때마다 같은 바이트가 나오고, 앱이나 팀 서버를 부르지 않습니다."""
from datetime import datetime, timedelta, timezone
import json
import uuid

from ..contract.fields import PRACTICE, TRANSLATE, WORDS

NAMESPACE = uuid.UUID("6f1c2d3e-4b5a-4c7d-8e9f-0a1b2c3d4e5f")
BASE = datetime(2026, 12, 21, 9, 0, tzinfo=timezone.utc)
STEP_SECONDS = 7
SESSION_GAP_SECONDS = 47
USERS = 10
ATTEMPTS = 3
READINGS = 3

PRACTICE_OUTCOMES = ("no_hands", "wrong_word", "correct", "unsure", "correct", "too_short",
                     "correct", "hands_unseen", "unknown", "correct", "wrong_word", "correct")
TRANSLATE_OUTCOMES = ("read", "read", "unsure", "read", "no_hands", "read", "unknown", "read")
# 끝까지 맞히지 못하는 수업의 결과입니다.
FAILED_LESSON = ("no_hands", "wrong_word", "unsure")


def uid(*parts):
    return str(uuid.uuid5(NAMESPACE, "/".join(str(part) for part in parts)))


def stamp(seconds):
    return (BASE + timedelta(seconds=seconds)).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def word_after(word, steps):
    return WORDS[(WORDS.index(word) + steps) % len(WORDS)]


class OutcomeCursor:
    """결과표에서 다음 결과를 꺼냅니다. 연습과 번역 세션이 위치 하나를 함께 써서 결과가 골고루 섞입니다."""

    def __init__(self):
        self.used = 0

    def pick(self, outcomes):
        self.used += 1
        return outcomes[(self.used - 1) % len(outcomes)]


class Session:
    """한 사람의 한 번 사용입니다. 이벤트를 더할 때마다 순번과 시각이 늘어납니다."""

    def __init__(self, user, number, source):
        self.user, self.number, self.source = user, number, source
        self.user_id = uid("user", user)
        self.session_id = uid("session", user, number)
        self.clock = (user * 3 + number) * SESSION_GAP_SECONDS
        self.events = []

    def add(self, kind, **fields):
        seq = len(self.events) + 1
        self.events.append(dict(
            event_id=uid("event", self.user, self.number, seq), schema_version=1, event_type=kind,
            event_time=stamp(self.clock), seq=seq, user_id=self.user_id, session_id=self.session_id,
            app_version="1.0", model_version="r0006", device="synthetic-device", source=self.source, **fields))
        self.clock += STEP_SECONDS

    def batch(self):
        return to_bytes(dict(sent_at=stamp(self.clock), count=len(self.events), events=self.events))


def practice_session(user, number, cursor):
    """맞히거나 세 번 시도할 때까지 한 단어를 연습합니다."""
    session = Session(user, number, PRACTICE)
    word = WORDS[(user + number) % len(WORDS)]
    lesson = dict(lesson_id=uid("lesson", user, number), word=word)
    gives_up = (user + number) % 4 == 0
    session.add("lesson_started", **lesson)
    for attempt in range(1, ATTEMPTS + 1):
        outcome = FAILED_LESSON[attempt - 1] if gives_up else cursor.pick(PRACTICE_OUTCOMES)
        correct = outcome == "correct"
        session.add("practice_attempt", attempt=attempt, **lesson)
        session.add("recognition_result", outcome=outcome, is_correct=correct, attempt=attempt,
                    **recognized_word(outcome, word), **lesson)
        if correct:
            break
        if attempt < ATTEMPTS:
            session.add("retry", attempt=attempt, previous_outcome=outcome, **lesson)
    session.add("lesson_completed" if correct else "lesson_ended",
                total_attempts=attempt, success_count=int(correct), **lesson)
    return session


def recognized_word(outcome, word):
    """단어를 읽은 결과에만 예측 단어와 확신 정도가 있습니다."""
    if outcome == "correct":
        return dict(predicted_word=word, confidence=0.91)
    if outcome == "wrong_word":
        return dict(predicted_word=word_after(word, 1), confidence=0.58)
    return {}


def translate_session(user, number, cursor):
    """세 번 읽고, 읽힌 단어마다 사용자가 답을 고릅니다."""
    session = Session(user, number, TRANSLATE)
    for reading in range(1, READINGS + 1):
        outcome = cursor.pick(TRANSLATE_OUTCOMES)
        reading_id = uid("reading", user, number, reading)
        if outcome != "read":
            session.add("recognition_result", outcome=outcome, reading_id=reading_id)
            continue
        predicted = WORDS[(user + reading) % len(WORDS)]
        corrected = (user + reading) % 4 == 0
        session.add("recognition_result", outcome=outcome, reading_id=reading_id,
                    predicted_word=predicted, confidence=0.82)
        session.add("answer_selected", reading_id=reading_id, predicted_word=predicted,
                    selected_word=word_after(predicted, 2) if corrected else predicted, was_corrected=corrected,
                    confidence=0.82, probabilities={predicted: 0.82, "기타": 0.18})
    return session


SESSIONS_PER_USER = (practice_session, translate_session, practice_session)


def build_batches():
    """세션마다 배치 하나를 보낸 순서대로 돌려줍니다."""
    cursor = OutcomeCursor()
    return [build(user, number, cursor).batch()
            for user in range(USERS) for number, build in enumerate(SESSIONS_PER_USER, start=1)]


def conflicting_copy(raw):
    """첫 이벤트의 ID는 그대로 두고 내용만 바꾼 배치입니다."""
    body = json.loads(raw.decode("utf-8"))
    body["events"][0]["device"] = "synthetic-device-modified"
    return to_bytes(body)


def events_of(raw):
    return json.loads(raw.decode("utf-8"))["events"]


def to_bytes(body):
    return json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
