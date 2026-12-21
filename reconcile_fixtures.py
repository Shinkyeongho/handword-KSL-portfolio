"""Deterministic synthetic KSL Board v1 batches for the accept-publish-load reconciliation drill.

Every event follows the final 7-type mobile contract checked by mobile_batch.py.
The data is synthetic: no app, team server or AWS resource is called.
"""
from datetime import datetime, timedelta, timezone
import json
import uuid

import mobile_batch

NAMESPACE = uuid.UUID("6f1c2d3e-4b5a-4c7d-8e9f-0a1b2c3d4e5f")
WORDS = ["커피", "춥다", "우유", "감사", "자다"]
PRACTICE_OUTCOMES = ["no_hands", "wrong_word", "correct", "unsure", "correct", "too_short",
                     "correct", "hands_unseen", "unknown", "correct", "wrong_word", "correct"]
TRANSLATE_OUTCOMES = ["read", "read", "unsure", "read", "no_hands", "read", "unknown", "read"]
BASE = datetime(2026, 12, 21, 9, 0, tzinfo=timezone.utc)
USERS = 10
STEP_SECONDS = 7


def uid(*parts):
    return str(uuid.uuid5(NAMESPACE, "/".join(str(part) for part in parts)))


def stamp(seconds):
    return (BASE + timedelta(seconds=seconds)).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Session:
    def __init__(self, user, number, source, start):
        self.user, self.number, self.source = user, number, source
        self.user_id = uid("user", user)
        self.session_id = uid("session", user, number)
        self.clock = start
        self.events = []

    def add(self, kind, **fields):
        event = dict(event_id=uid("event", self.user, self.number, len(self.events) + 1),
                     schema_version=1, event_type=kind, event_time=stamp(self.clock),
                     seq=len(self.events) + 1, user_id=self.user_id, session_id=self.session_id,
                     app_version="1.0", model_version="r0006", device="synthetic-device",
                     source=self.source, **fields)
        self.events.append(event)
        self.clock += STEP_SECONDS
        return event


def practice_session(user, number, start, cursor):
    session = Session(user, number, "practice", start)
    word = WORDS[(user + number) % len(WORDS)]
    lesson = dict(lesson_id=uid("lesson", user, number), word=word)
    session.add("lesson_started", **lesson)
    success = 0
    attempt = 0
    gives_up = (user + number) % 4 == 0  # some lessons end without a correct attempt
    for attempt in range(1, 4):
        if gives_up:
            outcome = ("no_hands", "wrong_word", "unsure")[attempt - 1]
        else:
            outcome = PRACTICE_OUTCOMES[cursor % len(PRACTICE_OUTCOMES)]
            cursor += 1
        session.add("practice_attempt", attempt=attempt, **lesson)
        details = {}
        if outcome in ("correct", "wrong_word"):
            other = WORDS[(WORDS.index(word) + 1) % len(WORDS)]
            details = dict(predicted_word=word if outcome == "correct" else other,
                           confidence=0.91 if outcome == "correct" else 0.58)
        session.add("recognition_result", outcome=outcome, is_correct=outcome == "correct",
                    attempt=attempt, **details, **lesson)
        if outcome == "correct":
            success = 1
            break
        if attempt < 3:
            session.add("retry", attempt=attempt, previous_outcome=outcome, **lesson)
    session.add("lesson_completed" if success else "lesson_ended",
                total_attempts=attempt, success_count=success, **lesson)
    return session, cursor


def translate_session(user, number, start, cursor):
    session = Session(user, number, "translate", start)
    for reading in range(1, 4):
        outcome = TRANSLATE_OUTCOMES[cursor % len(TRANSLATE_OUTCOMES)]
        cursor += 1
        reading_id = uid("reading", user, number, reading)
        if outcome != "read":
            session.add("recognition_result", outcome=outcome, reading_id=reading_id)
            continue
        predicted = WORDS[(user + reading) % len(WORDS)]
        corrected = (user + reading) % 4 == 0
        selected = WORDS[(WORDS.index(predicted) + 2) % len(WORDS)] if corrected else predicted
        probabilities = {predicted: 0.82, "기타": 0.18}
        session.add("recognition_result", outcome=outcome, reading_id=reading_id,
                    predicted_word=predicted, confidence=0.82)
        session.add("answer_selected", reading_id=reading_id, predicted_word=predicted,
                    selected_word=selected, was_corrected=corrected, confidence=0.82,
                    probabilities=probabilities)
    return session, cursor


def build_batches():
    """Return one raw batch (UTF-8 bytes) per session, in submission order."""
    sessions = []
    cursor = 0
    for user in range(USERS):
        for number, builder in enumerate((practice_session, translate_session, practice_session), start=1):
            start = (user * 3 + number) * 47
            session, cursor = builder(user, number, start, cursor)
            sessions.append(session)
    batches = []
    for session in sessions:
        body = dict(sent_at=stamp(session.clock), count=len(session.events), events=session.events)
        batches.append(json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    return batches


def conflicting_copy(raw):
    """Same batch with the first event's content changed but its event_id kept."""
    body = json.loads(raw.decode("utf-8"))
    body["events"][0]["device"] = "synthetic-device-modified"
    return json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def events_of(raw):
    return json.loads(raw.decode("utf-8"))["events"]
