"""Validate synthetic KSL Board v1 batches and classify event IDs across files."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re


MAX_BYTES = 1_000_000
MAX_EVENTS = 100
COMMON = set("event_id schema_version event_type event_time seq user_id session_id app_version model_version device source".split())
LESSON = {"lesson_id", "word"}
DETAILS = set("predicted_word confidence probabilities duration_ms hand_missing_ratio reading_id sample_id target_probability".split())
REQUIRED = {
    "lesson_started": LESSON,
    "practice_attempt": LESSON | {"attempt"},
    "recognition_result": {"outcome"},
    "retry": LESSON | {"attempt", "previous_outcome"},
    "lesson_completed": LESSON | {"total_attempts", "success_count"},
    "lesson_ended": LESSON | {"total_attempts", "success_count"},
    "answer_selected": set("reading_id predicted_word selected_word was_corrected confidence probabilities".split()),
}
FAILURES = {"unknown", "unsure", "hands_unseen", "no_hands", "too_short"}
WORDS = {"커피", "춥다", "우유", "감사", "자다"}
LABELS = WORDS | {"기타"}
ID_FIELDS = {"event_id", "user_id", "session_id", "lesson_id", "reading_id", "sample_id"}
COUNTERS = {"seq": 1, "attempt": 1, "total_attempts": 0, "success_count": 0, "duration_ms": 0}
RATIOS = {"confidence", "hand_missing_ratio", "target_probability"}
TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})")


class Invalid(ValueError):
    def __init__(self, code, field):
        self.code = code
        self.field = field
        super().__init__(f"{code}: {field}")


def timestamp(value, field):
    if not isinstance(value, str) or not TIMESTAMP.fullmatch(value):
        raise Invalid("TIMESTAMP", field)
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    except (ValueError, OverflowError) as error:
        raise Invalid("TIMESTAMP", field) from error


def bounded_ratio(value):
    return type(value) in (int, float) and 0 <= value <= 1


def fingerprint(event):
    data = json.dumps(event, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(data.encode("ascii")).hexdigest()


def validate_event(event):
    if not isinstance(event, dict):
        raise Invalid("TYPE", "event")
    kind = event.get("event_type")
    if not isinstance(kind, str) or kind not in REQUIRED:
        raise Invalid("EVENT_TYPE", "event_type")
    source = event.get("source")
    modes = ("practice", "translate") if kind == "recognition_result" else (
        ("translate",) if kind == "answer_selected" else ("practice",)
    )
    if source not in modes:
        raise Invalid("SOURCE", "source")
    required = COMMON | REQUIRED[kind]
    optional = set()
    if kind == "recognition_result":
        optional = DETAILS.copy()
        if source == "practice":
            required |= LESSON | {"is_correct"}
            optional.add("attempt")
        else:
            optional.remove("target_probability")
    if kind == "answer_selected":
        optional.add("sample_id")
    missing = required - event.keys()
    if missing:
        raise Invalid("MISSING_FIELD", min(missing))
    unexpected = event.keys() - required - optional
    if unexpected:
        raise Invalid("EXTRA_FIELD", min(unexpected))
    if type(event["schema_version"]) is not int or event["schema_version"] != 1:
        raise Invalid("SCHEMA_VERSION", "schema_version")
    for field in sorted(ID_FIELDS | {"app_version", "model_version", "device"}):
        if field in event:
            value = event[field]
            if not isinstance(value, str) or (field != "model_version" and not value.strip()):
                raise Invalid("TEXT", field)
    for field, minimum in COUNTERS.items():
        if field in event and (type(event[field]) is not int or event[field] < minimum):
            raise Invalid("INTEGER", field)
    for field in ("word", "predicted_word", "selected_word"):
        if field in event:
            labels = WORDS if field == "word" else LABELS
            if not isinstance(event[field], str) or event[field] not in labels:
                raise Invalid("LABEL", field)
    for field in sorted(RATIOS & event.keys()):
        if not bounded_ratio(event[field]):
            raise Invalid("RATIO", field)
    if "probabilities" in event:
        values = event["probabilities"]
        if not isinstance(values, dict) or not values or any(
            label not in LABELS or not bounded_ratio(value) for label, value in values.items()
        ):
            raise Invalid("PROBABILITIES", "probabilities")
    for field in ("was_corrected", "is_correct"):
        if field in event and type(event[field]) is not bool:
            raise Invalid("BOOLEAN", field)
    allowed = FAILURES | ({"correct", "wrong_word"} if source == "practice" else {"read"})
    for field in ("outcome", "previous_outcome"):
        if field in event and (not isinstance(event[field], str) or event[field] not in allowed):
            raise Invalid("OUTCOME", field)
    if "is_correct" in event and event["is_correct"] != (event["outcome"] == "correct"):
        raise Invalid("OUTCOME_MISMATCH", "is_correct")
    if "success_count" in event and event["success_count"] > event["total_attempts"]:
        raise Invalid("COUNT_RELATION", "success_count")
    return {"event_time_utc": timestamp(event["event_time"], "event_time"), "sha256": fingerprint(event)}


def unique_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise Invalid("DUPLICATE_JSON_KEY", key)
        result[key] = value
    return result


def reject_constant(value):
    raise Invalid("NONFINITE_JSON", "body")


def validate_batch(raw, seen):
    """Stage updates until every event is valid and no event ID conflicts."""
    if len(raw) > MAX_BYTES:
        raise Invalid("BODY_LIMIT", "body")
    try:
        batch = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_keys, parse_constant=reject_constant)
    except Invalid:
        raise
    except (ValueError, RecursionError) as error:
        raise Invalid("JSON", "body") from error
    if not isinstance(batch, dict) or batch.keys() != {"events", "count", "sent_at"}:
        raise Invalid("BATCH_SHAPE", "batch")
    sent_at = timestamp(batch["sent_at"], "sent_at")
    events = batch["events"]
    if not isinstance(events, list) or not 1 <= len(events) <= MAX_EVENTS:
        raise Invalid("BATCH_SIZE", "events")
    if type(batch["count"]) is not int or batch["count"] != len(events):
        raise Invalid("BATCH_COUNT", "count")
    pending = {}
    results = []
    for index, event in enumerate(events):
        try:
            normalized = validate_event(event)
            key = event["event_id"]
            digest = normalized["sha256"]
            previous = pending.get(key, seen.get(key))
            if previous is not None and digest != previous:
                raise Invalid("EVENT_ID_CONFLICT", "event_id")
            pending[key] = digest
            results.append(dict(normalized, event_id=key, event_type=event["event_type"],
                                status="new" if previous is None else "retransmission"))
        except Invalid as error:
            raise Invalid(error.code, f"events[{index}].{error.field}") from error
    seen.update(pending)
    return dict(passed=True, sent_at_utc=sent_at, counts=dict(Counter(r["status"] for r in results)), events=results)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("batches", type=Path, nargs="+", help="Ordered UTF-8 JSON files. IDs are tracked within this run.")
    args = parser.parse_args()
    seen = {}
    failed = False
    for path in args.batches:
        try:
            with path.open("rb") as handle:
                result = validate_batch(handle.read(MAX_BYTES + 1), seen)
        except Invalid as error:
            failed = True
            result = dict(passed=False, code=error.code, field=error.field)
        except OSError:
            failed = True
            result = dict(passed=False, code="FILE_READ")
        print(json.dumps(dict(file=path.name, **result), ensure_ascii=True))
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
