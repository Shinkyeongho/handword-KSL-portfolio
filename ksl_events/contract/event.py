"""이벤트 하나를 필드 표와 맞춰 봅니다."""
from .errors import Invalid
from .fields import OUTCOMES, SHAPES, VALUE_CHECKS
from .fingerprint import fingerprint
from .values import one_of, utc_timestamp

SCHEMA_VERSION = 1


def validate_event(event):
    """UTC 시각과 내용 해시를 돌려줍니다. 어긋나면 처음 찾은 규칙 하나를 Invalid로 알립니다."""
    if not isinstance(event, dict):
        raise Invalid("TYPE", "event")
    _check_fields(event, _shape(event))
    if type(event["schema_version"]) is not int or event["schema_version"] != SCHEMA_VERSION:
        raise Invalid("SCHEMA_VERSION", "schema_version")
    for code, checks in VALUE_CHECKS:
        _check_values(event, code, checks)
    outcome = one_of(OUTCOMES[event["source"]])
    _check_values(event, "OUTCOME", {"outcome": outcome, "previous_outcome": outcome})
    _check_relations(event)
    return {"event_time_utc": utc_timestamp(event["event_time"], "event_time"), "sha256": fingerprint(event)}


def _shape(event):
    """이벤트 종류와 화면에 맞는 필드 표를 찾습니다."""
    kind, source = event.get("event_type"), event.get("source")
    if not isinstance(kind, str) or kind not in SHAPES:
        raise Invalid("EVENT_TYPE", "event_type")
    if not isinstance(source, str) or source not in SHAPES[kind]:
        raise Invalid("SOURCE", "source")
    return SHAPES[kind][source]


def _check_fields(event, shape):
    missing = shape.required - event.keys()
    if missing:
        raise Invalid("MISSING_FIELD", min(missing))
    unexpected = event.keys() - shape.required - shape.optional
    if unexpected:
        raise Invalid("EXTRA_FIELD", min(unexpected))


def _check_values(event, code, checks):
    for field, accepts in checks.items():
        if field in event and not accepts(event[field]):
            raise Invalid(code, field)


def _check_relations(event):
    """값 하나로는 알 수 없고, 두 필드를 함께 봐야 하는 규칙입니다."""
    if "is_correct" in event and event["is_correct"] != (event["outcome"] == "correct"):
        raise Invalid("OUTCOME_MISMATCH", "is_correct")
    if "success_count" in event and event["success_count"] > event["total_attempts"]:
        raise Invalid("COUNT_RELATION", "success_count")
