"""앱이 한 번에 보내는 이벤트 묶음을 검사하고, 처음 온 이벤트와 재전송을 구분합니다."""
from collections import Counter
import json

from .errors import Invalid
from .event import validate_event
from .values import utc_timestamp

MAX_BYTES = 1_000_000
MAX_EVENTS = 100
BATCH_FIELDS = {"events", "count", "sent_at"}

NEW = "new"
RETRANSMISSION = "retransmission"


def validate_batch(raw, seen):
    """모든 이벤트가 맞을 때만 seen(event_id → 내용 해시)에 반영합니다.

    하나라도 어긋나면 배치 전체를 거부하고 seen은 그대로 둡니다.
    """
    batch = _read_json(raw)
    if not isinstance(batch, dict) or batch.keys() != BATCH_FIELDS:
        raise Invalid("BATCH_SHAPE", "batch")
    sent_at = utc_timestamp(batch["sent_at"], "sent_at")
    events = batch["events"]
    if not isinstance(events, list) or not 1 <= len(events) <= MAX_EVENTS:
        raise Invalid("BATCH_SIZE", "events")
    if type(batch["count"]) is not int or batch["count"] != len(events):
        raise Invalid("BATCH_COUNT", "count")
    pending, results = {}, []
    for index, event in enumerate(events):
        try:
            results.append(_classify(event, seen, pending))
        except Invalid as error:
            raise Invalid(error.code, f"events[{index}].{error.field}") from error
    seen.update(pending)
    return dict(passed=True, sent_at_utc=sent_at, counts=dict(Counter(row["status"] for row in results)),
                events=results)


def _classify(event, seen, pending):
    """같은 event_id가 앞서 있었으면 내용을 비교합니다. pending은 이 배치에서 먼저 본 이벤트입니다."""
    checked = validate_event(event)
    key, digest = event["event_id"], checked["sha256"]
    previous = pending.get(key, seen.get(key))
    if previous is not None and digest != previous:
        raise Invalid("EVENT_ID_CONFLICT", "event_id")
    pending[key] = digest
    return dict(checked, event_id=key, event_type=event["event_type"],
                status=NEW if previous is None else RETRANSMISSION)


def _read_json(raw):
    if len(raw) > MAX_BYTES:
        raise Invalid("BODY_LIMIT", "body")
    try:
        return json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_keys, parse_constant=_refuse_constant)
    except Invalid:
        raise
    except (ValueError, RecursionError) as error:
        raise Invalid("JSON", "body") from error


def _unique_keys(pairs):
    """표준 JSON 읽기는 같은 키가 두 번 있으면 뒤의 값만 남기므로, 직접 확인합니다."""
    result = {}
    for key, value in pairs:
        if key in result:
            raise Invalid("DUPLICATE_JSON_KEY", key)
        result[key] = value
    return result


def _refuse_constant(value):
    """NaN과 Infinity는 표준 JSON이 아닙니다."""
    raise Invalid("NONFINITE_JSON", "body")
