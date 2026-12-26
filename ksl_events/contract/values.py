"""값 하나가 약속한 형식인지 보는 검사입니다. JSON의 true가 숫자 1로 통하지 않도록 자료형을 정확히 봅니다."""
from datetime import datetime, timezone
import re

from .errors import Invalid

TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})")
FRACTION = re.compile(r"\.(\d+)")


def any_text(value):
    return isinstance(value, str)


def filled_text(value):
    return isinstance(value, str) and bool(value.strip())


def boolean(value):
    return type(value) is bool


def ratio(value):
    return type(value) in (int, float) and 0 <= value <= 1


def at_least(minimum):
    return lambda value: type(value) is int and value >= minimum


def one_of(allowed):
    return lambda value: isinstance(value, str) and value in allowed


def probabilities(labels):
    """단어별 확률 표입니다. 비어 있으면 안 됩니다."""
    return lambda value: (isinstance(value, dict) and bool(value)
                          and all(label in labels and ratio(share) for label, share in value.items()))


def to_utc(value):
    """Python 3.10은 소수점 아래 3자리와 6자리만 읽으므로, 언제나 6자리로 맞춰 읽습니다."""
    padded = FRACTION.sub(lambda found: f".{found[1]:0<6}", value)
    return datetime.fromisoformat(padded.replace("Z", "+00:00")).astimezone(timezone.utc)


def utc_timestamp(value, field):
    """시간대가 적힌 시각을 UTC로 바꿉니다. 시간대가 없으면 거부합니다."""
    if not isinstance(value, str) or not TIMESTAMP.fullmatch(value):
        raise Invalid("TIMESTAMP", field)
    try:
        moment = to_utc(value)
    except (ValueError, OverflowError) as error:
        raise Invalid("TIMESTAMP", field) from error
    return moment.isoformat().replace("+00:00", "Z")
