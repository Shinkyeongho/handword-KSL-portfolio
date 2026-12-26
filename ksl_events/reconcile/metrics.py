"""팀 보고서에서 쓰는 지표입니다. 원장과 수락 기록으로 각각 계산해 비교합니다."""
from collections import Counter, defaultdict

from ..contract.fields import FAILURES
from ..contract.values import to_utc

WINDOW_MINUTES = 5


def metrics(events):
    """분·단어별 연습 시도, 5분 미인식 비율, 사용자가 고치지 않은 답의 비율입니다. 시각은 UTC로 바꿔 셉니다."""
    of_type = defaultdict(list)
    for event in events:
        of_type[event["event_type"]].append(event)
    attempts = Counter(f"{_minute(event)}|{event['word']}" for event in of_type["practice_attempt"])
    results = of_type["recognition_result"]
    return dict(
        practice_attempts_per_minute_word=dict(sorted(attempts.items())),
        unrecognized_5min=unrecognized_ratio(results),
        wrong_word_results=sum(event["outcome"] == "wrong_word" for event in results),
        answer_selected=kept_answers(of_type["answer_selected"]),
        event_types={kind: len(group) for kind, group in sorted(of_type.items()) if group},
    )


def unrecognized_ratio(results):
    """다른 단어로 읽은 wrong_word는 분모에만 넣습니다."""
    windows = defaultdict(list)
    for event in results:
        windows[_window(event)].append(event["outcome"] in FAILURES)
    return {start: dict(numerator=sum(failed), denominator=len(failed), ratio=round(sum(failed) / len(failed), 6))
            for start, failed in sorted(windows.items())}


def kept_answers(answers):
    kept = sum(not event["was_corrected"] for event in answers)
    return dict(total=len(answers), without_correction=kept,
                rate=round(kept / len(answers), 6) if answers else None)


def _minute(event):
    return to_utc(event["event_time"]).strftime("%Y-%m-%dT%H:%M")


def _window(event):
    moment = to_utc(event["event_time"])
    start = moment.replace(minute=moment.minute - moment.minute % WINDOW_MINUTES, second=0, microsecond=0)
    return start.isoformat()
