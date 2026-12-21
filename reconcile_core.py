"""Pure classification for accept -> Kafka -> MongoDB ledger reconciliation and the team metrics.

Keys kept apart on purpose:
- logical identity: event_id (+ content SHA-256 of the sorted event JSON)
- delivery position: (partition, offset) in the Kafka topic
- retransmission: one event_id accepted more than once with the same content
"""
from collections import Counter, defaultdict
from datetime import datetime

FAILURES = {"unknown", "unsure", "hands_unseen", "no_hands", "too_short"}


def classify(accepted, kafka_records, ledger, other_targets):
    """Compare the three views and return counts plus the event IDs behind every count.

    accepted: accept-log rows {event_id, sha256, partition, offset, status}; one row per accepted delivery
    kafka_records: every record in the topic {event_id, sha256, partition, offset}
    ledger: {event_id: {sha256, partition, offset}} from the official ledger collection
    other_targets: {collection name: set of event_ids} for collections that must not hold ledger rows
    """
    by_event = defaultdict(list)
    for row in accepted:
        by_event[row["event_id"]].append(row)
    accepted_sha = {}
    for event_id, rows in by_event.items():
        digests = {row["sha256"] for row in rows}
        if len(digests) != 1:
            raise ValueError(f"accept log holds two contents for {event_id}")
        accepted_sha[event_id] = digests.pop()
    accepted_positions = {(row["partition"], row["offset"]): row["event_id"] for row in accepted}
    first_position = {event_id: (rows[0]["partition"], rows[0]["offset"]) for event_id, rows in by_event.items()}
    kafka_positions = {(r["partition"], r["offset"]) for r in kafka_records}

    unaccepted_records = [r for r in kafka_records if (r["partition"], r["offset"]) not in accepted_positions]
    kafka_conflicts = [r for r in kafka_records
                       if r["event_id"] in accepted_sha and r["sha256"] != accepted_sha[r["event_id"]]]
    unknown_kafka_ids = sorted({r["event_id"] for r in kafka_records if r["event_id"] not in accepted_sha})
    missing_publish = sorted({row["event_id"] for row in accepted
                              if (row["partition"], row["offset"]) not in kafka_positions})

    matched, from_retransmission, content_mismatch, position_not_accepted = [], [], [], []
    for event_id, doc in ledger.items():
        if event_id not in accepted_sha:
            continue
        position = (doc["partition"], doc["offset"])
        if doc["sha256"] != accepted_sha[event_id]:
            content_mismatch.append(event_id)
        elif accepted_positions.get(position) != event_id:
            position_not_accepted.append(event_id)
        else:
            matched.append(event_id)
            if position != first_position[event_id]:
                from_retransmission.append(event_id)
    unexpected_ledger_ids = sorted(set(ledger) - set(accepted_sha))
    missing = sorted(set(accepted_sha) - set(ledger))
    stray = {name: ids for name, ids in other_targets.items() if ids}
    in_other = set().union(*stray.values()) if stray else set()
    wrong_target = sorted(set(missing) & in_other)
    not_loaded = sorted(set(missing) - in_other)
    stale_copies = sorted((set(ledger) & in_other))

    report = dict(
        accepted_events=len(accepted_sha),
        accepted_deliveries=len(accepted),
        retransmitted_events=sum(1 for rows in by_event.values() if len(rows) > 1),
        extra_accepted_deliveries=len(accepted) - len(accepted_sha),
        kafka_records=len(kafka_records),
        missing_publish=len(missing_publish),
        unaccepted_kafka_records=len(unaccepted_records),
        kafka_content_conflicts=len(kafka_conflicts),
        unknown_kafka_event_ids=len(unknown_kafka_ids),
        ledger_documents=len(ledger),
        matched=len(matched),
        matched_from_retransmission=len(from_retransmission),
        missing_load=len(missing),
        missing_load_wrong_target=len(wrong_target),
        missing_load_not_loaded=len(not_loaded),
        ledger_content_mismatch=len(content_mismatch),
        ledger_position_not_accepted=len(position_not_accepted),
        unexpected_ledger_ids=len(unexpected_ledger_ids),
        stale_copies_in_other_targets=len(stale_copies),
    )
    report["ledger_complete_and_correct"] = (
        report["matched"] == report["accepted_events"] and report["unexpected_ledger_ids"] == 0
    )
    details = dict(
        missing_publish=missing_publish,
        unaccepted_kafka_positions=sorted([r["partition"], r["offset"]] for r in unaccepted_records),
        kafka_content_conflicts=sorted(r["event_id"] for r in kafka_conflicts),
        matched_from_retransmission=sorted(from_retransmission),
        missing_load_wrong_target=wrong_target,
        missing_load_not_loaded=not_loaded,
        ledger_content_mismatch=sorted(content_mismatch),
        ledger_position_not_accepted=sorted(position_not_accepted),
        unexpected_ledger_ids=unexpected_ledger_ids,
        stale_copies_in_other_targets=stale_copies,
        repair_positions=sorted(list(first_position[event_id]) for event_id in missing),
    )
    return report, details


def _minute(value):
    return value[:16]


def _five_minutes(value):
    moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return moment.replace(minute=moment.minute - moment.minute % 5, second=0, microsecond=0).isoformat()


def metrics(events):
    """Team-report metrics: per-minute practice attempts by word, 5-minute unrecognized ratio
    (wrong_word kept out of the numerator), and the share of answer_selected without correction."""
    attempts = Counter(f"{_minute(e['event_time'])}|{e['word']}" for e in events
                       if e["event_type"] == "practice_attempt")
    windows = defaultdict(lambda: [0, 0])
    wrong_word = 0
    for event in events:
        if event["event_type"] != "recognition_result":
            continue
        window = windows[_five_minutes(event["event_time"])]
        window[1] += 1
        if event["outcome"] in FAILURES:
            window[0] += 1
        wrong_word += event["outcome"] == "wrong_word"
    answers = [e for e in events if e["event_type"] == "answer_selected"]
    kept = sum(1 for e in answers if not e["was_corrected"])
    return dict(
        practice_attempts_per_minute_word=dict(sorted(attempts.items())),
        unrecognized_5min={k: dict(numerator=n, denominator=d, ratio=round(n / d, 6))
                           for k, (n, d) in sorted(windows.items())},
        wrong_word_results=wrong_word,
        answer_selected=dict(total=len(answers), without_correction=kept,
                             rate=round(kept / len(answers), 6) if answers else None),
        event_types=dict(sorted(Counter(e["event_type"] for e in events).items())),
    )
