"""수락 기록, Kafka, 원장을 맞대어 어느 단계에서 무엇이 빠졌는지 나눕니다. 외부 서비스를 쓰지 않습니다."""
from .accept_log import AcceptLog, position


# 보고에 건수만 넣지 않고, 어느 이벤트와 위치인지도 남기는 항목입니다.
DETAILS = ("missing_publish", "unaccepted_kafka_positions", "kafka_content_conflicts", "matched_from_retransmission",
           "missing_load_wrong_target", "missing_load_not_loaded", "ledger_content_mismatch",
           "ledger_position_not_accepted", "unexpected_ledger_ids", "stale_copies_in_other_targets")


def classify(accepted, kafka_records, ledger, other_targets):
    """(건수 보고, 건수마다의 이벤트 ID와 위치)를 돌려줍니다.

    accepted: 수락 기록 {event_id, sha256, partition, offset, status}의 목록
    kafka_records: 토픽에 있는 모든 기록 {event_id, sha256, partition, offset}의 목록
    ledger: 원장의 {event_id: {sha256, partition, offset}}
    other_targets: 원장 기록이 있으면 안 되는 컬렉션의 {이름: event_id 집합}
    """
    log = AcceptLog(accepted)
    found = {**compare_kafka(log, kafka_records), **compare_ledger(log, ledger),
             **compare_targets(log, ledger, other_targets)}
    missing = sorted(set(log.content) - set(ledger))
    details = {name: found[name] for name in DETAILS}
    details["repair_positions"] = sorted(list(log.first_position(event_id)) for event_id in missing)
    return _report(log, kafka_records, ledger, missing, {name: len(rows) for name, rows in found.items()}), details


def _report(log, kafka_records, ledger, missing, counts):
    accepted, deliveries = len(log.content), len(log.rows)
    return dict(
        accepted_events=accepted,
        accepted_deliveries=deliveries,
        retransmitted_events=len(log.retransmitted()),
        extra_accepted_deliveries=deliveries - accepted,
        kafka_records=len(kafka_records),
        missing_publish=counts["missing_publish"],
        unaccepted_kafka_records=counts["unaccepted_kafka_positions"],
        kafka_content_conflicts=counts["kafka_content_conflicts"],
        unknown_kafka_event_ids=counts["unknown_kafka_event_ids"],
        ledger_documents=len(ledger),
        matched=counts["matched"],
        matched_from_retransmission=counts["matched_from_retransmission"],
        missing_load=len(missing),
        missing_load_wrong_target=counts["missing_load_wrong_target"],
        missing_load_not_loaded=counts["missing_load_not_loaded"],
        ledger_content_mismatch=counts["ledger_content_mismatch"],
        ledger_position_not_accepted=counts["ledger_position_not_accepted"],
        unexpected_ledger_ids=counts["unexpected_ledger_ids"],
        stale_copies_in_other_targets=counts["stale_copies_in_other_targets"],
        ledger_complete_and_correct=counts["matched"] == accepted and counts["unexpected_ledger_ids"] == 0,
    )


def compare_kafka(log, records):
    """수락했는데 Kafka에 없는 것과, 수락하지 않았는데 Kafka에 있는 것을 찾습니다."""
    positions = {position(record) for record in records}
    return dict(
        missing_publish=sorted({row["event_id"] for row in log.rows if position(row) not in positions}),
        unaccepted_kafka_positions=sorted(list(position(record)) for record in records
                                          if position(record) not in log.event_at),
        kafka_content_conflicts=sorted(record["event_id"] for record in records if record["event_id"] in log
                                       and record["sha256"] != log.content[record["event_id"]]),
        unknown_kafka_event_ids=sorted({record["event_id"] for record in records} - set(log.content)),
    )


def compare_ledger(log, ledger):
    """원장에 있는 문서의 내용과 위치가 수락 기록과 같은지 봅니다."""
    found = dict(matched=[], matched_from_retransmission=[], ledger_content_mismatch=[],
                 ledger_position_not_accepted=[], unexpected_ledger_ids=[])
    for event_id, document in ledger.items():
        found[_ledger_state(log, event_id, document)].append(event_id)
    found["matched_from_retransmission"] = [event_id for event_id in found["matched"]
                                            if position(ledger[event_id]) != log.first_position(event_id)]
    return {name: sorted(event_ids) for name, event_ids in found.items()}


def _ledger_state(log, event_id, document):
    if event_id not in log:
        return "unexpected_ledger_ids"
    if document["sha256"] != log.content[event_id]:
        return "ledger_content_mismatch"
    if log.event_at.get(position(document)) != event_id:
        return "ledger_position_not_accepted"
    return "matched"


def compare_targets(log, ledger, other_targets):
    """원장에 없는 이벤트를, 다른 컬렉션에 잘못 들어간 것과 아예 적재되지 않은 것으로 나눕니다."""
    elsewhere = set().union(*other_targets.values())
    missing = set(log.content) - set(ledger)
    return dict(
        missing_load_wrong_target=sorted(missing & elsewhere),
        missing_load_not_loaded=sorted(missing - elsewhere),
        stale_copies_in_other_targets=sorted(set(ledger) & elsewhere),
    )
