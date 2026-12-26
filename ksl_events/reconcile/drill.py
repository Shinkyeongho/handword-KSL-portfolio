"""수락 → 발행 → 적재 사이에 문제를 넣고, 대사로 모두 찾은 뒤 빠진 것만 다시 적재합니다.

1. 수락: 배치를 검사해 Kafka에 발행하고 이벤트 ID, 내용 해시, 위치를 남깁니다.
2. 문제 넣기: 배치 재전송, 내용이 다른 배치, 수락하지 않은 기록, 적재 누락, 다른 컬렉션에 적재
3. 대사: 수락 기록, Kafka, 원장을 맞대어 넣은 문제를 정확한 ID로 찾는지 봅니다.
4. 복구: 빠진 위치만 다시 적재하고, 원장의 지표가 수락 기록의 지표와 같은지 봅니다.
"""
from dataclasses import dataclass

from ..checks import require
from ..contract.fingerprint import fingerprint
from .accept import ACCEPTED, REFUSED
from .checklist import Checklist
from .classify import classify
from .fixtures import build_batches, conflicting_copy, events_of
from .injection import DROPPED, WRONG_TARGET, altered_copy, plan_injection
from .metrics import metrics

RESENT_BATCHES = (3, 11)
CONFLICT_BATCH = 5
ALTERED_BATCH = 7


@dataclass(frozen=True)
class Volume:
    """수락과 발행이 끝난 뒤의 건수입니다. 뒤의 검사가 이 값으로 예상 건수를 계산합니다."""
    events: int
    retransmitted: int
    kafka_records: int

    @property
    def loaded_at_first(self):
        return self.events - DROPPED - WRONG_TARGET


class ReconcileDrill:
    """수락(api), 토픽(topic), 원장(ledger), 적재기(loader), 결과 폴더(results)를 밖에서 받습니다."""

    def __init__(self, api, topic, ledger, loader, results):
        self.api = api
        self.topic = topic
        self.ledger = ledger
        self.loader = loader
        self.results = results
        self.checks = Checklist()

    def run(self):
        """요약에 넣을 값을 돌려줍니다. 결과 파일은 단계마다 저장합니다."""
        batches = build_batches()
        self.accept_batches(batches)
        self.refuse_conflict(batches[CONFLICT_BATCH])
        altered, sent = self.publish_altered(batches[ALTERED_BATCH])
        plan = plan_injection(self.api.log, altered["event_id"])
        volume = self.count_volume()
        injection = self.save_accepted(plan, altered, sent, volume)
        loads = self.load_with_faults(plan, volume)
        accepted_metrics = metrics([event for raw in batches for event in events_of(raw)])
        before, details = self.reconcile("before-repair")
        self.expect_detected(before, details, plan, volume)
        metrics_before = metrics(self.ledger.events())
        loads["repair"] = self.repair(details["repair_positions"])
        after, _ = self.reconcile("after-repair")
        self.expect_repaired(after, volume)
        self.compare_metrics(accepted_metrics, metrics_before, metrics(self.ledger.events()))
        return dict(batches=len(batches), accepted_unique_events=volume.events,
                    retransmitted_deliveries=volume.retransmitted, kafka_records=volume.kafka_records,
                    injection=injection, loader=loads, before_repair=before, after_repair=after)

    def accept_batches(self, batches):
        for index, raw in enumerate(batches):
            self._accept(f"b{index:02d}", raw)
        for index in RESENT_BATCHES:
            self._accept(f"b{index:02d}-resend", batches[index])

    def _accept(self, batch_id, raw):
        require(self.api.accept(batch_id, raw) == ACCEPTED, f"batch {batch_id} was not accepted")

    def refuse_conflict(self, raw):
        """같은 ID에 다른 내용이 오면 배치 전체를 거부하고 Kafka에 아무것도 쓰지 않아야 합니다."""
        before = self.topic.end_offsets()
        status = self.api.accept(f"b{CONFLICT_BATCH:02d}-conflict", conflicting_copy(raw))
        self.checks.expect("conflict batch rejected with EVENT_ID_CONFLICT",
                           (status, self.api.responses[-1].get("code")), (REFUSED, "EVENT_ID_CONFLICT"))
        self.checks.expect("rejected batch published nothing", self.topic.end_offsets(), before)

    def publish_altered(self, raw):
        """수락 경로 밖에서 같은 ID, 다른 내용의 기록을 Kafka에 넣습니다."""
        source = next(event for event in events_of(raw) if event["event_type"] == "recognition_result")
        altered = altered_copy(source)
        return altered, self.api.publish_unaccepted(altered)

    def count_volume(self):
        events = len({row["event_id"] for row in self.api.log})
        return Volume(events, len(self.api.log) - events, sum(self.topic.end_offsets().values()))

    def save_accepted(self, plan, altered, sent, volume):
        injection = dict(resend_batches=list(RESENT_BATCHES), retransmitted_events=volume.retransmitted,
                         conflict_batch=CONFLICT_BATCH, rogue_event_id=altered["event_id"],
                         rogue_position=[sent.partition, sent.offset], dropped_positions=plan.skipped_positions,
                         rescued_by_retransmission=plan.rescued_event_id,
                         wrong_target_positions=list(plan.wrong_target.values()), replay_positions=len(plan.replay))
        self.results.save("injection-plan.json", injection)
        self.results.save("accept-responses.json", self.api.responses)
        self.results.save("accept-log.json", self.api.log)
        return injection

    def load_with_faults(self, plan, volume):
        """처음 적재에서 일부를 빠뜨리고, 이미 적재한 구간을 다시 읽어도 원장이 그대로인지 봅니다."""
        expect = self.checks.expect
        initial = self.loader.load("initial", skip=plan.skipped_positions,
                                   wrong_target=list(plan.wrong_target.values()))
        expect("loader read every record", initial["read"], volume.kafka_records)
        expect("loader dropped the injected positions", initial["dropped_injected"], DROPPED + 1)
        expect("loader wrote to the wrong collection", initial["inserted_wrong_target"], WRONG_TARGET)
        expect("ledger inserts", initial["inserted_ledger"], volume.loaded_at_first)
        expect("retransmissions ignored as same content", initial["duplicate_same_content"],
               volume.retransmitted - 1)
        expect("rogue record kept out as conflict", initial["duplicate_conflict"], 1)
        replayed = self.loader.load("offset-replay", only=plan.replay)
        expect("offset replay read", replayed["read"], len(plan.replay))
        expect("offset replay changed nothing", (replayed["inserted_ledger"], replayed["duplicate_same_content"]),
               (0, len(plan.replay)))
        return dict(initial=initial, offset_replay=replayed)

    def reconcile(self, name):
        records = [dict(event_id=event["event_id"], sha256=fingerprint(event), partition=partition, offset=offset)
                   for partition, offset, event in self.topic.read_all()]
        report, details = classify(self.api.log, records, self.ledger.positions(), self.ledger.other_targets())
        report["load_conflict_log_rows"] = self.ledger.conflict_rows()
        self.results.save(f"reconcile-{name}.json", dict(report=report, details=details))
        return report, details

    def expect_detected(self, report, details, plan, volume):
        self.checks.expect_all("before repair", report, dict(
            accepted_events=volume.events, accepted_deliveries=volume.events + volume.retransmitted,
            retransmitted_events=volume.retransmitted, kafka_records=volume.kafka_records, missing_publish=0,
            unaccepted_kafka_records=1, kafka_content_conflicts=1, unknown_kafka_event_ids=0,
            matched=volume.loaded_at_first, matched_from_retransmission=1,
            missing_load_not_loaded=DROPPED, missing_load_wrong_target=WRONG_TARGET,
            ledger_content_mismatch=0, ledger_position_not_accepted=0, unexpected_ledger_ids=0,
            load_conflict_log_rows=1, ledger_complete_and_correct=False))
        self.checks.expect("detected dropped IDs are the injected ones",
                           details["missing_load_not_loaded"], sorted(plan.dropped))
        self.checks.expect("detected wrong-target IDs are the injected ones",
                           details["missing_load_wrong_target"], sorted(plan.wrong_target))

    def repair(self, positions):
        """대사가 알려 준 위치만 다시 읽습니다. 넣은 문제의 목록은 쓰지 않습니다."""
        repaired = self.loader.load("repair", only=positions)
        self.checks.expect("repair inserted only the missing events", (repaired["read"], repaired["inserted_ledger"]),
                           (DROPPED + WRONG_TARGET, DROPPED + WRONG_TARGET))
        return repaired

    def expect_repaired(self, report, volume):
        self.checks.expect_all("after repair", report, dict(
            matched=volume.events, missing_load=0, ledger_content_mismatch=0, unexpected_ledger_ids=0,
            ledger_complete_and_correct=True, stale_copies_in_other_targets=WRONG_TARGET))

    def compare_metrics(self, accepted, before, after):
        self.checks.expect("metrics before repair differ from accepted events", before != accepted, True)
        self.checks.expect("metrics after repair equal accepted events", after == accepted, True)
        self.results.save("metrics.json", dict(accepted_oracle=accepted, ledger_before_repair=before,
                                               ledger_after_repair=after))
