"""Accept -> publish -> load reconciliation drill on the Compose Kafka/Spark/MongoDB (synthetic input).

Run it in the driver container (see docs/runbook.md). Results go to runtime/reconcile_<session>/.

1. Accept: validate each batch with mobile_batch.py, publish every event to Kafka
   (key=user_id, 3 partitions) and record event_id, content hash and (partition, offset).
2. Inject: two whole-batch retransmissions, one rejected conflict batch, one record written to Kafka
   outside the accept path with changed content, accepted records dropped by the loader, records
   written to a wrong collection, and an offset range replayed after loading.
3. Load with Spark, reconcile accept log / Kafka / ledger, and require every injected case to be
   detected with the planned count.
4. Replay only the missing positions, reconcile again, and compare the ledger metrics with the
   metrics of the accepted events.
"""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from uuid import uuid4

from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import NewTopic
from pymongo import MongoClient

import mobile_batch
from reconcile_core import classify, metrics
from reconcile_fixtures import build_batches, conflicting_copy, events_of

ROOT = Path(__file__).resolve().parent
BROKER = "kafka:9092"
MONGO = "mongodb://mongo-rs:27017/?replicaSet=rsAdvanced"
EXECUTED_BY = os.environ.get("RECONCILE_EXECUTED_BY", "local_cli")
PARTITIONS = 3
RESEND = (3, 11)
CONFLICT_BATCH = 5
ROGUE_BATCH = 7
REPLAY_OFFSETS = 30
DROPPED, WRONG = 6, 5



class Drill:
    def __init__(self):
        now = datetime.now(timezone(timedelta(hours=9)))
        self.session = f"{now:%Y%m%d_%H%M%S}_{uuid4().hex[:8]}"
        self.topic = "ksl.reconcile." + self.session
        self.database = "sign_personal_reconcile_" + self.session.replace("_", "")
        self.output = ROOT / "runtime" / ("reconcile_" + self.session)
        self.runtime = self.output / "plans"
        self.runtime.mkdir(parents=True)
        self.mongo = MongoClient(MONGO, serverSelectionTimeoutMS=10000)
        self.db = self.mongo[self.database]
        self.accept_log, self.responses, self.commands = [], [], []
        self.seen = {}

    def save(self, name, value):
        (self.output / name).write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    def create_topic(self):
        with closing(KafkaAdminClient(bootstrap_servers=BROKER)) as admin:
            admin.create_topics([NewTopic(self.topic, PARTITIONS, 1)])
        self.producer = KafkaProducer(bootstrap_servers=BROKER, acks="all", linger_ms=5)

    def accept(self, batch_id, raw):
        """Personal stand-in for POST /v1/events: 202 only after every event is acknowledged by Kafka."""
        try:
            checked = mobile_batch.validate_batch(raw, self.seen)
        except mobile_batch.Invalid as error:
            self.responses.append(dict(batch_id=batch_id, status=422, code=error.code, field=error.field))
            return 422
        events = events_of(raw)
        futures = []
        for event in events:
            value = json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            futures.append(self.producer.send(self.topic, key=event["user_id"].encode("utf-8"), value=value,
                                              headers=[("event_id", event["event_id"].encode("ascii"))]))
        self.producer.flush()
        for event, result, future in zip(events, checked["events"], futures):
            meta = future.get(timeout=30)
            self.accept_log.append(dict(batch_id=batch_id, event_id=event["event_id"], sha256=result["sha256"],
                                        status=result["status"], partition=meta.partition, offset=meta.offset))
        self.responses.append(dict(batch_id=batch_id, status=202, counts=checked["counts"]))
        return 202

    def end_offsets(self):
        with closing(KafkaConsumer(bootstrap_servers=BROKER)) as consumer:
            parts = [TopicPartition(self.topic, p) for p in range(PARTITIONS)]
            return {tp.partition: offset for tp, offset in consumer.end_offsets(parts).items()}

    def kafka_records(self):
        ends = self.end_offsets()
        records = []
        with closing(KafkaConsumer(bootstrap_servers=BROKER, enable_auto_commit=False,
                                   consumer_timeout_ms=5000)) as consumer:
            parts = [TopicPartition(self.topic, p) for p in range(PARTITIONS)]
            consumer.assign(parts)
            consumer.seek_to_beginning(*parts)
            while len(records) < sum(ends.values()):
                batch = consumer.poll(timeout_ms=2000)
                if not batch:
                    break
                for messages in batch.values():
                    for message in messages:
                        event = json.loads(message.value.decode("utf-8"))
                        records.append(dict(event_id=event["event_id"], sha256=mobile_batch.fingerprint(event),
                                            partition=message.partition, offset=message.offset))
        assert len(records) == sum(ends.values()), "Kafka scan did not reach the end offsets"
        return records

    def ledger(self):
        return {doc["_id"]: dict(sha256=doc["payload_sha256"], partition=doc["partition"], offset=doc["offset"])
                for doc in self.db.ledger.find({}, {"payload_sha256": 1, "partition": 1, "offset": 1})}

    def ledger_events(self):
        return [json.loads(doc["payload"]) for doc in self.db.ledger.find({}, {"payload": 1})]

    def reconcile(self, name):
        report, details = classify(self.accept_log, self.kafka_records(), self.ledger(),
                                   {"ledger_staging": {d["_id"] for d in self.db.ledger_staging.find({}, {"_id": 1})}})
        report["load_conflict_log_rows"] = self.db.load_conflicts.count_documents({})
        self.save(f"reconcile-{name}.json", dict(report=report, details=details))
        return report, details

    def load(self, label, **positions):
        plan_path = self.runtime / f"plan-{label}.json"
        stats_path = self.output / f"loader-{label}.json"
        plan = dict(label=label, topic=self.topic, broker=BROKER, mongo=MONGO,
                    database=self.database, ledger="ledger", wrong_collection="ledger_staging",
                    output=str(stats_path), **positions)
        plan_path.write_text(json.dumps(plan, indent=2) + "\n", encoding="utf-8")
        args = [sys.executable, "-B", str(ROOT / "reconcile_loader.py"), "--plan", str(plan_path)]
        start = time.perf_counter()
        result = subprocess.run(args, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=900)
        elapsed = time.perf_counter() - start
        (self.runtime / f"loader-{label}.log").write_text(result.stdout + result.stderr, encoding="utf-8")
        self.commands.append(dict(label=label, arguments=args, exit_code=result.returncode, elapsed_seconds=elapsed))
        if result.returncode:
            raise RuntimeError(f"loader {label} exited {result.returncode}: {result.stderr[-2000:]}")
        return json.loads(stats_path.read_text(encoding="utf-8"))

    def run(self):
        checks = []

        def expect(name, actual, wanted):
            checks.append(dict(check=name, expected=wanted, actual=actual, passed=actual == wanted))

        self.db.ledger.create_index("offset")  # creates the collection; _id is the unique event_id key
        self.db.ledger_staging.create_index("offset")
        self.create_topic()
        batches = build_batches()
        for index, raw in enumerate(batches):
            assert self.accept(f"b{index:02d}", raw) == 202
        for index in RESEND:
            assert self.accept(f"b{index:02d}-resend", batches[index]) == 202
        before_conflict = self.end_offsets()
        conflict_status = self.accept(f"b{CONFLICT_BATCH:02d}-conflict", conflicting_copy(batches[CONFLICT_BATCH]))
        expect("conflict batch rejected with EVENT_ID_CONFLICT", (conflict_status, self.responses[-1].get("code")),
               (422, "EVENT_ID_CONFLICT"))
        expect("rejected batch published nothing", self.end_offsets(), before_conflict)

        rogue_source = next(e for e in events_of(batches[ROGUE_BATCH]) if e["event_type"] == "recognition_result")
        rogue = dict(rogue_source, outcome="unknown" if rogue_source["outcome"] != "unknown" else "unsure")
        if "is_correct" in rogue:
            rogue["is_correct"] = False
            rogue.pop("predicted_word", None)
            rogue.pop("confidence", None)
        meta = self.producer.send(self.topic, key=rogue["user_id"].encode("utf-8"),
                                  value=json.dumps(rogue, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
                                  ).get(timeout=30)
        self.producer.flush()
        self.producer.close()

        unique = {}
        for row in self.accept_log:
            unique.setdefault(row["event_id"], row)
        resent_ids = {row["event_id"] for row in self.accept_log if row["status"] == "retransmission"}
        replay = sorted([row["partition"], row["offset"]] for row in self.accept_log
                        if row["partition"] == 0 and row["offset"] < REPLAY_OFFSETS)
        replay_set = {tuple(p) for p in replay}
        candidates = sorted((row["partition"], row["offset"], event_id) for event_id, row in unique.items()
                            if event_id not in resent_ids and event_id != rogue["event_id"]
                            and (row["partition"], row["offset"]) not in replay_set)
        chosen = candidates[::max(1, len(candidates) // (DROPPED + WRONG))][:DROPPED + WRONG]
        dropped = [[p, o] for p, o, _ in chosen[:DROPPED]]
        wrong = [[p, o] for p, o, _ in chosen[DROPPED:]]
        rescued = sorted((unique[e]["partition"], unique[e]["offset"], e) for e in resent_ids
                         if (unique[e]["partition"], unique[e]["offset"]) not in replay_set)[0]
        dropped.append([rescued[0], rescued[1]])
        total_records = sum(self.end_offsets().values())
        n_unique = len(unique)
        n_retrans = len(self.accept_log) - n_unique
        injection = dict(resend_batches=list(RESEND), retransmitted_events=n_retrans,
                         conflict_batch=CONFLICT_BATCH, rogue_event_id=rogue["event_id"],
                         rogue_position=[meta.partition, meta.offset], dropped_positions=dropped,
                         rescued_by_retransmission=rescued[2], wrong_target_positions=wrong,
                         replay_positions=len(replay))
        self.save("injection-plan.json", injection)
        self.save("accept-responses.json", self.responses)
        self.save("accept-log.json", self.accept_log)

        initial = self.load("initial", skip=dropped, wrong_target=wrong)
        expect("loader read every record", initial["read"], total_records)
        expect("loader dropped the injected positions", initial["dropped_injected"], DROPPED + 1)
        expect("loader wrote to the wrong collection", initial["inserted_wrong_target"], WRONG)
        expect("ledger inserts", initial["inserted_ledger"], n_unique - DROPPED - WRONG)
        expect("retransmissions ignored as same content", initial["duplicate_same_content"], n_retrans - 1)
        expect("rogue record kept out as conflict", initial["duplicate_conflict"], 1)
        replayed = self.load("offset-replay", only=replay)
        expect("offset replay read", replayed["read"], len(replay))
        expect("offset replay changed nothing", (replayed["inserted_ledger"], replayed["duplicate_same_content"]),
               (0, len(replay)))

        oracle = metrics([event for raw in batches for event in events_of(raw)])
        before, details = self.reconcile("before-repair")
        wanted = dict(accepted_events=n_unique, accepted_deliveries=n_unique + n_retrans,
                      retransmitted_events=n_retrans, kafka_records=total_records, missing_publish=0,
                      unaccepted_kafka_records=1, kafka_content_conflicts=1, unknown_kafka_event_ids=0,
                      matched=n_unique - DROPPED - WRONG, matched_from_retransmission=1,
                      missing_load_not_loaded=DROPPED, missing_load_wrong_target=WRONG,
                      ledger_content_mismatch=0, ledger_position_not_accepted=0, unexpected_ledger_ids=0,
                      load_conflict_log_rows=1, ledger_complete_and_correct=False)
        for key, value in wanted.items():
            expect(f"before repair: {key}", before[key], value)
        expect("detected dropped IDs are the injected ones", details["missing_load_not_loaded"],
               sorted(e for p, o, e in chosen[:DROPPED]))
        expect("detected wrong-target IDs are the injected ones", details["missing_load_wrong_target"],
               sorted(e for p, o, e in chosen[DROPPED:]))
        metrics_before = metrics(self.ledger_events())

        repair = self.load("repair", only=details["repair_positions"])
        expect("repair inserted only the missing events", (repair["read"], repair["inserted_ledger"]),
               (DROPPED + WRONG, DROPPED + WRONG))
        after, _ = self.reconcile("after-repair")
        for key, value in dict(matched=n_unique, missing_load=0, ledger_content_mismatch=0,
                               unexpected_ledger_ids=0, ledger_complete_and_correct=True,
                               stale_copies_in_other_targets=WRONG).items():
            expect(f"after repair: {key}", after[key], value)
        metrics_after = metrics(self.ledger_events())
        expect("metrics before repair differ from accepted events", metrics_before != oracle, True)
        expect("metrics after repair equal accepted events", metrics_after == oracle, True)
        self.save("metrics.json", dict(accepted_oracle=oracle, ledger_before_repair=metrics_before,
                                       ledger_after_repair=metrics_after))
        passed = all(c["passed"] for c in checks)
        summary = dict(created_at=datetime.now(timezone.utc).isoformat(), executed_by=EXECUTED_BY,
                       session=self.session, topic=self.topic, partitions=PARTITIONS, database=self.database,
                       batches=len(batches), accepted_unique_events=n_unique, retransmitted_deliveries=n_retrans,
                       kafka_records=total_records, injection=injection, loader=dict(initial=initial,
                       offset_replay=replayed, repair=repair), before_repair=before, after_repair=after,
                       checks=checks, passed=passed, commands=self.commands,
                       scope="synthetic input on one host; stand-in for the accept API; "
                             "not the team server, app or AWS")
        self.save("summary.json", summary)
        print(json.dumps(dict(passed=passed, checks=len(checks), failed=[c for c in checks if not c["passed"]],
                              output=str(self.output.relative_to(ROOT))), ensure_ascii=False, indent=2))
        return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(Drill().run())
