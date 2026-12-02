"""Commit a synthetic micro-batch, fail before its checkpoint commit, then replay."""
from collections import Counter
import json
from pathlib import Path
from uuid import uuid4

from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic
from pymongo import MongoClient
from pymongo.write_concern import WriteConcern
from pyspark.errors import StreamingQueryException

from spark_lab import spark_session

ROOT = Path("/portfolio")
BROKER = "kafka:9092"
MARKER = "LAB_FAILURE_AFTER_DB_COMMIT"


def main():
    events = json.loads((ROOT / "fixtures/mobile_v1_batch.json").read_text(encoding="utf-8"))["events"]
    expected = Counter(event["event_type"] for event in events)
    run = uuid4().hex[:8]
    topic = f"ksl-recovery-{run}"
    checkpoint = ROOT / "runtime" / topic
    admin = KafkaAdminClient(bootstrap_servers=BROKER)
    try:
        admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
    finally:
        admin.close()
    with KafkaProducer(bootstrap_servers=BROKER, acks="all") as producer:
        for event in events:
            producer.send(topic, partition=0, key=event["user_id"].encode(),
                          value=json.dumps(event).encode()).get(timeout=15)

    print(f"scenario=db_commit_before_checkpoint topic={topic} events={len(events)}", flush=True)
    spark = spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        with MongoClient("mongodb://mongo-rs:27017/?replicaSet=rsAdvanced",
                         serverSelectionTimeoutMS=10000) as client:
            db = client[f"sign_public_recovery_{run}"]
            ledger = db.create_collection("ledger")
            counts = db.create_collection("event_counts")
            stream = (spark.readStream.format("kafka")
                      .option("kafka.bootstrap.servers", BROKER).option("subscribe", topic)
                      .option("startingOffsets", "earliest").option("failOnDataLoss", "true")
                      .load().selectExpr("offset", "CAST(value AS STRING) AS payload"))

            def run_once(fail):
                def sink(batch, batch_id):
                    rows = batch.collect()
                    if not rows:
                        return
                    assert sorted(row.offset for row in rows) == list(range(len(events)))

                    def transaction(session):
                        changed = 0
                        for row in rows:
                            event = json.loads(row.payload)
                            key = {"_id": event["event_id"]}
                            saved = ledger.update_one(
                                key, {"$setOnInsert": {"payload": row.payload, "offset": row.offset}},
                                upsert=True, session=session,
                            )
                            if saved.upserted_id is None:
                                assert ledger.find_one(key, session=session)["payload"] == row.payload
                                continue
                            counts.update_one({"_id": event["event_type"]}, {"$inc": {"count": 1}},
                                              upsert=True, session=session)
                            changed += 1
                        return changed

                    with client.start_session() as session:
                        applied = session.with_transaction(transaction,
                            write_concern=WriteConcern(w="majority", j=True))
                    print(f"batch={batch_id} read={len(rows)} applied={applied}", flush=True)
                    assert applied == (len(events) if fail else 0)
                    if fail:
                        raise RuntimeError(MARKER)

                query = (stream.writeStream.foreachBatch(sink)
                         .option("checkpointLocation", checkpoint.as_uri())
                         .trigger(availableNow=True).start())
                try:
                    if not query.awaitTermination(120):
                        raise TimeoutError("Recovery query did not finish")
                finally:
                    if query.isActive:
                        query.stop()

            def check_outputs():
                assert ledger.count_documents({}) == len(events)
                assert {row["_id"]: row["count"] for row in counts.find()} == dict(expected)
                assert {row["_id"]: json.loads(row["payload"]) for row in ledger.find()} == {
                    event["event_id"]: event for event in events}

            try:
                run_once(fail=True)
            except StreamingQueryException as error:
                if MARKER not in str(error):
                    raise
            else:
                raise AssertionError("Expected the injected query failure")

            commit = checkpoint / "commits" / "0"
            check_outputs()
            assert not commit.exists()
            print("after_failure: db_committed=True checkpoint_commit=False", flush=True)
            run_once(fail=False)
            check_outputs()
            assert commit.exists()
            print("PASS: replay preserved the ledger and all 7 event-type counts", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
