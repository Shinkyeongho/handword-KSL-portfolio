import argparse
import json
import math
import time
from pathlib import Path
from threading import Lock
from uuid import uuid4

from spark_lab import spark_session
from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic
from pymongo import MongoClient, UpdateOne
from pymongo.write_concern import WriteConcern

parser = argparse.ArgumentParser(description="Measure Kafka to Spark to MongoDB latency.")
parser.add_argument("--total", type=int, default=600)
parser.add_argument("--rate", type=int, default=60)
parser.add_argument("--trigger-ms", type=int, default=1000)
args = parser.parse_args()
if min(args.total, args.rate, args.trigger_ms) < 1:
    parser.error("--total, --rate and --trigger-ms must be positive")
total, target_rate = args.total, args.rate
print(f"config: total={total} target_rate={target_rate}/s trigger_ms={args.trigger_ms}", flush=True)
broker = "kafka:9092"
run_id = uuid4().hex[:8]
topic = f"mobile-load-{run_id}"
checkpoint = Path("/portfolio/runtime") / topic

admin = KafkaAdminClient(bootstrap_servers=broker)
try:
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
finally:
    admin.close()

spark = spark_session()
spark.sparkContext.setLogLevel("WARN")
mongo = MongoClient("mongodb://mongo-rs:27017/?replicaSet=rsAdvanced",
                    serverSelectionTimeoutMS=10000)
query = None
clock = time.perf_counter_ns
lock = Lock()
sent, written, backlog_samples = {}, {}, []

try:
    db = mongo[f"sign_mobile_load_{run_id}"]
    ledger = db.get_collection("events", write_concern=WriteConcern(w="majority", j=True))

    def write_batch(batch, batch_id):
        rows = batch.collect()
        if not rows:
            return
        spark_ready = clock()
        assert all(row.event_id for row in rows)
        ledger.bulk_write([
            UpdateOne(
                {"_id": row.event_id},
                {"$setOnInsert": {"topic": topic, "partition": row.partition,
                                  "offset": row.offset}},
                upsert=True,
            )
            for row in rows
        ])
        mongo_ack = clock()
        with lock:
            for row in rows:
                written.setdefault(row.event_id, (spark_ready, mongo_ack))

    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", broker)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .load()
        .selectExpr("partition", "offset",
                    "get_json_object(CAST(value AS STRING), '$.event_id') AS event_id")
    )
    query = (
        source.writeStream.foreachBatch(write_batch)
        .option("checkpointLocation", checkpoint.as_uri())
        .trigger(processingTime=f"{args.trigger_ms} milliseconds")
        .start()
    )

    def sample(phase):
        with lock:
            acknowledged = len(sent)
            stored = sum(event_id in written for event_id in sent)
        backlog = acknowledged - stored
        backlog_samples.append(backlog)
        print(f"{phase}: sent={acknowledged} stored={stored} backlog={backlog}", flush=True)
        return backlog

    with KafkaProducer(bootstrap_servers=broker, acks="all") as producer:
        def publish(event_id):
            payload = json.dumps({"event_id": event_id}).encode("utf-8")
            started = clock()
            producer.send(topic, partition=0, value=payload).get(timeout=15)
            return started, clock()

        publish("warmup")
        query.processAllAvailable()
        with lock:
            assert "warmup" in written
        print(f"topic={topic} database={db.name} warmup=done", flush=True)

        start = time.perf_counter()
        for index in range(total):
            time.sleep(max(0, start + index / target_rate - time.perf_counter()))
            event_id = f"load-{index:04d}"
            timestamps = publish(event_id)
            with lock:
                sent[event_id] = timestamps
            if (index + 1) % target_rate == 0:
                sample("load")
        publish_seconds = time.perf_counter() - start

    deadline = time.monotonic() + 90
    while sample("drain") > 0:
        if not query.isActive:
            raise RuntimeError(query.exception())
        if time.monotonic() >= deadline:
            raise TimeoutError("Some Kafka records did not reach MongoDB in time")
        time.sleep(1)
    query.processAllAvailable()

    with lock:
        samples = [(started, kafka_ack, *written[event_id])
                   for event_id, (started, kafka_ack) in sent.items()]
    assert len(samples) == total
    assert ledger.count_documents({"_id": {"$ne": "warmup"}}) == total

    def p95_ms(values):
        ordered = sorted(values)
        return ordered[math.ceil(0.95 * len(ordered)) - 1] / 1_000_000

    producer_ms = p95_ms(ack - start for start, ack, _, _ in samples)
    to_spark_ms = p95_ms(ready - start for start, _, ready, _ in samples)
    mongo_ms = p95_ms(done - ready for _, _, ready, done in samples)
    total_ms = p95_ms(done - start for start, _, _, done in samples)

    print(f"actual_publish_rate={total / publish_seconds:.1f}/s "
          f"peak_sampled_backlog={max(backlog_samples)}")
    print(f"p95_ms kafka_ack={producer_ms:.1f} send_to_spark_ready={to_spark_ms:.1f} "
          f"spark_ready_to_mongo_ack={mongo_ms:.1f} end_to_end={total_ms:.1f}")
    print(f"PASS: all {total} measured events persisted")
finally:
    if query is not None and query.isActive:
        query.stop()
    mongo.close()
    spark.stop()