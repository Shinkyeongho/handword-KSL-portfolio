"""Spark batch loader: Kafka positions -> MongoDB ledger (_id=event_id, topic, partition, offset, payload).

Runs inside the Compose driver container (local Spark). A JSON plan names the topic, the positions to read
and, for the drill only, positions to drop (accepted but never written) or to write to a wrong
collection. The ledger is insert-first: a later record with the same event_id and the same content
is counted as a duplicate; a different content is kept out of the ledger and logged as a conflict.
"""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path

CONNECTOR = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"


def fingerprint(event):
    """Same digest as mobile_batch.fingerprint: sorted ASCII JSON, SHA-256."""
    data = json.dumps(event, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(data.encode("ascii")).hexdigest()


def session():
    from pyspark.sql import SparkSession
    runtime = Path("/portfolio/runtime")
    (runtime / "ivy").mkdir(parents=True, exist_ok=True)
    os.environ.setdefault("PYSPARK_PYTHON", "/usr/bin/python3")
    return (SparkSession.builder.master("local[2]").appName("ksl-reconcile-loader")
            .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
            .config("spark.driver.memory", "1g").config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.warehouse.dir", (runtime / "warehouse").as_uri())
            .config("spark.jars.ivy", str(runtime / "ivy"))
            .config("spark.jars.packages", CONNECTOR).getOrCreate())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", required=True)
    plan = json.loads(Path(parser.parse_args().plan).read_text(encoding="utf-8"))
    only = {tuple(p) for p in plan["only"]} if plan.get("only") is not None else None
    skip = {tuple(p) for p in plan.get("skip", [])}
    wrong = {tuple(p) for p in plan.get("wrong_target", [])}
    topic, mongo, database = plan["topic"], plan["mongo"], plan["database"]
    ledger_name, wrong_name, label = plan["ledger"], plan["wrong_collection"], plan["label"]

    def write(rows):
        from pymongo import MongoClient
        from pymongo.errors import DuplicateKeyError
        client = MongoClient(mongo, serverSelectionTimeoutMS=10000)
        db = client[database]
        stats = Counter()
        for row in rows:  # one Spark partition per Kafka partition, rows in offset order
            position = (row.partition, row.offset)
            if only is not None and position not in only:
                continue
            stats["read"] += 1
            if position in skip:
                stats["dropped_injected"] += 1
                continue
            event = json.loads(row.value)
            digest = fingerprint(event)
            target = wrong_name if position in wrong else ledger_name
            doc = dict(_id=event["event_id"], topic=topic, partition=row.partition, offset=row.offset,
                       payload=row.value, payload_sha256=digest, loaded_by=label)
            try:
                db[target].insert_one(doc)
                stats["inserted_wrong_target" if position in wrong else "inserted_ledger"] += 1
            except DuplicateKeyError:
                existing = db[target].find_one({"_id": event["event_id"]}, {"payload_sha256": 1})
                if existing["payload_sha256"] == digest:
                    stats["duplicate_same_content"] += 1
                else:
                    stats["duplicate_conflict"] += 1
                    db["load_conflicts"].insert_one(dict(
                        event_id=event["event_id"], partition=row.partition, offset=row.offset,
                        payload_sha256=digest, ledger_sha256=existing["payload_sha256"], loaded_by=label))
        client.close()
        yield dict(stats)

    spark = session()
    try:
        frame = (spark.read.format("kafka").option("kafka.bootstrap.servers", plan["broker"])
                 .option("subscribe", topic).option("startingOffsets", "earliest")
                 .option("endingOffsets", "latest").load()
                 .selectExpr("partition", "offset", "CAST(value AS STRING) AS value"))
        totals = Counter()
        partitions = frame.rdd.getNumPartitions()
        for part in frame.rdd.mapPartitions(write).collect():
            totals.update(part)
    finally:
        spark.stop()
    result = dict(label=label, spark_partitions=partitions, **{k: totals.get(k, 0) for k in (
        "read", "dropped_injected", "inserted_ledger", "inserted_wrong_target",
        "duplicate_same_content", "duplicate_conflict")})
    Path(plan["output"]).write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
