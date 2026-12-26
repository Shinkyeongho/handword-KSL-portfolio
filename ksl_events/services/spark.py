"""Spark 세션과 Kafka 읽기 설정입니다."""
from contextlib import contextmanager
import os

from ..settings import RUNTIME

PYTHON = "/usr/bin/python3"
SPARK_PYTHONPATH = "/portfolio:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip"
KAFKA_CONNECTOR = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"
IVY_CACHE = RUNTIME / "ivy"

SHARED = {
    "spark.driver.memory": "1g",
    "spark.ui.enabled": "false",
    "spark.sql.session.timeZone": "UTC",
    "spark.jars.ivy": str(IVY_CACHE),
    "spark.jars.packages": KAFKA_CONNECTOR,
}
# Compose의 worker 두 개를 쓰는 스트리밍 실험용입니다. driver의 주소와 포트를 worker가 찾아옵니다.
CLUSTER = {
    "spark.driver.host": "advanced-driver", "spark.driver.bindAddress": "0.0.0.0",
    "spark.driver.port": "38001", "spark.blockManager.port": "38002",
    "spark.executor.memory": "512m", "spark.executor.cores": "1", "spark.cores.max": "2",
    "spark.executor.instances": "2", "spark.dynamicAllocation.enabled": "false",
    "spark.executorEnv.PYTHONPATH": SPARK_PYTHONPATH, "spark.pyspark.python": PYTHON,
    "spark.sql.shuffle.partitions": "4",
}
# driver 컨테이너 안에서만 도는 배치 적재용입니다.
LOCAL = {
    "spark.driver.host": "127.0.0.1", "spark.driver.bindAddress": "127.0.0.1",
    "spark.sql.shuffle.partitions": "2", "spark.sql.warehouse.dir": (RUNTIME / "warehouse").as_uri(),
}


def cluster_session():
    return _open_session("spark://spark-master:7077", "sign-personal-advanced", CLUSTER)


def local_session():
    return _open_session("local[2]", "ksl-reconcile-loader", LOCAL)


def _open_session(master, name, options):
    from pyspark.sql import SparkSession
    IVY_CACHE.mkdir(parents=True, exist_ok=True)
    os.environ.setdefault("PYSPARK_PYTHON", PYTHON)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", PYTHON)
    builder = SparkSession.builder.master(master).appName(name)
    for key, value in {**SHARED, **options}.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


@contextmanager
def running(query):
    """블록을 벗어나면 스트리밍 작업을 멈춥니다. 오류가 나도 뒤에 남기지 않습니다."""
    try:
        yield query
    finally:
        if query.isActive:
            query.stop()


def stream_topic(spark, broker, topic):
    """토픽을 처음부터 읽습니다. 읽기 전에 지워진 기록이 있으면 조용히 넘어가지 않고 멈춥니다."""
    return _topic_options(spark.readStream, broker, topic).option("failOnDataLoss", "true").load()


def read_topic(spark, broker, topic):
    """지금까지 쌓인 기록을 한 번에 읽습니다."""
    return _topic_options(spark.read, broker, topic).option("endingOffsets", "latest").load()


def _topic_options(reader, broker, topic):
    return (reader.format("kafka").option("kafka.bootstrap.servers", broker)
            .option("subscribe", topic).option("startingOffsets", "earliest"))
