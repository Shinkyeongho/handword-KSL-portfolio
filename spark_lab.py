"""Shared Spark client for the isolated public lab."""
import os
from pathlib import Path

def spark_session():
    Path("/portfolio/runtime/ivy").mkdir(parents=True, exist_ok=True)
    os.environ["PYSPARK_PYTHON"]="/usr/bin/python3"
    os.environ["PYSPARK_DRIVER_PYTHON"]="/usr/bin/python3"
    from pyspark.sql import SparkSession
    return (SparkSession.builder.master("spark://spark-master:7077").appName("sign-personal-advanced")
        .config("spark.driver.host","advanced-driver").config("spark.driver.bindAddress","0.0.0.0")
        .config("spark.driver.port","38001").config("spark.blockManager.port","38002")
        .config("spark.driver.memory","1g").config("spark.executor.memory","512m")
        .config("spark.executor.cores","1").config("spark.cores.max","2")
        .config("spark.executor.instances","2").config("spark.dynamicAllocation.enabled","false")
        .config("spark.executorEnv.PYTHONPATH","/portfolio:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip")
        .config("spark.pyspark.python","/usr/bin/python3").config("spark.sql.shuffle.partitions","4")
        .config("spark.ui.enabled","false").config("spark.sql.session.timeZone","UTC")
        .config("spark.jars.ivy","/portfolio/runtime/ivy")
        .config("spark.jars.packages","org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1").getOrCreate())
