import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession


def crear_spark_session():
    spark = (SparkSession.builder
             .appName("Practica4")
             .master("local[4]")
             .getOrCreate())

    spark.sparkContext.setLogLevel("WARN")

    return spark