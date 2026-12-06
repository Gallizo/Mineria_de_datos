import sys
import os

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import numpy as np
import mlflow
from pyspark.sql import SparkSession
from pyspark.ml.clustering import KMeans, GaussianMixture
from pyspark.ml.feature import VectorAssembler
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.clustering import GaussianMixture
from delta.tables import DeltaTable
from delta import configure_spark_with_delta_pip
import yfinance as yf
from datetime import datetime, timedelta
from pyspark.sql.window import Window
from hyperopt import hp, fmin, tpe, Trials, STATUS_OK

import numpy as np

builder = SparkSession.builder \
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")

spark = configure_spark_with_delta_pip(builder).getOrCreate()

"""
EJERCICIO 1: StructType
"""
"""
esquema=StructType([
    StructField("Fecha", DateType(), True),
    StructField("IBE.MC", FloatType(), True),
    StructField("REP.MC", FloatType(), True),
    StructField("NTGY.MC", FloatType(), True),
    StructField("ELE.MC", FloatType(), True),
    StructField("ENG.MC", FloatType(), True),
    StructField("RED.MC", FloatType(), True),
    StructField("SAN.MC", FloatType(), True),
    StructField("BBVA.MC", FloatType(), True),
    StructField("CABK.MC", FloatType(), True),
    StructField("BKT.MC", FloatType(), True),
    StructField("SAB.MC", FloatType(), True),
    StructField("UNI.MC", FloatType(), True),
    StructField("MAP.MC", FloatType(), True),
    StructField("ACS.MC", FloatType(), True),
    StructField("ANA.MC", FloatType(), True),
    StructField("ANE.MC", FloatType(), True),
    StructField("ACX.MC", FloatType(), True),
    StructField("MTS.MC", FloatType(), True),
    StructField("SCYR.MC", FloatType(), True),
    StructField("CLNX.MC", FloatType(), True),
    StructField("TEF.MC", FloatType(), True),
    StructField("AENA.MC", FloatType(), True),
    StructField("FER.MC", FloatType(), True),
    StructField("ITX.MC", FloatType(), True),
    StructField("AMS.MC", FloatType(), True),
    StructField("IAG.MC", FloatType(), True),
    StructField("GRF.MC", FloatType(), True),
    StructField("FDR.MC", FloatType(), True),
    StructField("SLR.MC", FloatType(), True),
    StructField("ROVI.MC", FloatType(), True),
    StructField("LOG.MC", FloatType(), True),
    StructField("IDR.MC", FloatType(), True),
    StructField("MEL.MC", FloatType(), True),
    StructField("PUIG.MC", FloatType(), True),
    StructField("COL.MC", FloatType(), True),
    StructField("MRL.MC", FloatType(), True),
])

#df= spark.read.csv("ibex35_close-2024.csv", header=True, sep=";", schema=esquema)
#df.printSchema()
#df.show(5)
"""

"""
EJERCICIO 2: Delta
"""
"""
df.write.mode("overwrite").format("delta").save("data/ibex_delta")
df_d= DeltaTable.forPath(spark, "data/ibex_delta")

print("filas antes:", df_d.toDF().count())
condicion=""
for col in df_d.toDF().columns:
    if col != "Fecha":
        if condicion != "":
            condicion += " OR "
        condicion += f"`{col}` < 1"

df_d.delete(condicion)

print("filas despues:", df_d.toDF().count())
"""

"""
EJERCICIO 3: añadir columnas
"""
"""
FECHA_INICIO = "2024-10-01"
FECHA_FIN = "2026-10-01"
tickers = ["IBE.MC", "SAN.MC", "BBVA.MC", "REP.MC", "ITX.MC"]
df=None
for ticker in tickers:
    pdf=yf.Ticker(ticker).history(start=FECHA_INICIO, end=FECHA_FIN, interval="1d")
    pdf.reset_index(inplace=True)
    df_aux=spark.createDataFrame(pdf)
    df_aux=df_aux.withColumn("Ticker", lit(ticker))
    if df is None:
        df=df_aux
    else:
        df=df.union(df_aux)

df.show(10)
df.write.mode("overwrite").parquet("./data/ibex")
"""
"""
df=df.withColumn("CLOSE_AJUSTADO", when(col("VOLUME")<100000, col("CLOSE")+col("CLOSE")*0.10).when(col("VOLUME")>10000000, col("CLOSE")*0.95).otherwise(col("CLOSE")))
df.select("Volume", "Close", "CLOSE_AJUSTADO").show(10)
"""

"""
EJERCICIO 4: grouBy
"""
"""
df.groupBy("Ticker").agg(
    avg("CLOSE").alias("MEDIA"),
    max("CLOSE").alias("MAXIMO"),
    min("CLOSE").alias("MINIMO")).show()
"""

"""
EJERCICIO 5: dia anterior
"""
"""
ventana=Window.partitionBy("TICKER").orderBy("DATE")
df=df.withColumn("VARIACION", when(abs(col("CLOSE")-lag("CLOSE").over(ventana))>300, (col("CLOSE")-lag("CLOSE").over(ventana)).cast("string")).otherwise("-"))
"""

"""
EJERCICIO 6: mes
"""
"""
df=df.withColumn("MES", month(col("DATE")))
df.select("MES", "DATE").show(5)
"""

"""
EJERCICIO 7: nuevo df
"""
#este ejercicio está bien hecho pero da error al ejecutarlo porq al no tener las variables q me pide no puedo hacerlo bien
"""
RESUMEN_SECTORES = df.groupBy("SECTORES").agg(
    avg("VENTAS").alias("MEDIA_VENTAS"),
    countDistinct("TICKER").alias("NUM_EMPRESAS"))
"""

"""
EJERCICIO 8: nuevo df
"""
"""
datos=df.filter(col("TICKER")=="BBVA.MC").orderBy(col("DATE").desc())
datos.show()
"""

"""
EJERCICIO 9: rentabilidad
"""
"""
ventana=Window.partitionBy("TICKER").orderBy("DATE")
rentabilidad=df.withColumn("RENTABILIDAD", (col("CLOSE")-lag("CLOSE").over(ventana))/lag("CLOSE").over(ventana)*100)
rentabilidad.orderBy(col("RENTABILIDAD").desc()).show(5)
rentabilidad.orderBy(col("RENTABILIDAD").asc_nulls_last()).show(5)
"""



"""
EJERCICIO 13: kmeans y gmn
"""
k=2

df_nuevo=spark.range(300).withColumn("x", rand(seed=1)).withColumn("y", rand(seed=2))

assembler=VectorAssembler(inputCols=["x","y"], outputCol="features")
df_nuevo=assembler.transform(df_nuevo)
df_nuevo.show()


kmeans=KMeans(k=2, seed=15)
modelo=kmeans.fit(df_nuevo)
predictions=modelo.transform(df_nuevo)
predictions.show()
evaluator=ClusteringEvaluator(featuresCol="features", predictionCol="prediction", metricName="silhouette")
silhouette_kmeans=evaluator.evaluate(predictions)
print(silhouette_kmeans)

gmn=GaussianMixture(k=2, seed=15)
modelo2=gmn.fit(df_nuevo)
predictions=modelo2.transform(df_nuevo)
silhouette_gmn=evaluator.evaluate(predictions)
print(silhouette_gmn)


"""
EJERCICIO 14: pipeline
"""
#dara error porq no existe df_otro pero esta bien hecho
"""
vec_assem=VectorAssembler(inputCols=["x","y"], outputCol="features")
km=KMeans(k=2, seed=15)
pipeline=Pipeline(stages=[vec_assem, km])
modelo=pipeline.fit(df_otro)
predictions=modelo.transform(df_otro)
"""

"""
EJERCICIO 15: hyperopt
"""
paco=spark.range(300).withColumn("x", rand(seed=1)).withColumn("y", rand(seed=2))

space={"k":hp.quniform("k", 2, 6, 1)}
def objective(params):
    k=int(params["k"])
    assembler=VectorAssembler(inputCols=["x","y"], outputCol="features")
    kmeans=KMeans(k=k, seed=3)
    pipeline=Pipeline(stages=[assembler, kmeans])
    modelo=pipeline.fit(paco)
    predictions=modelo.transform(paco)
    silhouette=evaluator.evaluate(predictions)
    return {"loss":-float(silhouette), "status":STATUS_OK}

trials=Trials()

best=fmin(
    fn=objective,
    space=space,
    algo=tpe.suggest,
    max_evals=10,
    trials=trials
)

#print(best)


"""
EJERCICIO 16: mlflow
"""


nuevos = spark.createDataFrame(
    [
        ("2026-01-02", 9.0, 9.1),
        ("2026-01-05", 11.0, 11.2)
    ],
    ["Fecha", "Open", "Close"]
)

nuevos = nuevos.withColumn("Fecha", to_date(col("Fecha")))

nuevos.show()




