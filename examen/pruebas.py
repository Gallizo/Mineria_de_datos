import sys
import os

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import numpy as np
import mlflow
from pyspark.ml.feature import StandardScaler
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


# ejc 1.1
df=spark.read.csv("./datos_ejercicios/ibex.csv", sep=",", header=True)
#df.printSchema()
#print(df.count())

# ejc 1.2 ---------------------------------------------------------------------------------------------------------------------
esquema=StructType([
    StructField("Fecha", DateType(), False),
    StructField("Ticker", StringType(), False),
    StructField("Open", FloatType(), True),
    StructField("High", FloatType(), True),
    StructField("Low", FloatType(), True),
    StructField("Close", FloatType(), True),
    StructField("Volume", LongType(), True)
])

df=spark.read.csv("./datos_ejercicios/ibex.csv", sep=",", header=True, schema=esquema)
#df.printSchema()


# ejc 1.3
#df.filter(col("Ticker")=="SAN").select("Fecha", "Close").orderBy(col("Fecha").desc()).show(5)


# ejc 1.4
#print(df.filter(col("close")<1).count())


# ejc 1.5
#empresas=df.select("Ticker").distinct()
#print(empresas.count())
#empresas.show()


# ejc 1.6 --------------------------------------------------------------------------------------------------------------------------
#print(df.filter("Ticker=='BBVA' OR Ticker=='SAN'").filter("Volume>10000000").count())


# ejc 2.1
df=df.withColumn("Diferencia", col("Close")-col("Open"))
#print(df.filter("Diferencia>0").count())


# ejc 2.2
df=df.withColumn("Liquidez", when(col("Volume")<100000, "Baja").when(col("Volume")>10000000, "Alta").otherwise("Normal"))
#print(df.filter("Liquidez=='Baja'").count())
#print(df.filter("Liquidez=='Alta'").count())
#print(df.filter("Liquidez=='Normal'").count())


# ejc 2.3
df = df.withColumn("Close_ajustado", when(col("Volume") < 100000, col("Close") * 1.10).when(col("Volume") > 10000000, col("Close") * 0.95).otherwise(col("Close")))
#df.select("Volume", "Close", "Close_ajustado").show()


# ejc 2.4
df=df.withColumn("Anio", year(col("Fecha"))).withColumn("Mes", month(col("Fecha"))).withColumn("DiaSemana", dayofweek(col("Fecha")))
#print(df.filter("DiaSemana==6").count())


# ejc 3.1  
"""
datos=df.groupBy("Ticker").agg(
    avg("Close").alias("Media"),
    min("Close").alias("Minimo"),
    max("Close").alias("Maximo"),
)
"""
#datos.show()


# ejc 3.2
#suma=df.groupBy("Ticker").agg(sum("Volume").alias("Volumen_Total"))
#suma.orderBy(col("Volumen_Total").desc()).show()


# ejc 3.3 --------------------------------------------------------------------------------------------------------------------------
"""
completo=df.groupBy("Ticker", "Mes").agg(
    avg("Close").alias("Avg_Close")
)
"""
#completo.orderBy(col("Ticker"), col("Mes")).show()


# ejc 3.4
#suma=df.groupBy("Ticker").agg(avg("Close").alias("Avg_Close")).filter(col("Avg_Close")>3).show()


# ejc 3.5 --------------------------------------------------------------------------------------------------------------------------
"""
datos = df.agg(
    min("Fecha").alias("Primera"),
    max("Fecha").alias("Ultima"),
    count_distinct("Fecha").alias("Dias")
)
"""
#datos.show()


# ejc 4.1 --------------------------------------------------------------------------------------------------------------------------
"""
ventana = Window.partitionBy("Ticker").orderBy("Fecha")
df = df.withColumn("Close_anterior", lag("Close").over(ventana))
df = df.withColumn("Variacion", col("Close") - col("Close_anterior"))
df = df.withColumn("Cambio", when(abs(col("Variacion")) > 1, col("Variacion").cast("string")).otherwise("-"))

df.show()
print(df.filter(abs(col("Variacion")) > 1).count())
"""

# ejc 4.2 --------------------------------------------------------------------------------------------------------------------------
"""
ventana = Window.partitionBy("Ticker").orderBy("Fecha")
df = df.withColumn("Close_anterior", lag("Close").over(ventana))
df = df.withColumn("Variacion", col("Close") - col("Close_anterior"))
df = df.withColumn("Cambio", when(abs(col("Variacion")) > 1, col("Variacion").cast("string")).otherwise("-"))

rent=df.withColumn("Rentabilidad", (col("Close")-col("Close_anterior"))/col("Close_anterior")*100)
rent.filter(col("Rentabilidad").isNotNull()).orderBy(col("Rentabilidad")).show(5)
rent.orderBy(col("Rentabilidad").desc()).show(5)
"""
# me salto el resto del 4 porque es similar todo a lo del 4.2 asi que si eso lo hago mañana |||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||1


# ejc 5.1
dfs=spark.read.csv("./datos_ejercicios/sucio.csv", sep=";", header=True)
#dfs.show()


# ejc 5.2 --------------------------------------------------------------------------------------------------------------------------
for columna in dfs.columns:
    c=columna.replace(".MC", "")
    dfs=dfs.withColumnRenamed(columna, c)


# ejc 5.3 --------------------------------------------------------------------------------------------------------------------------
for columna in ["AENA", "BBVA", "UNI"]:
    dfs=dfs.withColumn(columna, regexp_replace(col(columna), ",", ".").cast("float"))



# ejc 5.4 --------------------------------------------------------------------------------------------------------------------------
dfs=dfs.withColumn("Fecha", to_date(col("Fecha"), "dd/MM/yyyy"))
#dfs.printSchema()


# ejc 5.5 --------------------------------------------------------------------------------------------------------------------------
"""
for c in dfs.columns:
    print(c, dfs.filter(col(c).isNull()).count())
"""

# ejc 5.6 
antes=dfs.count()
dfs=dfs.dropDuplicates()
despues=dfs.count()
#print(antes-despues)


# ejc 5.7 --------------------------------------------------------------------------------------------------------------------------
dfs=dfs.dropna(subset=["UNI"]).fillna(0, subset=["AENA"])


# ejc 5.8 --------------------------------------------------------------------------------------------------------------------------
"""
cuartil=dfs.approxQuantile("BBVA", [0.25, 0.5, 0.75], 0.001)
q1, q2, q3=cuartil
"""
# esta es la parte importante. aunq lo explique mal luego habria q hacer una comprobacion when para seleccionar cual es


# ejc 5.9 --------------------------------------------------------------------------------------------------------------------------
dfs=dfs.unpivot("Fecha", ["AENA", "BBVA", "UNI"], "Ticker", "Close")
#dfs.show()


# ejc 6.1
dfh=spark.read.format("Parquet").load("./datos_ejercicios/hechos")
dfd=spark.read.format("Parquet").load("./datos_ejercicios/dim_empresa")

union=dfh.join(dfd, on="Ticker", how="left")


# ejc 6.2
union=union.groupBy("Sector").agg(
    avg("Volume").alias("media_volumen"),
    count_distinct("Nombre"). alias("num_empresas")
)
#union.show()


# ejc 6.3
dfq=spark.read.csv("./datos_ejercicios/sentimiento_sectores.csv", header=True)
dfq=dfq.unpivot("Fecha", ['Communication Services', 'Consumer Cyclical', 'Financial Services', 'Industrials', 'Utilities'], "Sector", "Sentimiento")
#dfq.show()


# ejc 6.4
#sin_sentimiento=union.join(dfq, on=["Sector", "Fecha"], how="left_anti")
#print(sin_sentimiento.count())


# ejc 6.5 --------------------------------------------------------------------------------------------------------------------------
bbva=dfh.filter(col("Ticker") == "BBVA.MC")
san=dfh.filter(col("Ticker") == "SAN.MC")
juntos=bbva.unionByName(san)
#juntos.show()


# ejc 7.1 --------------------------------------------------------------------------------------------------------------------------
#dfh.write.format("parquet").partitionBy("Ticker").save("./data/ej/parquet_part")


# ejc 7.2 
#dfh.write.format("parquet").mode("overwrite").save("./data/ej/parquet_plano")
#dfh.write.format("parquet").mode("append").save("./data/ej/parquet_plano")


# ejc 7.3 -----------------------------------------------------------------------------------------------------(acordarse de lo de la ultima linea)
dfh.write.format("delta").mode("overwrite").save("./data/ej/delta")
delta=DeltaTable.forPath(spark, "./data/ej/delta")
antes=delta.toDF().count()
delta.delete("Close<5")
despues=delta.toDF().count()
#delta.history().select("version", "operation").show()

# ejc 7.4 
delta.update(condition="Ticker=='AENA.MC'", set={"Volume":lit(0)})

# ejc 7.5 --------------------------------------------------------------------------------------------------------------------------
#df_0=spark.read.format("delta").option("versionAsOf", 0).load("./data/ej/delta")
#print(df_0.count())


# ejc 7.6 --------------------------------------------------------------------------------------------------------------------------
#delta.restoreToVersion(0)
#numero=delta.history(1).select("version").collect()[0][0]


# ejc 7.7 --------------------------------------------------------------------------------------------------------------------------
# cuando has creado nuevas columnas en delta al hacer el write recuerda poner .option("mergeSchema", "true")


# ejc 7.8 --------------------------------------------------------------------------------------------------------------------------
#leer como se hacia el merge


# ejc 7.9 --------------------------------------------------------------------------------------------------------------------------



# ejc 9.1 
bbva=dfh.filter(col("Ticker")=="BBVA.MC").orderBy(col("Fecha"))
assembler=VectorAssembler(inputCols=["Open", "Close"], outputCol="features")
datos=assembler.transform(bbva)
kmeans=KMeans(k=2, seed=1)
modelo=kmeans.fit(datos)
predicciones=modelo.transform(datos)


# ejc 9.2 -------------------------------------------------------------------------------------------------------------------------- (aprender coste)
bbva = dfh.filter(col("Ticker") == "BBVA.MC").orderBy(col("Fecha"))

assembler = VectorAssembler(inputCols=["Open", "Close"], outputCol="features")
datos = assembler.transform(bbva)

evaluator = ClusteringEvaluator(predictionCol="prediction", featuresCol="features", metricName="silhouette")
"""
for k in range(2, 7):
    kmeans = KMeans(k=k, seed=1)
    modelo = kmeans.fit(datos)
    predicciones = modelo.transform(datos)
    silhouette = evaluator.evaluate(predicciones)
    coste = modelo.summary.trainingCost
    print(k, silhouette, coste)
"""

# ejc 9.3 --------------------------------------------------------------------------------------------------------------------------
bbva = dfh.filter(col("Ticker") == "BBVA.MC").orderBy(col("Fecha"))
assembler = VectorAssembler(inputCols=["Open", "Close"], outputCol="features")
kmeans = KMeans(k=2, seed=1)
pipeline=Pipeline(stages=[assembler, kmeans])
modelo=pipeline.fit(bbva)
predicciones=modelo.transform(bbva)

nuevos = spark.createDataFrame(
    [
        ("2026-01-02", 9.0, 9.1),
        ("2026-01-05", 11.0, 11.2)
    ],
    ["Fecha", "Open", "Close"]
)

nuevos = nuevos.withColumn("Fecha", to_date(col("Fecha")))

modelo.transform(nuevos).show()

ubicaciones=modelo.stages[1]
print(ubicaciones.clusterCenters())
#si fuera sin pipeline directamente modelo.clustercenters()


# ejc 10.1
bbva = dfh.filter(col("Ticker") == "BBVA.MC").orderBy(col("Fecha"))
assembler = VectorAssembler(inputCols=["Open", "Close"], outputCol="features")
nuevos = spark.createDataFrame(
    [
        ("2026-01-02", 9.0, 9.1),
        ("2026-01-05", 11.0, 11.2)
    ],
    ["Fecha", "Open", "Close"])
nuevos = nuevos.withColumn("Fecha", to_date(col("Fecha")))

space={"k":hp.quniform("k",2,8,1)}

def objective(params):
    k=int(params["k"])
    kmeans = KMeans(k=k, seed=1)
    pipeline=Pipeline(stages=[assembler, kmeans])
    modelo=pipeline.fit(bbva)
    predicciones=modelo.transform(bbva)
    silhouette=evaluator.evaluate(predicciones)
    return {"loss": -float(silhouette), "status": STATUS_OK}

trials=Trials()

best=fmin(
    fn=objective,
    space=space,
    algo=tpe.suggest,
    max_evals=4,
    trials=trials,
    rstate=np.random.default_rng(42)
)
print(int(best["k"]))







#(evaluator, coste, clustercenters, crosstab, gaussianDF, replace, subir archivos, merge, )