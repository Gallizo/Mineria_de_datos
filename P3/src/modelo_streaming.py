import yfinance as yf
from datetime import datetime
from pyspark.streaming import StreamingContext
import json
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, LongType, IntegerType, DateType
)
from pyspark.sql import functions as F

ESQUEMA_COTIZACIONES = StructType([
    StructField("ticker", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("high", DoubleType(), True),
    StructField("low", DoubleType(), True),
    StructField("volume", LongType(), True),
    StructField("Fecha", DateType(), False),
    StructField("Hora", StringType(), False),
    StructField("Dia_Semana", IntegerType(), False),
    StructField("EUR_USD", DoubleType(), True),
    StructField("Orden", IntegerType(), False)
])


# EJ1 
def obtener_tipo_cambio():
    ticker = yf.Ticker("EURUSD=X")
    cambio = ticker.fast_info["last_price"]
    return cambio


def obtener_fecha_hora():
    ahora = datetime.now()
    fecha = ahora.strftime("%Y-%m-%d")
    hora = ahora.strftime("%H:%M:%S")
    dia_semana = ahora.weekday()
    return fecha, hora, dia_semana



# EJ2 
def crear_streaming(spark):
    ssc = StreamingContext(spark.sparkContext, 10)
    datos = ssc.socketTextStream("localhost", 8080)
    return ssc, datos


def detectar_inactividad(datos):
    estado = {"vacios": 0}
    def comprobar_lote(rdd):
        if rdd.isEmpty():
            estado["vacios"] += 1
        else:
            estado["vacios"] = 0

    datos.foreachRDD(comprobar_lote)
    return estado



# EJ3
def recoger_cotizaciones(datos):
    cotizaciones = []
    def procesar_lote(rdd):
        lineas = rdd.collect()
        if lineas:
            fecha, hora, dia_semana = obtener_fecha_hora()
            cambio = obtener_tipo_cambio()

            for linea in lineas: cotizaciones.append((linea, fecha, hora, dia_semana, cambio))
    datos.foreachRDD(procesar_lote)
    return cotizaciones


def convertir_numero(valor, tipo):
    if valor is None or valor == "null":
        return None
    return tipo(valor)


def crear_dataframe(spark, cotizaciones):
    filas = []
    for orden, registro in enumerate(cotizaciones):
        linea, fecha, hora, dia_semana, cambio = registro
        datos = json.loads(linea)
        filas.append((
            datos["ticker"],
            convertir_numero(datos["price"], float),
            convertir_numero(datos["high"], float),
            convertir_numero(datos["low"], float),
            convertir_numero(datos["volume"], int),
            datetime.strptime(fecha, "%Y-%m-%d").date(),
            hora,
            dia_semana,
            float(cambio),
            orden
        ))
    return spark.createDataFrame(filas, ESQUEMA_COTIZACIONES)


# EJ4
def calcular_sesion(df):
    return df.groupBy("Fecha", "ticker").agg(
        F.min_by("price", "Orden").alias("Open"),
        F.max("high").alias("High"),
        F.min("low").alias("Low"),
        F.max_by("price", "Orden").alias("Close"),
        F.sum("volume").alias("Volume")
    )