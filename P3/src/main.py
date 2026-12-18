from modelo_streaming import (
    obtener_tipo_cambio,
    obtener_fecha_hora,
    crear_streaming,
    detectar_inactividad,
    recoger_cotizaciones,
    crear_dataframe,
    calcular_sesion)
from vista import (
    mostrar_tipo_cambio,
    mostrar_fecha_hora,
    mostrar_streaming,
    mostrar_fin_streaming,
    mostrar_total_cotizaciones,
    mostrar_dataframe)
from spark_session import crear_spark_session



# EJ1 - Tipo de cambio, fecha y hora
cambio = obtener_tipo_cambio()
mostrar_tipo_cambio(cambio)
fecha, hora, dia_semana = obtener_fecha_hora()
mostrar_fecha_hora(fecha, hora, dia_semana)


# EJ2 - Configuración del streaming
spark = crear_spark_session()
ssc, datos = crear_streaming(spark)

mostrar_streaming(datos)
estado = detectar_inactividad(datos)


# EJ3 - Recoger cotizaciones
cotizaciones = recoger_cotizaciones(datos)


# EJ2 - Inicio y parada del streaming
ssc.start()

while estado["vacios"] < 3:
    ssc.awaitTerminationOrTimeout(1)
ssc.stop(stopSparkContext=False, stopGraceFully=True)
mostrar_fin_streaming()


# EJ3 - Crear DataFrame
mostrar_total_cotizaciones(cotizaciones)
df_cotizaciones = crear_dataframe(spark, cotizaciones)
mostrar_dataframe(df_cotizaciones)


# EJ4 - Valores de la sesión
df_sesion = calcular_sesion(df_cotizaciones)
print("\nEJ4 - Valores de la sesión")
mostrar_dataframe(df_sesion.orderBy("ticker"))


spark.stop()
