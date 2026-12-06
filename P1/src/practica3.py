from spark_session import crear_spark_session
from config import GOLD_IBEX_SENTIMIENTO
from pyspark.sql import functions as F
from pathlib import Path
import mlflow
from modelo_ml import (
    crear_pipeline_kmeans,
    evaluar_kmeans,
    buscar_mejor_k_hyperopt,
    mostrar_runs_mlflow,
    guardar_features,
    recuperar_features,
    comparar_experimentos,
    crear_variables_derivadas,
    calcular_matriz_correlacion,
    calcular_correlacion_diaria,
    agrupar_por_sector_mes,
    calcular_correlacion_mensual
)


spark = crear_spark_session()


"""Ejercicio 1: KMeans con las cotizaciones de BBVA"""
K = 6
SEED = 42

# Preparar los datos del BBVA para KMeans
df_gold = spark.read.format("delta").load(str(GOLD_IBEX_SENTIMIENTO))
df_bbva = df_gold.filter(F.col("Ticker") == "BBVA.MC")
df_bbva = df_bbva.select("Fecha", "Open", "Close").dropna()
print("EJ1 - Filas del BBVA:", df_bbva.count())

# Entrenar KMeans
pipeline = crear_pipeline_kmeans(k=6, seed=42)
modelo = pipeline.fit(df_bbva)
predicciones = modelo.transform(df_bbva)
predicciones.groupBy("prediction").count().orderBy("prediction").show()

# Evaluar el modelo KMeans
silhouette = evaluar_kmeans(predicciones)
print("EJ1 - Silhouette:", silhouette)

# Registrar el entrenamiento en MLflow
ruta_bd = Path(__file__).resolve().parent.parent / "mlflow.db"
mlflow.set_tracking_uri(f"sqlite:///{ruta_bd.as_posix()}")
mlflow.set_experiment("Practica3_BBVA_KMeans")

with mlflow.start_run():
    mlflow.log_param("ticker", "BBVA.MC")
    mlflow.log_param("k", 6)
    mlflow.log_param("seed", 42)
    mlflow.log_param("features", "Open, Close")

    mlflow.log_metric("silhouette", float(silhouette))

    print("EJ1 - Registrado en MLflow")
    print("EJ1 - Run ID:", mlflow.active_run().info.run_id)



"""Ejercicio 2: Búsqueda automática de clusters con Hyperopt"""
mlflow.set_experiment("Practica3_BBVA_Hyperopt")
mejor_k = buscar_mejor_k_hyperopt(df_bbva)
print("EJ2 - Mejor número de clusters:", mejor_k)


"""Ejercicio 3: Consultar los entrenamientos de MLflow"""
print("EJ3 - Entrenamientos ordenados por Davies-Bouldin:")
mostrar_runs_mlflow("Practica3_BBVA_Hyperopt")


"""Ejercicio 4: Versionado de características"""
# Recuperar los datos del BBVA
df_gold = spark.read.format("delta").load(str(GOLD_IBEX_SENTIMIENTO))
df_bbva = (df_gold.filter(F.col("Ticker") == "BBVA.MC").select("Fecha", "Open", "Close").dropna())
# Ruta donde guardaremos las features
ruta_features = Path(__file__).resolve().parent.parent / "data" / "lake" / "features_bbva"
# Guardar la versión 1
guardar_features(df_bbva, ruta_features, version=1)
# Recuperar la versión 1
features_v1 = recuperar_features(spark, ruta_features, version=1)
print("EJ4 - Filas recuperadas de la versión 1:", features_v1.count())

# Comprobar la reproducibilidad del modelo
pipeline = crear_pipeline_kmeans(k=6, seed=42)
modelo_original = pipeline.fit(df_bbva)
modelo_v1 = pipeline.fit(features_v1)
silhouette_original = evaluar_kmeans(modelo_original.transform(df_bbva))
silhouette_v1 = evaluar_kmeans(modelo_v1.transform(features_v1))

# Comprobar la reproducibilidad
print(f"EJ4 - Silhouette original: {silhouette_original:.6f}")
print(f"EJ4 - Silhouette versión 1: {silhouette_v1:.6f}")
if abs(silhouette_original - silhouette_v1) < 0.000001:
    print("EJ4 - Las métricas coinciden")
else:
    print("EJ4 - Las métricas son diferentes")
"""
El versionado permite recuperar las mismas características utilizadas en
el entrenamiento original. Al usar los mismos datos,parámetros y semilla,
podemos reproducir y comparar los resultados.
"""


"""Ejercicio 5: Hyperopt con Santander"""
ruta_bd = Path(__file__).resolve().parent.parent / "mlflow.db"
mlflow.set_tracking_uri(f"sqlite:///{ruta_bd.as_posix()}")

df_gold = spark.read.format("delta").load(str(GOLD_IBEX_SENTIMIENTO))
df_santander = (df_gold.filter(F.col("Ticker") == "SAN.MC").select("Fecha", "Open", "Close").dropna())
mlflow.set_experiment("Practica3_Santander_Hyperopt")
mejor_k_santander = buscar_mejor_k_hyperopt(df_santander)
print("EJ5 - Mejor número de clusters de Santander:", mejor_k_santander)

print("EJ5 - Comparación de experimentos:")
comparar_experimentos()

"""
Separar los entrenamientos en experimentos de MLflow permite organizar y comparar
los resultados de distintas empresas. En este caso, el mejor KMeans para BBVA
utiliza 6 clusters, mientras que para Santander utiliza 5.
Así podemos analizar el mismo algoritmo sobre datos diferentes sin mezclar sus
parámetros, métricas y ejecuciones
"""


"""Ejercicio 6: Matriz de correlación de Pearson"""
df_gold = spark.read.format("delta").load(str(GOLD_IBEX_SENTIMIENTO))

df_derivadas = crear_variables_derivadas(df_gold)
columnas, matriz = calcular_matriz_correlacion(df_derivadas)

print("EJ6 - Variables analizadas:", columnas)
print("EJ6 - Matriz de correlación:")
print(matriz.round(4))



"""Ejercicio 7: Correlación diaria entre Sentimiento y Return"""
correlacion_diaria = calcular_correlacion_diaria(df_derivadas)
print(f"EJ7 - Correlación diaria: {correlacion_diaria:.6f}")



"""Ejercicio 8: Correlación mensual por sector"""
df_mensual = agrupar_por_sector_mes(df_derivadas)

print("EJ8 - Datos agrupados por sector y mes:")
df_mensual.orderBy("Sector", "Mes").show(20, truncate=False)

print("EJ8 - Número de grupos:", df_mensual.count())

correlacion_mensual = calcular_correlacion_mensual(df_mensual)
print(f"EJ8 - Correlación diaria: {correlacion_diaria:.6f}")
print(f"EJ8 - Correlación mensual: {correlacion_mensual:.6f}")

if abs(correlacion_mensual) > abs(correlacion_diaria):
    print("EJ8 - La correlación mensual es más fuerte")
elif abs(correlacion_mensual) < abs(correlacion_diaria):
    print("EJ8 - La correlación diaria es más fuerte")
else:
    print("EJ8 - Ambas correlaciones tienen la misma intensidad")



spark.stop()