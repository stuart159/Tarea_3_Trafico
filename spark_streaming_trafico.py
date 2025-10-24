from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

print("=" * 80)
print(" SPARK STREAMING - ANÁLISIS DE TRÁFICO EN TIEMPO REAL")
print("=" * 80)

# Crear sesión de Spark
import os
checkpoint_dir = os.path.expanduser("~/checkpoint_trafico")

spark = SparkSession.builder \
    .appName("Trafico_ANI_Streaming") \
    .config("spark.sql.streaming.checkpointLocation", checkpoint_dir) \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

#################################################
#####    DEFINIR ESQUEMA DE DATOS      ##########
#################################################
print("\n 1. DEFINIENDO ESQUEMA DE DATOS...")

schema = StructType([
    StructField("unidad_funcional", StringType(), True),
    StructField("tipo_vehiculo", StringType(), True),
    StructField("cantidad", IntegerType(), True),
    StructField("velocidad_promedio", DoubleType(), True),
    StructField("fecha", StringType(), True),
    StructField("hora", StringType(), True),
    StructField("timestamp", LongType(), True)
])

print(" Esquema definido correctamente")

##############################################
###########  CONECTAR A KAFKA #############
##############################################
print("\n 2. CONECTANDO A KAFKA...")

df_stream = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "trafico_vehicular") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

print(" Conexión a Kafka establecida")
print("    Topic: trafico_vehicular")
print("    Server: localhost:9092")

########################################
####### PARSEAR DATOS JSON #############
########################################
print("\n 3. PARSEANDO DATOS JSON...")

df_parsed = df_stream.select(
    from_json(col("value").cast("string"), schema).alias("data"),
    col("timestamp").alias("kafka_timestamp")
).select("data.*", "kafka_timestamp")

# Convertir timestamp Unix a timestamp de Spark
df_with_time = df_parsed.withColumn(
    "event_time",
    to_timestamp(from_unixtime(col("timestamp")))
)

print(" Datos parseados correctamente")

########################################
###  ANÁLISIS EN TIEMPO REAL  ##########
########################################
print("\n 4. CONFIGURANDO ANÁLISIS EN TIEMPO REAL...")
print("=" * 80)

###############################################################
#####  Análisis 1: Conteo de eventos por tipo de vehículo #####
###############################################################
print("\n Análisis 1: Conteo por Tipo de Vehículo (ventana de 30 segundos)")

vehiculo_counts = df_with_time \
    .withWatermark("event_time", "1 minute") \
    .groupBy(
        window(col("event_time"), "30 seconds"),
        "tipo_vehiculo"
    ) \
    .agg(
        count("*").alias("total_eventos"),
        sum("cantidad").alias("total_vehiculos"),
        avg("velocidad_promedio").alias("velocidad_promedio_global")
    ) \
    .select(
        col("window.start").alias("ventana_inicio"),
        col("window.end").alias("ventana_fin"),
        "tipo_vehiculo",
        "total_eventos",
        "total_vehiculos",
        round(col("velocidad_promedio_global"), 2).alias("velocidad_promedio")
    )

query1 = vehiculo_counts \
    .writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .option("numRows", "20") \
    .queryName("Analisis_Tipo_Vehiculo") \
    .start()

######################################################
###  Análisis 2: Estadísticas por Unidad Funcional ###
######################################################
print(" Análisis 2: Estadísticas por Unidad Funcional (ventana de 1 minuto)")

unidad_stats = df_with_time \
    .withWatermark("event_time", "2 minutes") \
    .groupBy(
        window(col("event_time"), "1 minute"),
        "unidad_funcional"
    ) \
    .agg(
        count("*").alias("total_eventos"),
        sum("cantidad").alias("total_vehiculos"),
        avg("velocidad_promedio").alias("velocidad_media"),
        max("velocidad_promedio").alias("velocidad_maxima"),
        min("velocidad_promedio").alias("velocidad_minima")
    ) \
    .select(
        col("window.start").alias("ventana_inicio"),
        col("window.end").alias("ventana_fin"),
        "unidad_funcional",
        "total_eventos",
        "total_vehiculos",
        round(col("velocidad_media"), 2).alias("velocidad_media"),
        round(col("velocidad_maxima"), 2).alias("velocidad_maxima"),
        round(col("velocidad_minima"), 2).alias("velocidad_minima")
    )

query2 = unidad_stats \
    .writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .option("numRows", "15") \
    .queryName("Analisis_Unidad_Funcional") \
    .start()

###########33333333
# Análisis 3: Alertas de Velocidad 
#@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@
print(" Análisis 3: Alertas de Alta Velocidad (> 100 km/h)")

alertas_velocidad = df_with_time \
    .filter(col("velocidad_promedio") > 100) \
    .select(
        "event_time",
        "unidad_funcional",
        "tipo_vehiculo",
        "velocidad_promedio",
        "cantidad"
    ) \
    .withColumn("velocidad_promedio", round(col("velocidad_promedio"), 2))

query3 = alertas_velocidad \
    .writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .queryName("Alertas_Velocidad") \
    .start()

#
# Análisis 4: Resumen Global en Tiempo Real
#
print(" Análisis 4: Resumen Global (últimos 2 minutos)")

# Importar approx_count_distinct
from pyspark.sql.functions import approx_count_distinct

resumen_global = df_with_time \
    .withWatermark("event_time", "3 minutes") \
    .groupBy(window(col("event_time"), "2 minutes")) \
    .agg(
        count("*").alias("total_eventos"),
        sum("cantidad").alias("total_vehiculos_registrados"),
        approx_count_distinct("tipo_vehiculo").alias("tipos_vehiculo_distintos"),
        approx_count_distinct("unidad_funcional").alias("unidades_funcionales_activas"),
        avg("velocidad_promedio").alias("velocidad_promedio_sistema"),
        max("velocidad_promedio").alias("velocidad_maxima_sistema")
    ) \
    .select(
        col("window.start").alias("periodo_inicio"),
        col("window.end").alias("periodo_fin"),
        "total_eventos",
        "total_vehiculos_registrados",
        "tipos_vehiculo_distintos",
        "unidades_funcionales_activas",
        round(col("velocidad_promedio_sistema"), 2).alias("velocidad_promedio"),
        round(col("velocidad_maxima_sistema"), 2).alias("velocidad_maxima")
    )

query4 = resumen_global \
    .writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .queryName("Resumen_Global") \
    .start()

####
### 5. GUARDAR RESULTADOS EN HDFS (OPCIONAL)
###
print("\n 5. GUARDANDO RESULTADOS EN HDFS...")

# Guardar stream completo en formato Parquet
query5 = df_with_time \
    .writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", "hdfs://localhost:9000/Tarea3_Datos_procesados/trafico_streaming") \
    .option("checkpointLocation", "/tmp/checkpoint_parquet") \
    .queryName("Guardado_HDFS") \
    .start()

print("\n" + "=" * 80)
print(" SPARK STREAMING ACTIVO")
print("=" * 80)
print("=" * 80)
print("\n Procesando datos en tiempo real... Presiona Ctrl+C para detener\n")

# Mantener las consultas activas
try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("\n" + "=" * 80)
    print(" DETENIENDO SPARK STREAMING")
    print("=" * 80)
    print("\nAplicación finalizada correctamente\n")
    spark.stop()
