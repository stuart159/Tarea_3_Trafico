from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import sys

print("=" * 80)
print("PROCESAMIENTO BATCH - TRÁFICO VEHICULAR ANI")
print("=" * 80)

# Crear sesión de Spark
spark = SparkSession.builder \
    .appName("Trafico_ANI_Batch_Processing") \
    .config("spark.sql.adaptive.enabled", "true") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

#
#  CARGA DE DATOS DESDE HDFS
#
print("\n 1. CARGANDO DATOS DESDE HDFS...")

try:
    df_raw = spark.read.csv(
        "hdfs://localhost:9000/Tarea3_Datos_procesados/trafico_vehicular_ani.csv",
        header=True,
        inferSchema=True,
        encoding='utf-8'
    )
    
    print(f" Datos cargados exitosamente")
    print(f"   Total de registros: {df_raw.count():,}")
    print(f"   Total de columnas: {len(df_raw.columns)}")
    
except Exception as e:
    print(f" Error al cargar datos: {str(e)}")
    sys.exit(1)

#
#  EXPLORACIÓN INICIAL
# 
print("\n 2. EXPLORACIÓN INICIAL DE DATOS")
print("-" * 80)

print("\n Esquema del DataFrame:")
df_raw.printSchema()

print("\n Primeras 5 filas:")
df_raw.show(5, truncate=False)

print("\n Estadísticas descriptivas:")
df_raw.describe().show()

#
#  LIMPIEZA DE DATOs
#
print("\n 3. LIMPIEZA Y TRANSFORMACIÓN DE DATOS")
print("-" * 80)

# Verificar valores nulos por columna
print("\n Valores nulos por columna:")
null_counts = df_raw.select([
    count(when(col(c).isNull(), c)).alias(c) for c in df_raw.columns
])
null_counts.show()

# Eliminar filas con valores nulos en columnas críticas
df_clean = df_raw.dropna()

print(f"\n Datos después de limpieza:")
print(f"   Registros originales: {df_raw.count():,}")
print(f"   Registros limpios: {df_clean.count():,}")
print(f"   Registros eliminados: {df_raw.count() - df_clean.count():,}")

# 
# ANÁLISIS EXPLORATORIO DE DATOS (EDA)
#
print("\n 4. ANÁLISIS EXPLORATORIO DE DATOS (EDA)")
print("-" * 80)

# Detectar columnas numéricas y de fecha
numeric_cols = [f.name for f in df_clean.schema.fields if isinstance(f.dataType, (IntegerType, LongType, DoubleType, FloatType))]
string_cols = [f.name for f in df_clean.schema.fields if isinstance(f.dataType, StringType)]

print(f"\n Columnas numéricas: {numeric_cols}")
print(f" Columnas de texto: {string_cols}")

# Análisis por columna categórica (si existe 'UNIDAD_FUNCIONAL' o similar)
if 'UNIDAD_FUNCIONAL' in df_clean.columns:
    print("\n Top 10 Unidades Funcionales con más registros:")
    df_clean.groupBy('UNIDAD_FUNCIONAL') \
        .count() \
        .orderBy(desc('count')) \
        .show(10, truncate=False)

# Análisis por año (si existe columna de fecha)
date_cols = [c for c in df_clean.columns if 'FECHA' in c.upper() or 'DATE' in c.upper() or 'ANO' in c.upper()]
if date_cols:
    print(f"\n Distribución por año ({date_cols[0]}):")
    df_clean.groupBy(date_cols[0]) \
        .count() \
        .orderBy(date_cols[0]) \
        .show()

# Análisis de columnas numéricas
if numeric_cols:
    print(f"\n Estadísticas de columnas numéricas:")
    df_clean.select(numeric_cols).summary().show()

# 
#  TRANSFORMACIONES Y AGREGACIONES
#
print("\n 5. TRANSFORMACIONES Y AGREGACIONES")
print("-" * 80)

# Crear DataFrame procesado con análisis agregado
if 'UNIDAD_FUNCIONAL' in df_clean.columns and numeric_cols:
    print("\n Análisis agregado por Unidad Funcional:")
    
    df_aggregated = df_clean.groupBy('UNIDAD_FUNCIONAL').agg(
        count('*').alias('total_registros'),
        *[avg(c).alias(f'promedio_{c}') for c in numeric_cols[:3]]
    )
    
    df_aggregated.orderBy(desc('total_registros')).show(10, truncate=False)
    
    # Guardar resultados agregados
    print("\n Guardando resultados agregados...")
    df_aggregated.write.mode('overwrite').parquet(
        "hdfs://localhost:9000/Tarea3_Datos_procesados/resultados_agregados"
    )
    print(" Resultados agregados guardados en HDFS")

#
#  ALMACENAMIENTO DE RESULTADOS
# 
print("\n 6. ALMACENAMIENTO DE RESULTADOS PROCESADOS")
print("-" * 80)

# Guardar datos limpios en formato Parquet
print("\n Guardando datos limpios en formato Parquet...")
df_clean.write.mode('overwrite').parquet(
    "hdfs://localhost:9000/Tarea3_Datos_procesados/trafico_limpio.parquet"
)
print(" Datos limpios guardados en HDFS")

# Guardar datos limpios en formato CSV
print("\n Guardando datos limpios en formato CSV...")
df_clean.coalesce(1).write.mode('overwrite').option('header', 'true').csv(
    "hdfs://localhost:9000/Tarea3_Datos_procesados/trafico_limpio_csv"
)
print(" Datos limpios guardados en CSV")

print("\n" + "=" * 80)
print(" PROCESAMIENTO BATCH COMPLETADO")
print("=" * 80)

print("=" * 80)

# Mantener la aplicación activa para ver UI
print("\n Presiona Ctrl+C para finalizar y cerrar la sesión de Spark...")
try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("\n Finalizando aplicación...")
    spark.stop()
