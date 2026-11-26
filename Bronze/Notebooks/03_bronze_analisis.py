# Databricks notebook source
from pyspark.sql.functions import col, from_json

catalogo = "hospital_villa_salud"
base = f"/Volumes/{catalogo}/bronze/landing"
tabla = f"{catalogo}.bronze.analisis_clinicos"

schema_resultados = (
    "array<struct<parametro:string,valor:string,"
    "unidad:string,rango_referencia:string>>"
)

# COMMAND ----------

df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("multiLine", "true")
    .option("cloudFiles.inferColumnTypes", "false")
    .option("cloudFiles.schemaLocation", f"{base}/_schemas/analisis")
    .load(f"{base}/analisis/")
    .withColumn("resultados", from_json(col("resultados"), schema_resultados))
    .selectExpr(
        "*",
        "current_timestamp() AS _ingested_at",
        "_metadata.file_path AS _source_file",
        "'json_analisis' AS _source_system"
    )
)

# COMMAND ----------

query = (
    df.writeStream
    .option("checkpointLocation", f"{base}/_checkpoints/analisis")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(tabla)
)

query.awaitTermination()

# COMMAND ----------

spark.table(tabla).printSchema()

spark.sql(f"""
    SELECT
        COUNT(*) AS filas,
        COUNT(DISTINCT id_analisis) AS distintos
    FROM {tabla}
""").show()

spark.sql(f"""
    SELECT SUM(size(resultados)) AS parametros
    FROM {tabla}
""").show()

spark.sql(f"""
    SELECT COUNT(*) AS sin_resultados
    FROM {tabla}
    WHERE size(resultados) = 0
""").show()

spark.sql(f"""
    SELECT id_analisis, updated_at
    FROM {tabla}
    WHERE id_analisis = 'AN-0033'
""").show()

spark.sql(f"""
    SELECT COUNT(*) AS rescatadas
    FROM {tabla}
    WHERE _rescued_data IS NOT NULL
""").show()

spark.sql(f"""
    SELECT COUNT(*) AS con_coma
    FROM {tabla}
    LATERAL VIEW explode(resultados) x AS r
    WHERE r.valor LIKE '%,%'
""").show()