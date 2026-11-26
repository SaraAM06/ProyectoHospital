# Databricks notebook source
# Databricks notebook source
catalogo = "hospital_villa_salud"
base = f"/Volumes/{catalogo}/bronze/landing"
tabla = f"{catalogo}.bronze.citas_medicas"

# COMMAND ----------

df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("cloudFiles.inferColumnTypes", "false")
    .option("cloudFiles.schemaLocation", f"{base}/_schemas/citas")
    .load(f"{base}/citas/")
    .selectExpr(
        "*",
        "current_timestamp() AS _ingested_at",
        "_metadata.file_path AS _source_file",
        "'csv_citas' AS _source_system"
    )
)

# COMMAND ----------

query = (
    df.writeStream
    .option("checkpointLocation", f"{base}/_checkpoints/citas")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(tabla)
)

query.awaitTermination()

# COMMAND ----------

df = (spark.readStream
      .format("cloudFiles")
      .option("cloudFiles.format", "csv")
      .option("header", "true")
      .option("cloudFiles.inferColumnTypes", "false")
      .option("cloudFiles.schemaLocation", f"{base}/_checkpoints/citas_schema")
      .load(f"{base}/citas/")
      .selectExpr("*",
                  "current_timestamp() as _ingested_at",
                  "_metadata.file_path as _source_file",
                  "'csv_citas' as _source_system"))

query = (df.writeStream
         .option("checkpointLocation", f"{base}/_checkpoints/citas")
         .option("mergeSchema", "true")
         .trigger(availableNow=True)
         .toTable(f"{catalogo}.bronze.citas_medicas"))

query.awaitTermination()

# COMMAND ----------

spark.sql(f"SELECT COUNT(*) AS filas FROM {tabla}").show()

spark.sql(f"""
    SELECT id_cita, estado_cita, updated_at
    FROM {tabla}
    WHERE id_cita = '51'
""").show()

spark.sql(f"""
    SELECT id_cita, id_paciente
    FROM {tabla}
    WHERE id_paciente = '9999'
""").show()

spark.sql(f"""
    SELECT COUNT(*) AS rescatadas
    FROM {tabla}
    WHERE _rescued_data IS NOT NULL
""").show()