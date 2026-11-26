# Databricks notebook source
from pyspark.sql import functions as F

catalogo, schema, volume = "hospital_villa_salud", "bronze", "landing"
tabla = "pacientes"
base = f"/Volumes/{catalogo}/{schema}/{volume}"

df = (spark.readStream
      .format("cloudFiles")
      .option("cloudFiles.format", "csv")
      .option("header", True)
      .option("cloudFiles.inferColumnTypes", True)
      .option("cloudFiles.schemaLocation", f"{base}/_schemas/{tabla}")
      .load(f"{base}/{tabla}/")
      .withColumn("_ingest_ts", F.current_timestamp())
      .withColumn("_source_file", F.col("_metadata.file_path")))

(df.writeStream
   .option("checkpointLocation", f"{base}/_checkpoints/{tabla}")
   .option("mergeSchema", True)
   .trigger(availableNow=True)
   .toTable(f"{catalogo}.{schema}.{tabla}")
   .awaitTermination())

# COMMAND ----------

t = f"{catalogo}.{schema}.{tabla}"
print("Filas cargadas:", spark.table(t).count())
spark.table(t).printSchema()
display(spark.table(t).limit(10))

# COMMAND ----------

# Si hay filas aquí, algún valor no encajó con el tipo inferido
display(spark.table(t).filter("_rescued_data IS NOT NULL").limit(10))