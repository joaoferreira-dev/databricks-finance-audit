# Databricks notebook source
# MAGIC %md
# MAGIC # Fase 1 — Camada Bronze (Ingestão Incremental com Auto Loader)
# MAGIC Lê arquivos NDJSON do Volume Unity Catalog usando `cloudFiles` com
# MAGIC `trigger(availableNow=True)`, preservando metadados de origem e `_rescued_data`.

# COMMAND ----------
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "dev_auditoria_financeira")  # type: ignore[name-defined]
catalog = dbutils.widgets.get("catalog")  # type: ignore[name-defined]

raw_volume_path = f"/Volumes/{catalog}/bronze/raw_transacoes"
meta_volume_path = f"/Volumes/{catalog}/bronze/autoloader_meta"
schema_location = f"{meta_volume_path}/transacoes_raw_schema"
checkpoint_location = f"{meta_volume_path}/transacoes_raw_checkpoint"
target_table = f"{catalog}.bronze.transacoes_raw"

# Força colunas de negócio como STRING na Bronze para nunca quebrar a ingestão por erro de tipo
schema_hints = (
    "tx_id STRING, data_emissao STRING, cnpj_emitente STRING, "
    "descricao_bruta STRING, valor_bruto STRING, tipo_doc STRING, uf STRING"
)

# COMMAND ----------
df_stream = (
    spark.readStream.format("cloudFiles")  # type: ignore[name-defined]
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", schema_location)
    .option("cloudFiles.schemaHints", schema_hints)
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("rescuedDataColumn", "_rescued_data")
    .load(raw_volume_path)
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_file_mod_time", F.col("_metadata.file_modification_time"))
    .withColumn("_ingest_timestamp", F.current_timestamp())
)

query = (
    df_stream.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_location)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(target_table)
)

query.awaitTermination()

# COMMAND ----------
# Auditoria rápida da última execução na tabela Bronze
display(  # type: ignore[name-defined]
    spark.sql(  # type: ignore[name-defined]
        f"DESCRIBE HISTORY {target_table} LIMIT 5"
    ).select("version", "timestamp", "operation", "operationMetrics")
)
