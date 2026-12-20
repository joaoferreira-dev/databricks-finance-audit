# Databricks notebook source
# MAGIC %md
# MAGIC # Fase 1 — Camada Bronze (Ingestão Incremental com Auto Loader)
# MAGIC Lê arquivos NDJSON (`.json`) e CSV (`.csv`) do Volume Unity Catalog usando `cloudFiles`
# MAGIC com `trigger(availableNow=True)`, preservando metadados de origem e `_rescued_data`.

# COMMAND ----------
from pathlib import Path
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "dev_auditoria_financeira")  # type: ignore[name-defined]
dbutils.widgets.text("csv_delimiter", ",")  # type: ignore[name-defined]
catalog = dbutils.widgets.get("catalog")  # type: ignore[name-defined]
csv_delimiter = dbutils.widgets.get("csv_delimiter")  # type: ignore[name-defined]

raw_volume_path = f"/Volumes/{catalog}/bronze/raw_transacoes"
meta_volume_path = f"/Volumes/{catalog}/bronze/autoloader_meta"
target_table = f"{catalog}.bronze.transacoes_raw"

# Mantém os caminhos originais do JSON para preservar o checkpoint dos arquivos já ingeridos
json_schema_location = f"{meta_volume_path}/transacoes_raw_schema"
json_checkpoint_location = f"{meta_volume_path}/transacoes_raw_checkpoint"

# Checkpoints e schemaLocation dedicados para ingestão CSV
csv_schema_location = f"{meta_volume_path}/transacoes_raw_csv_schema"
csv_checkpoint_location = f"{meta_volume_path}/transacoes_raw_csv_checkpoint"

# Força colunas de negócio como STRING na Bronze para nunca quebrar a ingestão por erro de tipo
schema_hints = (
    "tx_id STRING, data_emissao STRING, cnpj_emitente STRING, "
    "descricao_bruta STRING, valor_bruto STRING, tipo_doc STRING, uf STRING"
)


def has_files_with_extension(base_path: str, ext: str) -> bool:
    """Verifica se há arquivos com a extensão informada antes de iniciar o Auto Loader."""
    ext_lower = ext.lower()
    root = Path(base_path)
    if root.exists():
        return any(p.is_file() and p.suffix.lower() == ext_lower for p in root.rglob("*"))

    stack = [base_path]
    while stack:
        current = stack.pop()
        for entry in dbutils.fs.ls(current):  # type: ignore[name-defined]
            if entry.isDir():
                stack.append(entry.path)
            elif entry.name.lower().endswith(ext_lower):
                return True
    return False


def ingest_format(
    file_format: str,
    glob_filter: str,
    schema_loc: str,
    checkpoint_loc: str,
    extra_options: dict[str, str] | None = None,
) -> None:
    """Executa um stream incremental Auto Loader gravando na mesma tabela Bronze."""
    reader = (
        spark.readStream.format("cloudFiles")  # type: ignore[name-defined]
        .option("cloudFiles.format", file_format)
        .option("cloudFiles.schemaLocation", schema_loc)
        .option("cloudFiles.schemaHints", schema_hints)
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("rescuedDataColumn", "_rescued_data")
        .option("pathGlobFilter", glob_filter)
    )
    if extra_options:
        for opt_key, opt_val in extra_options.items():
            reader = reader.option(opt_key, opt_val)

    df_stream = (
        reader.load(raw_volume_path)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_file_mod_time", F.col("_metadata.file_modification_time"))
        .withColumn("_ingest_timestamp", F.current_timestamp())
    )

    query = (
        df_stream.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_loc)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(target_table)
    )
    query.awaitTermination()


# COMMAND ----------
# 1. Ingestão incremental de arquivos NDJSON (.json)
if has_files_with_extension(raw_volume_path, ".json"):
    print(f"Iniciando Auto Loader JSON em {raw_volume_path}...")
    ingest_format(
        file_format="json",
        glob_filter="*.[jJ][sS][oO][nN]",
        schema_loc=json_schema_location,
        checkpoint_loc=json_checkpoint_location,
    )
else:
    print(f"Nenhum arquivo .json encontrado em {raw_volume_path}. Etapa JSON ignorada.")

# COMMAND ----------
# 2. Ingestão incremental de arquivos CSV (.csv)
if has_files_with_extension(raw_volume_path, ".csv"):
    print(f"Iniciando Auto Loader CSV (delimitador='{csv_delimiter}') em {raw_volume_path}...")
    ingest_format(
        file_format="csv",
        glob_filter="*.[cC][sS][vV]",
        schema_loc=csv_schema_location,
        checkpoint_loc=csv_checkpoint_location,
        extra_options={
            "header": "true",
            "sep": csv_delimiter,
            "quote": '"',
            "escape": '"',
            "encoding": "UTF-8",
        },
    )
else:
    print(f"Nenhum arquivo .csv encontrado em {raw_volume_path}. Etapa CSV ignorada.")

# COMMAND ----------
# Auditoria rápida da última execução na tabela Bronze
if spark.catalog.tableExists(target_table):  # type: ignore[name-defined]
    display(  # type: ignore[name-defined]
        spark.sql(  # type: ignore[name-defined]
            f"DESCRIBE HISTORY {target_table} LIMIT 5"
        ).select("version", "timestamp", "operation", "operationMetrics")
    )
else:
    print(f"Tabela {target_table} ainda não existe (nenhum arquivo encontrado no Volume).")
