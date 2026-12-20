# Databricks notebook source
# MAGIC %md
# MAGIC # Fase 2 — Camada Silver (Qualidade, Quarentena, Deduplicação e MERGE INTO)
# MAGIC Processa incrementalmente novos registros da Bronze, desvia falhas bloqueantes
# MAGIC para quarentena e consolida a tabela Silver com Liquid Clustering e Change Data Feed.

# COMMAND ----------
import sys
from pathlib import Path
from pyspark.sql import Window
from pyspark.sql import functions as F

# Garante importação do módulo src/utils/dq_rules.py tanto em Repos/Git Folders quanto em DABs
_repo_src = str(Path.cwd().parent)
if _repo_src not in sys.path:
    sys.path.insert(0, _repo_src)

from utils.dq_rules import apply_silver_transformations

dbutils.widgets.text("catalog", "dev_auditoria_financeira")  # type: ignore[name-defined]
catalog = dbutils.widgets.get("catalog")  # type: ignore[name-defined]

bronze_table = f"{catalog}.bronze.transacoes_raw"
silver_table = f"{catalog}.silver.transacoes_limpas"
quarantine_table = f"{catalog}.silver.transacoes_quarentena"

# COMMAND ----------
# 1. Garante criação das tabelas Silver com Liquid Clustering e Change Data Feed
spark.sql(  # type: ignore[name-defined]
    f"""
    CREATE TABLE IF NOT EXISTS {silver_table} (
        tx_id STRING NOT NULL,
        data_emissao DATE NOT NULL,
        cnpj_emitente STRING,
        descricao_normalizada STRING,
        valor_liquido DECIMAL(18,2) NOT NULL,
        tipo_doc STRING,
        uf STRING,
        dq_flags ARRAY<STRING>,
        record_hash STRING NOT NULL,
        _source_file STRING,
        _ingest_timestamp TIMESTAMP,
        updated_at TIMESTAMP
    )
    USING DELTA
    CLUSTER BY (data_emissao, tx_id)
    TBLPROPERTIES (
        'delta.enableChangeDataFeed' = 'true'
    )
    COMMENT 'Transações financeiras limpas, tipadas e deduplicadas (Silver)'
    """
)

spark.sql(  # type: ignore[name-defined]
    f"""
    CREATE TABLE IF NOT EXISTS {quarantine_table} (
        tx_id STRING,
        data_emissao STRING,
        cnpj_emitente STRING,
        descricao_bruta STRING,
        valor_bruto STRING,
        tipo_doc STRING,
        uf STRING,
        motivo_rejeicao STRING,
        _source_file STRING,
        _ingest_timestamp TIMESTAMP,
        quarantined_at TIMESTAMP
    )
    USING DELTA
    COMMENT 'Registros reprovados nas regras bloqueantes de qualidade da camada Silver'
    """
)

# COMMAND ----------
# 2. Leitura incremental da Bronze usando watermark do último _ingest_timestamp processado
watermark_df = spark.sql(  # type: ignore[name-defined]
    f"""
    SELECT greatest(
        coalesce((SELECT max(_ingest_timestamp) FROM {silver_table}), timestamp('1900-01-01')),
        coalesce((SELECT max(_ingest_timestamp) FROM {quarantine_table}), timestamp('1900-01-01'))
    ) AS last_ts
    """
)
last_ts = watermark_df.collect()[0]["last_ts"]

df_bronze_inc = spark.table(bronze_table).filter(F.col("_ingest_timestamp") > F.lit(last_ts))  # type: ignore[name-defined]

if df_bronze_inc.isEmpty():
    print("Nenhum registro novo na Bronze desde o último watermark. Encerrando sem alterações.")
    dbutils.notebook.exit("NO_NEW_DATA")  # type: ignore[name-defined]

# COMMAND ----------
# 3. Aplica regras de limpeza e separa válidos vs. quarentena
df_transformed = apply_silver_transformations(df_bronze_inc)

df_quarantine = (
    df_transformed.filter(F.col("motivo_rejeicao").isNotNull())
    .select(
        "tx_id",
        "data_emissao",
        "cnpj_emitente",
        "descricao_bruta",
        "valor_bruto",
        "tipo_doc",
        "uf",
        "motivo_rejeicao",
        "_source_file",
        "_ingest_timestamp",
        F.current_timestamp().alias("quarantined_at"),
    )
)

quarantine_count = df_quarantine.count()
if quarantine_count > 0:
    df_quarantine.write.format("delta").mode("append").saveAsTable(quarantine_table)
    print(f"Registros enviados para quarentena: {quarantine_count}")

# COMMAND ----------
# 4. Deduplicação intra-lote (mantém a versão mais recente de cada tx_id)
w = Window.partitionBy("tx_id_clean").orderBy(
    F.col("_file_mod_time").desc(), F.col("_ingest_timestamp").desc()
)

df_valid_dedup = (
    df_transformed.filter(F.col("motivo_rejeicao").isNull())
    .withColumn("_rn", F.row_number().over(w))
    .filter(F.col("_rn") == 1)
    .select(
        F.col("tx_id_clean").alias("tx_id"),
        F.col("data_emissao_clean").alias("data_emissao"),
        F.col("cnpj_clean").alias("cnpj_emitente"),
        "descricao_normalizada",
        "valor_liquido",
        F.col("tipo_doc_clean").alias("tipo_doc"),
        F.col("uf_clean").alias("uf"),
        "dq_flags",
        "record_hash",
        "_source_file",
        "_ingest_timestamp",
        F.current_timestamp().alias("updated_at"),
    )
)

df_valid_dedup.createOrReplaceTempView("vw_silver_stage")

# COMMAND ----------
# 5. MERGE INTO idempotente (só atualiza quando record_hash mudou)
spark.sql(  # type: ignore[name-defined]
    f"""
    MERGE INTO {silver_table} AS target
    USING vw_silver_stage AS source
    ON target.tx_id = source.tx_id
    WHEN MATCHED AND target.record_hash <> source.record_hash THEN
        UPDATE SET
            target.data_emissao          = source.data_emissao,
            target.cnpj_emitente         = source.cnpj_emitente,
            target.descricao_normalizada = source.descricao_normalizada,
            target.valor_liquido         = source.valor_liquido,
            target.tipo_doc              = source.tipo_doc,
            target.uf                    = source.uf,
            target.dq_flags              = source.dq_flags,
            target.record_hash           = source.record_hash,
            target._source_file          = source._source_file,
            target._ingest_timestamp     = source._ingest_timestamp,
            target.updated_at            = source.updated_at
    WHEN NOT MATCHED THEN
        INSERT *
    """
)

display(  # type: ignore[name-defined]
    spark.sql(f"DESCRIBE HISTORY {silver_table} LIMIT 5").select(  # type: ignore[name-defined]
        "version", "timestamp", "operation", "operationMetrics"
    )
)
