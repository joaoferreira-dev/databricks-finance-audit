"""Regras reutilizáveis de limpeza, padronização e qualidade de dados (Camada Silver)."""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def parse_multi_format_date(col_name: str) -> Column:
    """Converte datas em múltiplos formatos (ISO, BR com barra ou hífen) de forma segura."""
    c = F.trim(F.col(col_name))
    return F.coalesce(
        F.try_to_date(c, F.lit("yyyy-MM-dd")),
        F.try_to_date(c, F.lit("dd/MM/yyyy")),
        F.try_to_date(c, F.lit("dd-MM-yyyy")),
    )


def parse_br_decimal_sql_safe(col_name: str) -> Column:
    """Versão compatível com PySpark 3.5+ / DBR 14.3+ usando F.expr('try_cast(...)')."""
    return F.expr(
        f"""
        try_cast(
            CASE
                WHEN trim({col_name}) LIKE '%,%'
                THEN replace(replace(trim({col_name}), '.', ''), ',', '.')
                ELSE trim({col_name})
            END AS DECIMAL(18,2)
        )
        """
    )


def apply_silver_transformations(df_bronze: DataFrame, outlier_threshold: float = 50000.0) -> DataFrame:
    """Aplica padronização de tipos, flags de DQ não bloqueantes, motivo de rejeição e record_hash."""
    df = (
        df_bronze.withColumn("tx_id_clean", F.trim(F.col("tx_id")))
        .withColumn("data_emissao_clean", parse_multi_format_date("data_emissao"))
        .withColumn("cnpj_clean", F.regexp_replace(F.coalesce(F.col("cnpj_emitente"), F.lit("")), r"[^0-9]", ""))
        .withColumn(
            "descricao_normalizada",
            F.trim(F.regexp_replace(F.coalesce(F.col("descricao_bruta"), F.lit("")), r"\s+", " ")),
        )
        .withColumn("valor_liquido", parse_br_decimal_sql_safe("valor_bruto"))
        .withColumn(
            "tipo_doc_clean",
            F.upper(F.regexp_replace(F.coalesce(F.trim(F.col("tipo_doc")), F.lit("NAO_INFORMADO")), "-", "")),
        )
        .withColumn(
            "uf_clean",
            F.when(F.length(F.trim(F.col("uf"))) == 2, F.upper(F.trim(F.col("uf")))).otherwise(F.lit("ND")),
        )
    )

    # Alertas não bloqueantes (seguem para Silver e enriquecem o contexto da IA na Gold)
    dq_flags = F.array_compact(
        F.array(
            F.when(F.col("valor_liquido") < 0, F.lit("VALOR_NEGATIVO")),
            F.when(F.abs(F.col("valor_liquido")) > F.lit(outlier_threshold), F.lit("VALOR_OUTLIER")),
            F.when(F.length(F.col("cnpj_clean")) != 14, F.lit("CNPJ_INVALIDO")),
            F.when(F.col("uf_clean") == "ND", F.lit("UF_AUSENTE")),
            F.when(F.col("_rescued_data").isNotNull(), F.lit("RESCUED_DATA_PRESENTE")),
        )
    )

    # Regras bloqueantes (enviam o registro para silver.transacoes_quarentena)
    rejection_reasons = F.array_compact(
        F.array(
            F.when(F.col("tx_id_clean").isNull() | (F.col("tx_id_clean") == ""), F.lit("TX_ID_NULO")),
            F.when(F.col("data_emissao_clean").isNull(), F.lit("DATA_INVALIDA")),
            F.when(F.col("valor_liquido").isNull(), F.lit("VALOR_INVALIDO")),
        )
    )

    return (
        df.withColumn("dq_flags", dq_flags)
        .withColumn(
            "motivo_rejeicao",
            F.when(F.size(rejection_reasons) > 0, F.concat_ws("; ", rejection_reasons)),
        )
        .withColumn(
            "record_hash",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.coalesce(F.col("data_emissao_clean").cast("string"), F.lit("")),
                    F.coalesce(F.col("cnpj_clean"), F.lit("")),
                    F.coalesce(F.col("descricao_normalizada"), F.lit("")),
                    F.coalesce(F.col("valor_liquido").cast("string"), F.lit("")),
                    F.coalesce(F.col("tipo_doc_clean"), F.lit("")),
                    F.coalesce(F.col("uf_clean"), F.lit("")),
                ),
                256,
            ),
        )
    )
