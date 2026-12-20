-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Fase 3 — Agregação Analítica (Gold Resumo para BI / AI/BI Genie)

-- COMMAND ----------
CREATE WIDGET TEXT catalog DEFAULT 'dev_auditoria_financeira';

-- COMMAND ----------
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.gold.resumo_auditoria')
CLUSTER BY (mes_emissao, categoria_despesa)
COMMENT 'Resumo executivo de transações, anomalias e risco por mês, categoria e fornecedor'
AS
SELECT
    date_trunc('MONTH', data_emissao) AS mes_emissao,
    coalesce(categoria_despesa, 'NAO_CLASSIFICADO') AS categoria_despesa,
    coalesce(upper(trim(entidades_extraidas.fornecedor)), 'NAO_IDENTIFICADO') AS fornecedor,
    count(*) AS qtd_transacoes,
    sum(valor_liquido) AS valor_total_brl,
    sum(CASE WHEN flag_anomalia THEN 1 ELSE 0 END) AS qtd_anomalias,
    round(
        100.0 * sum(CASE WHEN flag_anomalia THEN 1 ELSE 0 END) / nullif(count(*), 0),
        2
    ) AS pct_anomalias,
    sum(CASE WHEN nivel_risco = 'ALTO' THEN 1 ELSE 0 END) AS qtd_risco_alto,
    sum(CASE WHEN ai_status = 'ERROR' THEN 1 ELSE 0 END) AS qtd_erros_ia,
    max(ai_processed_at) AS ultima_atualizacao
FROM IDENTIFIER(:catalog || '.gold.transacoes_auditadas_ia')
GROUP BY 1, 2, 3;

SELECT * FROM IDENTIFIER(:catalog || '.gold.resumo_auditoria')
ORDER BY qtd_anomalias DESC, valor_total_brl DESC
LIMIT 20;
