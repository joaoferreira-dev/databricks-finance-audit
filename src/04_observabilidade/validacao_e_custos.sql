-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Fase 4 — Validação do Lakehouse (Idempotência, MERGE, Time Travel e Custos de IA)

-- COMMAND ----------
CREATE WIDGET TEXT catalog DEFAULT 'dev_auditoria_financeira';

-- COMMAND ----------
-- 1. Conferência de volumes entre camadas (Bronze vs. Silver vs. Quarentena vs. Gold)
SELECT 'bronze.transacoes_raw' AS camada, count(*) AS total_linhas FROM IDENTIFIER(:catalog || '.bronze.transacoes_raw')
UNION ALL
SELECT 'silver.transacoes_limpas', count(*) FROM IDENTIFIER(:catalog || '.silver.transacoes_limpas')
UNION ALL
SELECT 'silver.transacoes_quarentena', count(*) FROM IDENTIFIER(:catalog || '.silver.transacoes_quarentena')
UNION ALL
SELECT 'gold.transacoes_auditadas_ia', count(*) FROM IDENTIFIER(:catalog || '.gold.transacoes_auditadas_ia');

-- COMMAND ----------
-- 2. Auditoria de deduplicação na Silver (deve retornar 0)
SELECT count(*) AS tx_ids_duplicados
FROM (
    SELECT tx_id FROM IDENTIFIER(:catalog || '.silver.transacoes_limpas')
    GROUP BY tx_id HAVING count(*) > 1
);

-- COMMAND ----------
-- 3. Histórico Delta e métricas do MERGE INTO
SELECT
    version,
    timestamp,
    operation,
    operationMetrics.numTargetRowsInserted AS inserted,
    operationMetrics.numTargetRowsUpdated AS updated,
    operationMetrics.numTargetRowsDeleted AS deleted
FROM (DESCRIBE HISTORY IDENTIFIER(:catalog || '.silver.transacoes_limpas'))
ORDER BY version DESC
LIMIT 10;

-- COMMAND ----------
-- 4. Exemplo de Delta Time Travel (comparar versão atual com versão anterior)
-- Descomente após ter pelo menos 2 versões na tabela Silver:
-- SELECT * FROM IDENTIFIER(:catalog || '.silver.transacoes_limpas')
-- EXCEPT
-- SELECT * FROM IDENTIFIER(:catalog || '.silver.transacoes_limpas') VERSION AS OF 0;
--
-- Para restaurar em caso de erro simulado:
-- RESTORE TABLE IDENTIFIER(:catalog || '.silver.transacoes_limpas') TO VERSION AS OF 1;

-- COMMAND ----------
-- 5. Taxa de sucesso e distribuição de risco nas chamadas de AI Functions
SELECT
    ai_status,
    nivel_risco,
    flag_anomalia,
    count(*) AS qtd
FROM IDENTIFIER(:catalog || '.gold.transacoes_auditadas_ia')
GROUP BY 1, 2, 3
ORDER BY 1, 4 DESC;

-- COMMAND ----------
-- 6. Observabilidade de custos (DBUs de Model Serving / AI Functions últimos 7 dias)
-- Requer permissão SELECT no catálogo system.billing
SELECT
    usage_date,
    sku_name,
    usage_unit,
    round(sum(usage_quantity), 4) AS total_usage
FROM system.billing.usage
WHERE usage_date >= current_date() - INTERVAL 7 DAYS
  AND (
      sku_name LIKE '%MODEL_SERVING%'
      OR sku_name LIKE '%FOUNDATION_MODEL%'
      OR sku_name LIKE '%SERVERLESS%'
  )
GROUP BY 1, 2, 3
ORDER BY usage_date DESC, total_usage DESC;
