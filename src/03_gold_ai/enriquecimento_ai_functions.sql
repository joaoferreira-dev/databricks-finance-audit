-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Fase 3 — Camada Gold + Mosaic AI Functions
-- MAGIC Executa enriquecimento **estritamente incremental** usando `ai_classify`, `ai_extract`
-- MAGIC e `ai_query` (com Structured Outputs JSON e `failOnError => false`) apenas sobre
-- MAGIC registros novos, alterados ou com falha prévia de IA.

-- COMMAND ----------
CREATE WIDGET TEXT catalog DEFAULT 'dev_auditoria_financeira';
CREATE WIDGET TEXT ai_endpoint DEFAULT 'databricks-meta-llama-3-3-70b-instruct';

-- COMMAND ----------
-- 1. Garante existência da tabela Gold com Liquid Clustering
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.gold.transacoes_auditadas_ia') (
    tx_id STRING NOT NULL,
    data_emissao DATE NOT NULL,
    cnpj_emitente STRING,
    descricao_normalizada STRING,
    valor_liquido DECIMAL(18,2),
    tipo_doc STRING,
    uf STRING,
    dq_flags ARRAY<STRING>,
    record_hash STRING NOT NULL,
    categoria_despesa STRING,
    entidades_extraidas STRUCT<fornecedor: STRING, servico: STRING, imposto: STRING>,
    flag_anomalia BOOLEAN,
    nivel_risco STRING,
    justificativa_ia STRING,
    ai_status STRING,
    ai_error_message STRING,
    ai_model_version STRING,
    ai_processed_at TIMESTAMP
)
USING DELTA
CLUSTER BY (data_emissao, categoria_despesa)
COMMENT 'Transações financeiras classificadas e auditadas com Mosaic AI Functions (Gold)';

-- COMMAND ----------
-- 2. Seleciona APENAS o delta incremental (novos, hash alterado ou erro anterior)
CREATE OR REPLACE TEMP VIEW vw_silver_delta_para_ia AS
SELECT
    s.tx_id,
    s.data_emissao,
    s.cnpj_emitente,
    s.descricao_normalizada,
    s.valor_liquido,
    s.tipo_doc,
    s.uf,
    s.dq_flags,
    s.record_hash
FROM IDENTIFIER(:catalog || '.silver.transacoes_limpas') s
LEFT JOIN IDENTIFIER(:catalog || '.gold.transacoes_auditadas_ia') g
    ON s.tx_id = g.tx_id
WHERE g.tx_id IS NULL
   OR g.record_hash <> s.record_hash
   OR g.ai_status = 'ERROR';

SELECT count(*) AS registros_para_processar_na_ia FROM vw_silver_delta_para_ia;

-- COMMAND ----------
-- 3. Aplica ai_classify, ai_extract e ai_query (Structured Output + failOnError => false)
CREATE OR REPLACE TEMP VIEW vw_gold_ai_enriched AS
WITH ai_raw AS (
    SELECT
        tx_id,
        data_emissao,
        cnpj_emitente,
        descricao_normalizada,
        valor_liquido,
        tipo_doc,
        uf,
        dq_flags,
        record_hash,
        ai_classify(
            descricao_normalizada,
            ARRAY(
                'Infraestrutura Cloud',
                'Software/SaaS',
                'Servicos Contabeis',
                'Impostos/Taxas',
                'Logistica',
                'Outros'
            )
        ) AS categoria_despesa,
        ai_extract(
            descricao_normalizada,
            ARRAY('fornecedor', 'servico', 'imposto')
        ) AS entidades_extraidas,
        ai_query(
            :ai_endpoint,
            concat(
                'Você é um auditor fiscal/financeiro sênior. Avalie a transação abaixo quanto a possíveis anomalias ',
                '(ex.: ausência de NF, recibo avulso de alto valor, valor negativo ou outlier, duplicidade suspeita, ',
                'CNPJ inválido ou descrição incoerente). Responda estritamente no JSON solicitado.\n',
                'Descrição: ', descricao_normalizada, '\n',
                'Valor (BRL): ', cast(valor_liquido AS STRING), '\n',
                'Tipo Documento: ', tipo_doc, '\n',
                'Alertas DQ: ', coalesce(array_join(dq_flags, ', '), 'NENHUM')
            ),
            responseFormat => '{
                "type": "json_schema",
                "json_schema": {
                    "name": "auditoria_transacao",
                    "strict": true,
                    "schema": {
                        "type": "object",
                        "properties": {
                            "flag_anomalia": { "type": "boolean" },
                            "nivel_risco": { "type": "string", "enum": ["BAIXO", "MEDIO", "ALTO"] },
                            "justificativa": { "type": "string" }
                        },
                        "required": ["flag_anomalia", "nivel_risco", "justificativa"],
                        "additionalProperties": false
                    }
                }
            }',
            modelParameters => named_struct('temperature', 0.0, 'max_tokens', 250),
            failOnError => false
        ) AS ai_audit_resp
    FROM vw_silver_delta_para_ia
),
parsed AS (
    SELECT
        tx_id,
        data_emissao,
        cnpj_emitente,
        descricao_normalizada,
        valor_liquido,
        tipo_doc,
        uf,
        dq_flags,
        record_hash,
        categoria_despesa,
        entidades_extraidas,
        from_json(
            ai_audit_resp.result,
            'STRUCT<flag_anomalia: BOOLEAN, nivel_risco: STRING, justificativa: STRING>'
        ) AS audit_json,
        ai_audit_resp.errorMessage AS ai_error_message
    FROM ai_raw
)
SELECT
    tx_id,
    data_emissao,
    cnpj_emitente,
    descricao_normalizada,
    valor_liquido,
    tipo_doc,
    uf,
    dq_flags,
    record_hash,
    categoria_despesa,
    entidades_extraidas,
    audit_json.flag_anomalia AS flag_anomalia,
    audit_json.nivel_risco AS nivel_risco,
    left(audit_json.justificativa, 300) AS justificativa_ia,
    CASE WHEN ai_error_message IS NULL AND audit_json IS NOT NULL THEN 'SUCCESS' ELSE 'ERROR' END AS ai_status,
    ai_error_message,
    :ai_endpoint AS ai_model_version,
    current_timestamp() AS ai_processed_at
FROM parsed;

-- COMMAND ----------
-- 4. MERGE INTO idempotente na tabela Gold
MERGE INTO IDENTIFIER(:catalog || '.gold.transacoes_auditadas_ia') AS target
USING vw_gold_ai_enriched AS source
ON target.tx_id = source.tx_id
WHEN MATCHED THEN
    UPDATE SET *
WHEN NOT MATCHED THEN
    INSERT *;

-- COMMAND ----------
-- 5. Amostra de resultados auditados
SELECT
    tx_id,
    categoria_despesa,
    entidades_extraidas.fornecedor AS fornecedor,
    valor_liquido,
    flag_anomalia,
    nivel_risco,
    justificativa_ia,
    ai_status
FROM IDENTIFIER(:catalog || '.gold.transacoes_auditadas_ia')
ORDER BY ai_processed_at DESC
LIMIT 20;
