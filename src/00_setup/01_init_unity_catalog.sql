-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Fase 0 — Setup de Governança no Unity Catalog
-- MAGIC Cria Catalog, Schemas (Bronze, Silver, Gold), Managed Volumes e aplica tags/comentários.

-- COMMAND ----------
CREATE WIDGET TEXT catalog DEFAULT 'dev_auditoria_financeira';

-- COMMAND ----------
-- 1. Catálogo dedicado ao projeto
CREATE CATALOG IF NOT EXISTS IDENTIFIER(:catalog)
COMMENT 'Catálogo do projeto Auditor e Classificador de Transações e Notas Financeiras';

-- COMMAND ----------
-- 2. Schemas da Arquitetura Medallion
CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.bronze')
COMMENT 'Camada Bronze: arquivos brutos em Volumes, metadados do Auto Loader e tabelas raw';

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.silver')
COMMENT 'Camada Silver: transações limpas, tipadas, deduplicadas e tabela de quarentena';

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.gold')
COMMENT 'Camada Gold + IA: transações enriquecidas com Mosaic AI Functions e agregações';

-- COMMAND ----------
-- 3. Managed Volumes para landing zone e checkpoints do Auto Loader
CREATE VOLUME IF NOT EXISTS IDENTIFIER(:catalog || '.bronze.raw_transacoes')
COMMENT 'Landing zone de arquivos JSON/CSV brutos de transações financeiras';

CREATE VOLUME IF NOT EXISTS IDENTIFIER(:catalog || '.bronze.autoloader_meta')
COMMENT 'Checkpoints e schemaLocation gerenciados pelo Auto Loader (cloudFiles)';

-- COMMAND ----------
-- 4. Tags de governança (OPCIONAL: requer privilégio APPLY TAG e sintaxe suportada pelo runtime; falhou com PARSE_SYNTAX_ERROR no SQL Warehouse, por isso está comentado)
-- ALTER SCHEMA IDENTIFIER(:catalog || '.bronze') SET TAGS ('layer' = 'bronze', 'domain' = 'finance');
-- ALTER SCHEMA IDENTIFIER(:catalog || '.silver') SET TAGS ('layer' = 'silver', 'domain' = 'finance');
-- ALTER SCHEMA IDENTIFIER(:catalog || '.gold')   SET TAGS ('layer' = 'gold',   'domain' = 'finance', 'ai_enriched' = 'true');

-- COMMAND ----------
-- 5. Verificação final
SHOW SCHEMAS IN IDENTIFIER(:catalog);
SELECT volume_schema, volume_name FROM IDENTIFIER(:catalog || '.information_schema.volumes') WHERE volume_schema = 'bronze';
