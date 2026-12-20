# Auditor e Classificador de Transações e Notas Financeiras (Databricks Lakehouse + Mosaic AI)

Projeto incremental de referência para validar **Unity Catalog**, **Auto Loader**, **Delta Lake** (`MERGE INTO`, Liquid Clustering, Change Data Feed, Time Travel), **Databricks AI Functions** (`ai_classify`, `ai_extract`, `ai_query`) e **Databricks Asset Bundles (DABs)**.

## Estrutura do Repositório

```text
auditoria-financeira-databricks/
├── databricks.yml                       # Configuração Databricks Asset Bundles (dev/prod)
├── resources/
│   └── auditoria_workflow.yml           # Workflow declarativo (Bronze -> Silver -> Gold AI)
├── src/
│   ├── 00_setup/
│   │   ├── 01_init_unity_catalog.sql    # Criação de Catalog, Schemas, Volumes e Tags
│   │   └── 02_gerador_dados_sinteticos.py # Gerador de lotes JSON com sujeira controlada
│   ├── 01_bronze/
│   │   └── ingestao_autoloader.py       # Ingestão incremental via Auto Loader (cloudFiles)
│   ├── 02_silver/
│   │   └── limpeza_e_merge.py           # DQ, quarentena, deduplicação e MERGE INTO
│   ├── 03_gold_ai/
│   │   ├── enriquecimento_ai_functions.sql # ai_classify, ai_extract e ai_query em lote
│   │   └── agregacao_auditoria.sql      # Visão consolidada por categoria/fornecedor
│   ├── 04_observabilidade/
│   │   └── validacao_e_custos.sql       # Testes de Time Travel, MERGE, acurácia e billing
│   └── utils/
│       └── dq_rules.py                  # Funções reutilizáveis de limpeza e DQ (PySpark)
├── sample_data/
│   ├── lote_001.json                    # 100 registros sintéticos prontos para teste (NDJSON)
│   ├── lote_002.json                    # 50 registros com duplicatas e updates propositais (NDJSON)
│   └── lote_003.csv                     # 5 registros de exemplo para ingestão CSV
└── tests/
    └── golden_dataset_validacao.json    # 20 casos rotulados para avaliar a precisão da IA
```

## Como Executar no Databricks

### Opção A: Execução Passo a Passo via Workspace / Git Folders
1. **Fase 0 (Setup):** Execute `src/00_setup/01_init_unity_catalog.sql` no SQL Editor ou Notebook (ajuste o parâmetro `catalog` se necessário; padrão: `dev_auditoria_financeira`).
2. **Carga do Lote 1:** Faça upload de `sample_data/lote_001.json` (ou arquivos `.csv` com cabeçalho `tx_id,data_emissao,cnpj_emitente,descricao_bruta,valor_bruto,tipo_doc,uf`, como `sample_data/lote_003.csv`) para o Volume `/Volumes/dev_auditoria_financeira/bronze/raw_transacoes/` **ou** execute o notebook `src/00_setup/02_gerador_dados_sinteticos.py` com `batch_number=1`.
3. **Fase 1 (Bronze):** Execute `src/01_bronze/ingestao_autoloader.py` (aceita tanto NDJSON `.json` quanto `.csv` no mesmo Volume; o parâmetro `csv_delimiter` tem padrão `,` e pode ser alterado para `;` em exportações PT-BR do Excel).
4. **Fase 2 (Silver):** Execute `src/02_silver/limpeza_e_merge.py`.
5. **Fase 3 (Gold + IA):** Execute `src/03_gold_ai/enriquecimento_ai_functions.sql` e depois `src/03_gold_ai/agregacao_auditoria.sql`.
6. **Validação Incremental (Lote 2):** Suba `sample_data/lote_002.json` no Volume e rode novamente Fases 1 → 3. Em seguida, utilize as queries de `src/04_observabilidade/validacao_e_custos.sql`.

### Opção B: Deploy com Databricks Asset Bundles (CLI)
```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run auditoria_financeira_pipeline -t dev
```

## Requisitos do Workspace
- Unity Catalog habilitado com permissão `CREATE CATALOG` (ou ajuste `catalog` para um catálogo existente).
- Databricks Runtime 14.3 LTS+ (ou Serverless Compute).
- Foundation Model APIs habilitadas na região (endpoint padrão configurado: `databricks-meta-llama-3-3-70b-instruct`, facilmente alterável via parâmetro `ai_endpoint`).

## CI/CD com GitHub Actions
- Workflow: `.github/workflows/databricks-bundle.yml`
- **Fluxo obrigatório de PR (veja [`AGENTS.md`](AGENTS.md)):** toda alteração vai em uma branch dedicada → abre Pull Request contra `main` → check `validate` (`databricks bundle validate -t dev`) precisa ficar verde → após revisão e aprovação do mantenedor, o merge na `main` dispara automaticamente `validate` + `deploy` (`bundle deploy -t dev`).
- Execução manual (`workflow_dispatch`): deploy + execução do Job `auditoria_financeira_pipeline` (opcional).
- Secrets necessários no repositório: `DATABRICKS_HOST` e `DATABRICKS_TOKEN` (PAT).
- Gratuito: repositório público (GitHub Actions ilimitado) + Databricks Free Edition (serverless).

