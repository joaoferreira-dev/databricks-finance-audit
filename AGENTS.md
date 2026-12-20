# Memória e Regras do Projeto — Auditoria Financeira (Databricks)

Este arquivo é carregado automaticamente como regra do workspace e define o fluxo obrigatório de evolução e as diretrizes técnicas do projeto.

## 1. Fluxo Obrigatório de Git e GitHub (Pull Request antes da `main`)

1. **Proibido `git push` direto para `main`.** Toda e qualquer alteração de código, configuração ou documentação deve ser feita em uma branch dedicada (`feat/...`, `fix/...`, `chore/...`, `docs/...`).
2. **Abrir Pull Request (PR) contra `main`** usando o template [`.github/pull_request_template.md`](.github/pull_request_template.md), explicando claramente o que mudou, por quê e qual é o impacto esperado.
3. **Validar via CI no PR:** aguardar o job `validate` (`databricks bundle validate -t dev`) ficar verde no GitHub Actions.
4. **Aguardar avaliação e permissão explícita do usuário** antes de fazer merge para `main`. Nunca fazer merge de PR por conta própria sem aprovação expressa.
5. **Evolução até `main` e execução do fluxo:** após o merge autorizado, o GitHub Actions executa automaticamente `validate` + `deploy` (`databricks bundle deploy -t dev`). A execução do Job `auditoria_financeira_pipeline` ocorre via `workflow_dispatch` quando solicitada ou autorizada pelo usuário.
6. **Nunca executar `databricks bundle deploy` localmente** — todos os deploys devem passar pela esteira do GitHub Actions.

## 2. Diretrizes e Restrições do Projeto (Memória Operacional)

- **Intuito educacional e 100% gratuito:** manter o repositório público (GitHub Actions ilimitado) e utilizar o Databricks Free Edition (apenas Serverless Compute; nunca adicionar Job Clusters clássicos ou recursos pagos).
- **Segurança:** nunca commitar tokens (PAT), credenciais ou URL/host do workspace em arquivos versionados; usar exclusivamente GitHub Secrets (`DATABRICKS_HOST`, `DATABRICKS_TOKEN`).
- **Unity Catalog (`dev`):** catálogo `dev_auditoria_financeira`, schemas `bronze`, `silver` e `gold`, e Volumes `raw_transacoes` / `autoloader_meta`. O trecho `ALTER SCHEMA ... SET TAGS` permanece comentado/opcional em `src/00_setup/01_init_unity_catalog.sql`.
- **Mosaic AI Functions no Free Edition:** `ai_classify` e `ai_extract` falham com `PERMISSION_DENIED` no modelo interno gerenciado do Free Edition. Manter a consolidação em uma única chamada `ai_query` com Structured Outputs (`json_schema` + `failOnError => false`) no endpoint `databricks-meta-llama-3-3-70b-instruct` em `src/03_gold_ai/enriquecimento_ai_functions.sql`.
