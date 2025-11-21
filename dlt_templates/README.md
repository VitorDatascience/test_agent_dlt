# Template DLT para DynamoDB

Este diretório contém os **templates base** usados para gerar pipelines Delta Live Tables (DLT) a partir de tabelas do DynamoDB.

## Arquivos do Template

- `setup_template.py`  
  Script **genérico de pipeline DLT**.  
  O `generate_dlt.py` (ou o agente `@dlt`) substitui `NOME_DA_TABELA` e gera um `setup.py` específico com:
  - tabela histórica `NOME_DA_TABELA_hist` (dump + CDC),
  - fluxo incremental com mapeamento de operações (`I/U/D`),
  - tabela final `NOME_DA_TABELA` usando `dlt.apply_changes` com SCD Type 1.

- `schema_template.py`  
  Exemplo genérico de `dump_schema` e `incremental_schema`:
  - `dump_schema`: estrutura `Item.campo.tipo` do dump histórico do DynamoDB.
  - `incremental_schema`: estrutura `Records[].dynamodb.Keys` + `Records[].dynamodb.NewImage` + `eventName`.

- `pipeline_template.yaml`  
  Configuração genérica de pipeline DLT (Databricks bundle), referenciando:
  - `./setup.py` como arquivo principal do pipeline,
  - variáveis `${var.*}` para cluster, catálogo, target e paths.

## Como o Generate / Agente Usa Esses Templates

1. O `generate_dlt.py` (ou o agente `@dlt`) lê estes arquivos:
   - `setup_template.py`
   - `schema_template.py`
   - `pipeline_template.yaml`
   - este `README.md`

2. Para cada nova tabela `NOME_DA_TABELA`, ele gera uma pasta de saída (por exemplo: `output/NOME_DA_TABELA`) com:

   - `setup.py` – pipeline DLT específico da tabela
   - `schemas.py` – schemas específicos (`dump_schema` e `incremental_schema`)
   - `pipeline_NOME_DA_TABELA.yaml` – configuração do pipeline DLT
   - `README.md` – documentação ajustada para a tabela

3. Dentro dos arquivos gerados, todo `NOME_DA_TABELA` é substituído pelo nome real passado ao script/agente.

## Como Adaptar para o Caso Real

1. **Ajuste os schemas**  
   - No arquivo gerado `schemas.py`, revise:
     - nomes de campos,
     - tipos (`StringType`, `DecimalType`, `BooleanType`, etc.),
     - estrutura de `Item` e `NewImage`.

2. **Ajuste o pipeline (`setup.py`)**  
   - Atualize os selects:
     - mapeando `Item.<campo>.<tipo>` → colunas flat da tabela histórica,
     - mapeando `Records.dynamodb.NewImage.<campo>.<tipo>` → colunas do CDC.
   - Valide as chaves usadas em `apply_changes(keys=[...])`.

3. **Ajuste o YAML**  
   - No `pipeline_NOME_DA_TABELA.yaml`:
     - configure corretamente:
       - `catalog`,
       - `target`,
       - `s3_path_source_data`,
       - parâmetros de cluster (node type, workers, etc).

4. **Deploy no Databricks**  
   - Suba os arquivos (setup.py, schemas.py, pipeline*.yaml) para o workspace,
   - Crie o pipeline via UI ou via Databricks CLI,
   - Configure os parâmetros (`var.*`) no bundle ou no job.

Este template foi pensado para ser o **padrão** que o agente `@dlt` deve seguir ao gerar novos pipelines.
