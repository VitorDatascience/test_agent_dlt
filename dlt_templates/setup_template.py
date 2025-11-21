# C:\Projetos\agente_pipeline\dlt_tamplete\setup_template.py
#
# Template genérico de pipeline DLT.
# O generate_dlt.py vai substituir NOME_DA_TABELA pelo nome real
# e gerar um setup.py específico para cada tabela.

import sys

# Caminhos configurados no pipeline (Databricks bundle / YAML)
sys.path.append(spark.conf.get("modules_path"))
sys.path.append(spark.conf.get("pipeline_path"))

import dlt
from pyspark.sql.functions import (
    col,
    when,
    expr,
    current_timestamp,
)
from pyspark.sql.types import *
from schemas import dump_schema, incremental_schema  # o agente vai gerar schemas.py


# ============================================================================
# Função utilitária simples para adicionar ingestion_ts
# (caso você já tenha uma função corporativa, pode substituir por import)
# ============================================================================

def add_ingestion_ts(df):
    """
    Adiciona coluna ingestion_ts com timestamp atual.
    Em produção, você pode substituir por lógica mais específica.
    """
    return df.withColumn("ingestion_ts", current_timestamp())


# Caminho base no S3 passado via configuração do pipeline
s3_path = spark.conf.get("s3_path_source_data")


# ============================================================================
# TABELA HISTÓRICA (BRONZE) - DUMP + CDC APPEND
# ============================================================================

@dlt.table(
    name="NOME_DA_TABELA_hist",
    table_properties={
        "layer": "processed",
        "data_type": "hist",
    },
)
def NOME_DA_TABELA_hist():
    """
    Lê o dump histórico da tabela DynamoDB (JSON no S3) e projeta
    as colunas relevantes para a tabela histórica.
    """
    df = (
        spark.readStream.format("cloudFiles")
        .schema(dump_schema)
        .option("cloudFiles.format", "json")
        .option("multiline", "true")
        .option("rescuedDataColumn", "_rescued_data")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .load(f"{s3_path}/load_files/data/*")
    )

    # TODO: Ajustar seleção de colunas conforme o schema real da tabela
    df_selected = df.select(
        col("Item.PK.S").alias("pk"),
        col("Item.SK.S").alias("sk"),
        # Exemplos genéricos:
        col("Item.exampleStringField.S").alias("example_string_field"),
        col("Item.exampleNumericField.N").cast("decimal(16,2)").alias("example_numeric_field"),
        col("Item.exampleBooleanField.BOOL").alias("example_boolean_field"),
    )

    df_final = add_ingestion_ts(df_selected)
    return df_final


# ============================================================================
# FLUXO CDC - APPEND NA TABELA HISTÓRICA
# ============================================================================

@dlt.append_flow(target="NOME_DA_TABELA_hist")
def append_NOME_DA_TABELA_hist():
    """
    Lê o stream incremental (CDC) do DynamoDB e faz append na tabela histórica.
    """
    df = (
        spark.readStream.format("cloudFiles")
        .schema(incremental_schema)
        .option("cloudFiles.format", "json")
        .option("multiline", "true")
        .option("rescuedDataColumn", "_rescued_data")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .load(f"{s3_path}/success/2*/*/*/")
    )

    # TODO: Ajustar os campos conforme o schema incremental real
    df_final = df.select(
        col("Records.dynamodb.Keys.PK.S").alias("pk"),
        col("Records.dynamodb.Keys.SK.S").alias("sk"),
        col("Records.dynamodb.NewImage.exampleStringField.S").alias("example_string_field"),
        col("Records.dynamodb.NewImage.exampleNumericField.N")
        .cast("decimal(16,2)")
        .alias("example_numeric_field"),
        col("Records.dynamodb.NewImage.exampleBooleanField.BOOL").alias(
            "example_boolean_field"
        ),
        col("Records.eventName").alias("event_name"),
    )

    df_final = df_final.withColumn(
        "op",
        when(col("event_name") == "REMOVE", "D")
        .when(col("event_name") == "MODIFY", "U")
        .when(col("event_name") == "INSERT", "I")
        .otherwise(col("event_name")),
    )

    df_final = add_ingestion_ts(df_final)
    return df_final


# ============================================================================
# TABELA FINAL (SILVER) - SCD TYPE 1 COM APPLY_CHANGES
# ============================================================================

dlt.create_streaming_table(
    name="NOME_DA_TABELA",
    table_properties={
        "layer": "processed",
        "data_type": "CDC",
    },
)

dlt.apply_changes(
    target="NOME_DA_TABELA",
    source="NOME_DA_TABELA_hist",
    # ATENÇÃO: ajuste as chaves conforme o caso real
    keys=["pk", "sk"],
    sequence_by=col("ingestion_ts"),
    apply_as_deletes=expr("op = 'D'"),
    except_column_list=["op", "event_name"],
    stored_as_scd_type=1,
)
