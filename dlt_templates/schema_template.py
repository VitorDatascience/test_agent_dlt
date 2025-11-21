# C:\Projetos\agente_pipeline\dlt_tamplete\schema_template.py

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    BooleanType,
    IntegerType,
    LongType,
    DecimalType,
)

# ============================================================================
# SCHEMA DO DUMP HISTÓRICO
# ============================================================================
# Estrutura típica de dump do DynamoDB exportado:
# Item.<campo>.<tipo>   (ex.: Item.PK.S, Item.totalCommitted.N)
#
# ATENÇÃO:
# - Este é APENAS UM EXEMPLO genérico.
# - O agente vai gerar um schemas.py específico para cada tabela,
#   mas este arquivo serve como "modelo mental" e fallback.
# - Ajuste campos/tipos conforme a tabela real se for usar este template direto.
# ============================================================================

dump_schema = StructType(
    [
        StructField(
            "Item",
            StructType(
                [
                    StructField("PK", StructType([StructField("S", StringType(), True)]), True),
                    StructField("SK", StructType([StructField("S", StringType(), True)]), True),
                    StructField("exampleStringField", StructType([StructField("S", StringType(), True)]), True),
                    StructField(
                        "exampleNumericField",
                        StructType([StructField("N", StringType(), True)]),
                        True,
                    ),
                    StructField(
                        "exampleBooleanField",
                        StructType([StructField("BOOL", BooleanType(), True)]),
                        True,
                    ),
                    # Adicione aqui outros campos conforme necessário
                ]
            ),
            True,
        )
    ]
)

# ============================================================================
# SCHEMA DO CDC INCREMENTAL
# ============================================================================
# Estrutura típica de stream CDC do DynamoDB:
#
# Records[].dynamodb.Keys.PK.S
# Records[].dynamodb.NewImage.<campo>.<tipo>
# Records[].eventName
#
# Novamente: isto é um EXEMPLO genérico.
# ============================================================================

incremental_schema = StructType(
    [
        StructField(
            "Records",
            StructType(
                [
                    StructField(
                        "dynamodb",
                        StructType(
                            [
                                StructField(
                                    "ApproximateCreationDateTime",
                                    LongType(),
                                    True,
                                ),
                                StructField(
                                    "Keys",
                                    StructType(
                                        [
                                            StructField(
                                                "PK",
                                                StructType(
                                                    [StructField("S", StringType(), True)]
                                                ),
                                                True,
                                            ),
                                            StructField(
                                                "SK",
                                                StructType(
                                                    [StructField("S", StringType(), True)]
                                                ),
                                                True,
                                            ),
                                        ]
                                    ),
                                    True,
                                ),
                                StructField(
                                    "NewImage",
                                    StructType(
                                        [
                                            StructField(
                                                "PK",
                                                StructType(
                                                    [StructField("S", StringType(), True)]
                                                ),
                                                True,
                                            ),
                                            StructField(
                                                "SK",
                                                StructType(
                                                    [StructField("S", StringType(), True)]
                                                ),
                                                True,
                                            ),
                                            StructField(
                                                "exampleStringField",
                                                StructType(
                                                    [StructField("S", StringType(), True)]
                                                ),
                                                True,
                                            ),
                                            StructField(
                                                "exampleNumericField",
                                                StructType(
                                                    [StructField("N", StringType(), True)]
                                                ),
                                                True,
                                            ),
                                            StructField(
                                                "exampleBooleanField",
                                                StructType(
                                                    [StructField("BOOL", BooleanType(), True)]
                                                ),
                                                True,
                                            ),
                                            # Adicione aqui outros campos conforme necessário
                                        ]
                                    ),
                                    True,
                                ),
                            ]
                        ),
                        True,
                    ),
                    StructField("eventName", StringType(), True),
                ]
            ),
            True,
        )
    ]
)
