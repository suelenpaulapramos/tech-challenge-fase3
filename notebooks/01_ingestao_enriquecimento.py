# Databricks notebook source
# MAGIC %md
# MAGIC # Fase 3 | Bronze: ingestão das fontes de enriquecimento
# MAGIC Traz da Base dos Dados (BigQuery) as variáveis de **escola** e de **município** que complementam os alunos da Fase 2.
# MAGIC
# MAGIC Regras deste notebook:
# MAGIC - lê **só as colunas necessárias** e **só os anos necessários**, para reduzir a leitura (e o custo) no BigQuery;
# MAGIC - os alunos são de 2023 e 2024, então o enriquecimento vai **até 2023**: a regra do cruzamento é usar o último ano **anterior** ao da prova (isso evita vazamento);
# MAGIC - a Bronze continua histórica (cada carga é um lote novo).

# COMMAND ----------

# MAGIC %pip install google-cloud-bigquery google-cloud-bigquery-storage pandas pyarrow db-dtypes

# COMMAND ----------

# MAGIC %restart_python

# COMMAND ----------

# MAGIC %run ./_common_ingestao

# COMMAND ----------

dbutils.widgets.dropdown("incluir_inse", "nao", ["nao", "sim"], "Incluir INSE 2014-2015 (experimento opcional)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Indicadores educacionais por escola (anos iniciais do ensino fundamental)

# COMMAND ----------

ingest_bq_table(
    entity="escola_indicadores",
    source_table="basedosdados.br_inep_indicadores_educacionais.escola",
    target_table="workspace.bronze.escola_indicadores_raw",
    colunas=[
        "ano", "id_municipio", "id_escola", "localizacao", "rede",
        "atu_ef_anos_iniciais", "atu_ef_2_ano",
        "had_ef_anos_iniciais", "had_ef_2_ano",
        "tdi_ef_anos_iniciais", "tdi_ef_2_ano",
        "taxa_aprovacao_ef_anos_iniciais", "taxa_aprovacao_ef_2_ano",
        "taxa_reprovacao_ef_anos_iniciais", "taxa_reprovacao_ef_2_ano",
        "taxa_abandono_ef_anos_iniciais", "taxa_abandono_ef_2_ano",
        "tnr_ef_anos_iniciais", "dsu_ef_anos_iniciais",
        "afd_ef_anos_iniciais_grupo_1", "afd_ef_anos_iniciais_grupo_2", "afd_ef_anos_iniciais_grupo_3",
        "afd_ef_anos_iniciais_grupo_4", "afd_ef_anos_iniciais_grupo_5",
        "ied_ef_anos_iniciais_nivel_1", "ied_ef_anos_iniciais_nivel_2", "ied_ef_anos_iniciais_nivel_3",
        "ied_ef_anos_iniciais_nivel_4", "ied_ef_anos_iniciais_nivel_5", "ied_ef_anos_iniciais_nivel_6",
    ],
    filtro="ano BETWEEN 2019 AND 2023",
    max_bytes_billed=5_000_000_000,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Censo Escolar por escola (estrutura)

# COMMAND ----------

ingest_bq_table(
    entity="escola_censo",
    source_table="basedosdados.br_inep_censo_escolar.escola",
    target_table="workspace.bronze.escola_censo_raw",
    colunas=[
        "ano", "sigla_uf", "id_municipio", "id_escola", "rede",
        "tipo_localizacao", "tipo_localizacao_diferenciada",
        "agua_rede_publica", "agua_potavel", "agua_inexistente",
        "energia_rede_publica", "energia_inexistente",
        "esgoto_rede_publica", "esgoto_inexistente",
        "banheiro", "biblioteca", "biblioteca_sala_leitura", "sala_leitura",
        "laboratorio_informatica", "laboratorio_ciencias", "quadra_esportes",
        "sala_professor", "sala_atendimento_especial", "acessibilidade_inexistente",
        "quantidade_sala_existente", "quantidade_sala_utilizada", "quantidade_sala_utilizada_climatizada",
        "equipamento_computador", "quantidade_computador_aluno", "quantidade_computador",
        "quantidade_equipamento_tv", "quantidade_equipamento_multimidia", "quantidade_equipamento_lousa_digital",
        "internet", "internet_alunos", "internet_aprendizagem", "banda_larga",
        "profissional_bibliotecario", "alimentacao",
    ],
    filtro="ano BETWEEN 2019 AND 2023",
    max_bytes_billed=10_000_000_000,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. IDEB por escola e por município (anos iniciais, até 2023)

# COMMAND ----------

_cols_ideb = ["ano", "id_municipio", "rede", "ensino", "anos_escolares", "taxa_aprovacao",
              "indicador_rendimento", "nota_saeb_matematica", "nota_saeb_lingua_portuguesa",
              "nota_saeb_media_padronizada", "ideb"]
_filtro_ideb = "anos_escolares = 'iniciais (1-5)' AND ano BETWEEN 2017 AND 2023"

ingest_bq_table(
    entity="escola_ideb",
    source_table="basedosdados.br_inep_ideb.escola",
    target_table="workspace.bronze.escola_ideb_raw",
    colunas=["id_escola"] + _cols_ideb,
    filtro=_filtro_ideb,
    max_bytes_billed=2_000_000_000,
)

ingest_bq_table(
    entity="municipio_ideb",
    source_table="basedosdados.br_inep_ideb.municipio",
    target_table="workspace.bronze.municipio_ideb_raw",
    colunas=_cols_ideb,
    filtro=_filtro_ideb,
    max_bytes_billed=2_000_000_000,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Município: população, PIB e Censo 2022

# COMMAND ----------

ingest_bq_table(
    entity="municipio_populacao",
    source_table="basedosdados.br_ibge_populacao.municipio",
    target_table="workspace.bronze.municipio_populacao_raw",
    colunas=["ano", "sigla_uf", "id_municipio", "populacao"],
    filtro="ano BETWEEN 2019 AND 2023",
    max_bytes_billed=1_000_000_000,
)

ingest_bq_table(
    entity="municipio_pib",
    source_table="basedosdados.br_ibge_pib.municipio",
    target_table="workspace.bronze.municipio_pib_raw",
    colunas=["ano", "id_municipio", "pib", "impostos_liquidos", "va",
             "va_agropecuaria", "va_industria", "va_servicos", "va_adespss"],
    filtro="ano BETWEEN 2019 AND 2023",
    max_bytes_billed=1_000_000_000,
)

ingest_bq_table(
    entity="municipio_censo2022",
    source_table="basedosdados.br_ibge_censo_2022.municipio",
    target_table="workspace.bronze.municipio_censo2022_raw",
    max_bytes_billed=1_000_000_000,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. (Opcional) Nível socioeconômico da escola, 2014 e 2015
# MAGIC Dado antigo (8 a 9 anos antes da prova). Só entra no modelo como **experimento**, com a ressalva registrada no README.

# COMMAND ----------

if dbutils.widgets.get("incluir_inse") == "sim":
    ingest_bq_table(
        entity="escola_inse",
        source_table="basedosdados.br_inep_indicadores_educacionais.escola_nivel_socioeconomico",
        target_table="workspace.bronze.escola_inse_raw",
        max_bytes_billed=1_000_000_000,
    )
else:
    print("INSE não incluído (widget incluir_inse = nao).")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Conferência
# MAGIC Linhas por tabela e volume lido no BigQuery nesta execução.

# COMMAND ----------

display(spark.sql("""
    SELECT entity, row_count, ROUND(bytes_billed / 1024 / 1024, 1) AS mib_cobrados, recorded_at
    FROM workspace.monitoring.finops_ingestion
    WHERE entity IN ('escola_indicadores','escola_censo','escola_ideb','municipio_ideb',
                     'municipio_populacao','municipio_pib','municipio_censo2022','escola_inse')
    ORDER BY recorded_at DESC
    LIMIT 12
"""))
