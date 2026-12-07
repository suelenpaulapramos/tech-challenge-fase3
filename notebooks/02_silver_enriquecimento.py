# Databricks notebook source
# MAGIC %md
# MAGIC # Fase 3 | Silver: contexto do município
# MAGIC **Por que por município?** Os códigos de escola dos alunos (`60000001` a `60042811`) são anônimos e não existem no Censo Escolar. Por isso as variáveis de escola entram **resumidas por município** (por exemplo, % das escolas públicas com biblioteca).
# MAGIC
# MAGIC **Como funciona (área de preparação):**
# MAGIC 1. as tabelas são gravadas primeiro em `workspace.silver_staging`;
# MAGIC 2. uma conferência de qualidade roda sobre elas;
# MAGIC 3. **só se tudo passar** elas são promovidas para `workspace.silver`. Se algo falhar, a Silver publicada não muda.
# MAGIC
# MAGIC A Bronze guarda todos os lotes; aqui usamos só o mais recente de cada tabela.

# COMMAND ----------

from datetime import datetime, timezone
from pyspark.sql import functions as F

META = ["data_ingestao", "fonte", "lote_id"]
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.silver_staging")
STAGING = "workspace.silver_staging"
FINAL = "workspace.silver"
TABELAS = []  # tabelas preparadas nesta execução

def ler_ultimo_lote(tabela):
    df = spark.table(tabela)
    lote = df.orderBy(F.col("data_ingestao").desc()).select("lote_id").first()[0]
    print(f"{tabela}: usando o lote mais recente ({lote})")
    return df.filter(F.col("lote_id") == lote).drop(*META)

def limpar_ids(df):
    for c in ("id_municipio", "id_escola"):
        if c in df.columns:
            df = df.withColumn(c, F.regexp_replace(F.trim(F.col(c).cast("string")), r"\.0$", ""))
    if "ano" in df.columns:
        df = df.withColumn("ano", F.col("ano").cast("int"))
    return df

def preparar(df, nome, chave):
    """Grava na área de preparação (ainda não publica)."""
    (df.write.mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(f"{STAGING}.{nome}"))
    TABELAS.append((nome, chave))
    print(f"  preparada: {nome}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Município: população, PIB, Censo 2022 e IDEB

# COMMAND ----------

pop = limpar_ids(ler_ultimo_lote("workspace.bronze.municipio_populacao_raw"))
preparar(pop, "municipio_populacao", ["ano", "id_municipio"])

pib = limpar_ids(ler_ultimo_lote("workspace.bronze.municipio_pib_raw"))
preparar(pib, "municipio_pib", ["ano", "id_municipio"])

c22 = limpar_ids(ler_ultimo_lote("workspace.bronze.municipio_censo2022_raw"))
preparar(c22, "municipio_censo2022", ["id_municipio"])

ideb_m = limpar_ids(ler_ultimo_lote("workspace.bronze.municipio_ideb_raw"))
preparar(ideb_m, "municipio_ideb", ["ano", "id_municipio", "rede"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Escolas públicas resumidas por município (Censo Escolar e indicadores)
# MAGIC Só escolas públicas (rede diferente de privada). Os percentuais ignoram escolas sem informação.

# COMMAND ----------

SIM_NAO = ["agua_rede_publica", "agua_potavel", "agua_inexistente", "energia_rede_publica", "energia_inexistente",
           "esgoto_rede_publica", "esgoto_inexistente", "banheiro", "biblioteca", "biblioteca_sala_leitura",
           "sala_leitura", "laboratorio_informatica", "laboratorio_ciencias", "quadra_esportes", "sala_professor",
           "sala_atendimento_especial", "acessibilidade_inexistente", "equipamento_computador", "internet",
           "internet_alunos", "internet_aprendizagem", "banda_larga", "profissional_bibliotecario", "alimentacao"]
QUANTIDADES = ["quantidade_sala_existente", "quantidade_sala_utilizada", "quantidade_sala_utilizada_climatizada",
               "quantidade_computador_aluno", "quantidade_computador", "quantidade_equipamento_tv",
               "quantidade_equipamento_multimidia", "quantidade_equipamento_lousa_digital"]

censo = limpar_ids(ler_ultimo_lote("workspace.bronze.escola_censo_raw"))
censo = censo.filter(~F.lower(F.col("rede")).isin("privada"))

agregados = [F.count("*").alias("n_escolas_publicas")]
agregados += [F.round(100 * F.avg(F.col(c).cast("double")), 2).alias(f"pct_{c}") for c in SIM_NAO]
agregados += [F.round(F.avg(F.col(c).cast("double")), 3).alias(f"media_{c}") for c in QUANTIDADES]
agregados.append(F.round(100 * F.avg(F.when(F.lower(F.col("tipo_localizacao")) == "rural", 1.0).otherwise(0.0)), 2)
                 .alias("pct_escolas_rurais"))
censo_mun = censo.groupBy("ano", "id_municipio").agg(*agregados)

ind = limpar_ids(ler_ultimo_lote("workspace.bronze.escola_indicadores_raw"))
ind = ind.filter(~F.lower(F.col("rede")).isin("privada"))
cols_ind = [c for c in ind.columns if c not in ("ano", "id_municipio", "id_escola", "localizacao", "rede")]
ind_mun = ind.groupBy("ano", "id_municipio").agg(
    *[F.round(F.avg(F.col(c).cast("double")), 3).alias(f"ind_media_{c}") for c in cols_ind])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Tabela única `municipio_contexto_ano` (uma linha por município e ano)

# COMMAND ----------

base = pop.select("ano", "id_municipio", "sigla_uf", "populacao").join(
    pib.select("ano", "id_municipio", "pib", "impostos_liquidos", "va", "va_agropecuaria",
               "va_industria", "va_servicos", "va_adespss"), ["ano", "id_municipio"], "left")

contexto = (base
    .join(censo_mun, ["ano", "id_municipio"], "left")
    .join(ind_mun, ["ano", "id_municipio"], "left")
    .withColumn("pib_por_habitante", F.when(F.col("populacao") > 0, F.col("pib") / F.col("populacao")))
    .withColumn("pct_va_agropecuaria", F.when(F.col("va") > 0, 100 * F.col("va_agropecuaria") / F.col("va")))
    .withColumn("pct_va_industria", F.when(F.col("va") > 0, 100 * F.col("va_industria") / F.col("va")))
    .withColumn("pct_va_servicos", F.when(F.col("va") > 0, 100 * F.col("va_servicos") / F.col("va")))
    .withColumn("pct_va_adm_publica", F.when(F.col("va") > 0, 100 * F.col("va_adespss") / F.col("va")))
    .drop("va_agropecuaria", "va_industria", "va_servicos", "va_adespss"))
preparar(contexto, "municipio_contexto_ano", ["ano", "id_municipio"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Conferência de qualidade e promoção
# MAGIC Se qualquer verificação obrigatória falhar, **nada é publicado** na Silver e o notebook para com erro.

# COMMAND ----------

resultados = []  # (verificacao, valor, limite, obrigatoria, ok)

def registrar(nome, valor, limite, obrigatoria=True, maior_melhor=True):
    ok = (valor >= limite) if maior_melhor else (valor <= limite)
    resultados.append((nome, float(valor), float(limite), obrigatoria, bool(ok)))

# 4.1 chave única em cada tabela preparada
for nome, chave in TABELAS:
    t = spark.table(f"{STAGING}.{nome}")
    registrar(f"{nome}: linhas repetidas na chave", t.count() - t.select(*chave).distinct().count(), 0,
              maior_melhor=False)

# 4.2 municípios por ano no contexto
ctx = spark.table(f"{STAGING}.municipio_contexto_ano")
menor = ctx.groupBy("ano").count().agg(F.min("count")).first()[0]
registrar("contexto: menor número de municípios em um ano", menor, 5560)

# 4.3 cobertura: % dos alunos (presença = 1) que acham o município (ano da prova - 1)
alunos = (spark.table("workspace.silver.alunos").filter("presenca = '1'")
          .select("ano", F.trim(F.col("id_municipio").cast("string")).alias("id_municipio"))
          .withColumn("ano_ref", F.col("ano") - 1))

def cobertura(coluna):
    c = ctx.filter(F.col(coluna).isNotNull()).select(F.col("ano").alias("_a"), "id_municipio").distinct()
    j = alunos.join(c, (alunos.id_municipio == c.id_municipio) & (alunos.ano_ref == c._a), "left")
    return j.agg(F.round(100 * F.avg(F.when(F.col("_a").isNotNull(), 1.0).otherwise(0.0)), 2)).first()[0]

registrar("cobertura alunos: população (%)", cobertura("populacao"), 99.5)
registrar("cobertura alunos: PIB (%)", cobertura("pib"), 99.5)
registrar("cobertura alunos: escolas do Censo Escolar (%)", cobertura("n_escolas_publicas"), 97.0)
registrar("cobertura alunos: indicadores das escolas (%)", cobertura("ind_media_atu_ef_anos_iniciais"), 90.0,
          obrigatoria=False)

df_res = spark.createDataFrame(resultados, "verificacao string, valor double, limite double, obrigatoria boolean, ok boolean")
display(df_res)

# guarda o histórico das verificações
(df_res.withColumn("executado_em", F.lit(datetime.now(timezone.utc).replace(tzinfo=None)).cast("timestamp"))
       .write.mode("append").option("mergeSchema", "true").saveAsTable("workspace.monitoring.fase3_dq_silver"))

falhas = [r for r in resultados if r[3] and not r[4]]
if falhas:
    raise Exception("Verificação obrigatória reprovada; a Silver NÃO foi alterada: "
                    + "; ".join(f"{r[0]} (valor {r[1]}, limite {r[2]})" for r in falhas))
print("Todas as verificações obrigatórias passaram. Promovendo para a Silver.")

# COMMAND ----------

for nome, _ in TABELAS:
    spark.sql(f"CREATE OR REPLACE TABLE {FINAL}.{nome} AS SELECT * FROM {STAGING}.{nome}")
    print(f"  publicada: {FINAL}.{nome}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Limpeza das tabelas de escola da primeira tentativa
# MAGIC Essas três tabelas da Silver foram criadas antes de descobrirmos que os códigos de escola dos alunos são anônimos. Não são mais usadas (o resumo por município vem direto da Bronze). Podem ser apagadas, e a Bronze continua com os dados originais.

# COMMAND ----------

for t in ["escola_indicadores", "escola_censo", "escola_ideb"]:
    spark.sql(f"DROP TABLE IF EXISTS workspace.silver.{t}")
    print(f"  removida: workspace.silver.{t}")
