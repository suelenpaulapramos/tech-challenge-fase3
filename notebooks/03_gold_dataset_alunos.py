# Databricks notebook source
# MAGIC %md
# MAGIC # Fase 3 | Gold: tabela de modelagem dos alunos (`ds_alunos_fase3`)
# MAGIC Uma linha por aluno que fez a prova (`presenca = '1'`), com o contexto do município **de anos anteriores ao da prova**.
# MAGIC
# MAGIC **Regras contra vazamento (uso de informação do futuro):**
# MAGIC - `proficiencia` (define o alvo) e `preenchimento_caderno` (ligado ao resultado) **não entram**;
# MAGIC - população, PIB e Censo Escolar: ano da prova **menos 1**;
# MAGIC - indicadores das escolas e IDEB: **último ano anterior** à prova que tenha dado utilizável (2022 dos indicadores está vazio);
# MAGIC - variável com menos de 90% de preenchimento no ano usado é descartada.
# MAGIC
# MAGIC O código da escola é anônimo: fica na tabela **só** para separar treino e teste por escola (sem misturar alunos da mesma escola), nunca como variável.
# MAGIC
# MAGIC A tabela é gravada em `workspace.gold_staging` e só vai para `workspace.gold` se a conferência passar.

# COMMAND ----------

from datetime import datetime, timezone
from pyspark.sql import functions as F

STAGING = "workspace.gold_staging.ds_alunos_fase3"
FINAL = "workspace.gold.ds_alunos_fase3"
MIN_PREENCHIMENTO = 0.90

alunos_bruto = spark.table("workspace.silver.alunos").filter("presenca = '1'")
for c in ["alfabetizado", "serie", "rede_codigo"]:
    print(f"Valores de {c}:")
    display(alunos_bruto.groupBy(c).count().orderBy(c))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Base dos alunos e alvo

# COMMAND ----------

al = F.lower(F.trim(F.col("alfabetizado").cast("string")))
alvo = (F.when(al.isin("1", "true", "sim", "alfabetizado"), 1)
         .when(al.isin("0", "false", "nao", "não", "não alfabetizado"), 0)
         .cast("int"))

base = alunos_bruto.select(
    F.col("ano").cast("int").alias("ano"),
    F.trim(F.col("id_municipio").cast("string")).alias("id_municipio"),
    F.col("id_escola").cast("string").alias("id_escola_anonimo"),   # só para separar treino/teste
    F.col("id_aluno").cast("string").alias("id_aluno"),
    F.col("serie"),
    F.col("rede_codigo"),
    alvo.alias("alfabetizado"),
    F.col("peso_aluno").cast("double").alias("peso_aluno"),
)
n_base = base.count()
print("Alunos (presenca = 1):", n_base)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Anos de referência de cada fonte (regra do último ano anterior à prova)

# COMMAND ----------

ctx = spark.table("workspace.silver.municipio_contexto_ano")
ideb = spark.table("workspace.silver.municipio_ideb").filter(F.lower(F.col("rede")) == "publica")

cobertura = {r["ano"]: r["c"] for r in ctx.groupBy("ano").agg(
    F.avg(F.col("ind_media_atu_ef_anos_iniciais").isNotNull().cast("double")).alias("c")).collect()}
anos_ind_ok = sorted(a for a, c in cobertura.items() if c >= MIN_PREENCHIMENTO)
anos_ideb = sorted(r["ano"] for r in ideb.select("ano").distinct().collect())

def ultimo_anterior(ano, anos):
    cand = [a for a in anos if a < ano]
    return max(cand) if cand else None

anos_prova = sorted(r["ano"] for r in base.select("ano").distinct().collect())
mapa_py = [(a, a - 1, ultimo_anterior(a, anos_ind_ok), ultimo_anterior(a, anos_ideb)) for a in anos_prova]
mapa = spark.createDataFrame(mapa_py, "ano int, ano_ctx int, ano_ind int, ano_ideb int")
print("Anos com indicadores utilizáveis:", anos_ind_ok, "| anos de IDEB:", anos_ideb)
display(mapa)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Contexto do município de cada fonte

# COMMAND ----------

# 3.1 População, PIB e escolas (Censo Escolar): ano da prova - 1
cols_ind = [c for c in ctx.columns if c.startswith("ind_media_")]
cols_ctx = [c for c in ctx.columns if c not in cols_ind + ["ano", "id_municipio"]]
ctx_a = ctx.select(F.col("ano").alias("ano_ctx"), "id_municipio", *cols_ctx)

# 3.2 Indicadores das escolas: só os preenchidos em pelo menos 90% nos anos usados
anos_usados_ind = [m[2] for m in mapa_py if m[2] is not None]
cov_ind = ctx.filter(F.col("ano").isin(anos_usados_ind)).groupBy("ano").agg(
    *[F.avg(F.col(c).isNotNull().cast("double")).alias(c) for c in cols_ind]).collect()
minimo = {c: min(r[c] for r in cov_ind) for c in cols_ind}
cols_ind_ok = [c for c in cols_ind if minimo[c] >= MIN_PREENCHIMENTO]
print("Indicadores mantidos:", [c.replace("ind_media_", "") for c in cols_ind_ok])
print("Indicadores descartados (pouco preenchimento):",
      {c.replace("ind_media_", ""): round(100 * minimo[c], 1) for c in cols_ind if c not in cols_ind_ok})
ind_a = ctx.select(F.col("ano").alias("ano_ind"), "id_municipio", *cols_ind_ok)

# 3.3 IDEB do município (rede pública): último ano anterior à prova
cols_ideb = ["taxa_aprovacao", "indicador_rendimento", "nota_saeb_matematica",
             "nota_saeb_lingua_portuguesa", "nota_saeb_media_padronizada", "ideb"]
ideb_a = ideb.select(F.col("ano").alias("ano_ideb"), "id_municipio",
                     *[F.col(c).cast("double").alias(f"ideb_mun_{c}") for c in cols_ideb])

# 3.4 Censo 2022 do município (só colunas numéricas)
c22 = spark.table("workspace.silver.municipio_censo2022")
tipos_num = ("int", "bigint", "double", "float", "smallint", "tinyint") 
cols_c22 = [n for n, t in c22.dtypes if n != "id_municipio" and (t in tipos_num or t.startswith("decimal"))]
c22_a = c22.select("id_municipio", *[F.col(c).cast("double").alias(f"c22_{c}") for c in cols_c22])
print("Colunas do Censo 2022:", len(cols_c22))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Montagem da tabela

# COMMAND ----------

ds = (base.join(F.broadcast(mapa), "ano", "left")
          .join(ctx_a, ["ano_ctx", "id_municipio"], "left")
          .join(ind_a, ["ano_ind", "id_municipio"], "left")
          .join(ideb_a, ["ano_ideb", "id_municipio"], "left")
          .join(c22_a, "id_municipio", "left")
          .drop("ano_ctx", "ano_ind", "ano_ideb"))

(ds.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(STAGING))
print("Gravada na área de preparação:", STAGING)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Conferência e promoção
# MAGIC Se uma verificação obrigatória falhar, **a Gold não é alterada**.

# COMMAND ----------

st = spark.table(STAGING)
resultados = []

def registrar(nome, valor, limite, obrigatoria=True, maior_melhor=True):
    ok = (valor >= limite) if maior_melhor else (valor <= limite)
    resultados.append((nome, float(valor), float(limite), obrigatoria, bool(ok)))

n_final = st.count()
registrar("linhas finais - linhas da base (junções não podem multiplicar)", abs(n_final - n_base), 0, maior_melhor=False)
registrar("alvo vazio ou fora de 0/1 (linhas)", st.filter(F.col("alfabetizado").isNull()).count(), 0, maior_melhor=False)
taxa = st.agg(F.avg("alfabetizado")).first()[0]
registrar("taxa de alfabetizados (%) acima de 5", 100 * taxa, 5)
registrar("taxa de alfabetizados (%) abaixo de 95", 100 * taxa, 95, maior_melhor=False)
registrar("peso_aluno preenchido e positivo (%)",
          100 * st.agg(F.avg(F.when(F.col("peso_aluno") > 0, 1.0).otherwise(0.0))).first()[0], 99)
registrar("aluno encontra população do município (%)",
          100 * st.agg(F.avg(F.col("populacao").isNotNull().cast("double"))).first()[0], 99.5)
registrar("aluno encontra escolas do município no Censo Escolar (%)",
          100 * st.agg(F.avg(F.col("n_escolas_publicas").isNotNull().cast("double"))).first()[0], 97)
registrar("aluno encontra IDEB do município (%)",
          100 * st.agg(F.avg(F.col("ideb_mun_ideb").isNotNull().cast("double"))).first()[0], 90, obrigatoria=False)
registrar("aluno encontra Censo 2022 do município (%)",
          100 * st.agg(F.avg(F.col("c22_" + cols_c22[0]).isNotNull().cast("double"))).first()[0], 99, obrigatoria=False)
proibidas = [c for c in st.columns if c in ("proficiencia", "preenchimento_caderno")]
registrar("colunas proibidas presentes (proficiencia, preenchimento_caderno)", len(proibidas), 0, maior_melhor=False)
dup = n_final - st.select("ano", "id_aluno").distinct().count()
registrar("pares (ano, id_aluno) repetidos", dup, 0, obrigatoria=False, maior_melhor=False)

df_res = spark.createDataFrame(resultados, "verificacao string, valor double, limite double, obrigatoria boolean, ok boolean")
display(df_res)
(df_res.withColumn("executado_em", F.lit(datetime.now(timezone.utc).replace(tzinfo=None)).cast("timestamp"))
       .write.mode("append").option("mergeSchema", "true").saveAsTable("workspace.monitoring.fase3_dq_gold"))

falhas = [r for r in resultados if r[3] and not r[4]]
if falhas:
    raise Exception("Verificação obrigatória reprovada; a Gold NÃO foi alterada: "
                    + "; ".join(f"{r[0]} (valor {r[1]}, limite {r[2]})" for r in falhas))
print("Todas as verificações obrigatórias passaram. Promovendo para a Gold.")

# COMMAND ----------

spark.sql(f"CREATE OR REPLACE TABLE {FINAL} AS SELECT * FROM {STAGING}")
print("Publicada:", FINAL)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Resumo para conferir a olho

# COMMAND ----------

final = spark.table(FINAL)
print("Linhas:", final.count(), "| Colunas:", len(final.columns))
display(final.groupBy("ano").agg(
    F.count("*").alias("alunos"),
    F.round(100 * F.avg("alfabetizado"), 2).alias("pct_alfabetizados_sem_peso"),
    F.round(100 * F.sum(F.col("alfabetizado") * F.col("peso_aluno")) / F.sum("peso_aluno"), 2).alias("pct_alfabetizados_com_peso"),
).orderBy("ano"))
