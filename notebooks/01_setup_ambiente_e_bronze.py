# Databricks notebook source
# MAGIC %md
# MAGIC # VidaPlus · Pipeline de Dados de Saúde
# MAGIC ## Aula 1 & 2: Setup do Ambiente e Camada Bronze com Procedência (ELT)
# MAGIC
# MAGIC **Objetivos:**
# MAGIC 1. Criar a estrutura hierárquica do Unity Catalog (`vidaplus.raw`, `vidaplus.bronze`, `vidaplus.silver`, `vidaplus.gold`).
# MAGIC 2. Criar o volume de pouso (Landing Zone) `/Volumes/vidaplus/raw/landing/`.
# MAGIC 3. Conceituar e registrar o grão dos dados de atendimento.
# MAGIC 4. Realizar a ingestão dos arquivos CSV brutos para tabelas Delta na camada **Bronze**.
# MAGIC 5. Adicionar em todas as tabelas bronze as **três colunas mandatórias de procedência**:
# MAGIC    - `_arquivo_origem`: nome do arquivo fonte (garante rastreabilidade).
# MAGIC    - `_ts_ingestao`: data/hora exata do processamento.
# MAGIC    - `_hash_linha`: assinatura digital do registro para detecção de duplicatas.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Criação do Catálogo e Schemas (Unity Catalog)
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 1. Criar o catálogo vidaplus
# MAGIC CREATE CATALOG IF NOT EXISTS vidaplus;
# MAGIC USE CATALOG vidaplus;
# MAGIC
# MAGIC -- 2. Criar os 4 schemas das camadas do medalhão
# MAGIC CREATE SCHEMA IF NOT EXISTS vidaplus.raw
# MAGIC COMMENT 'Zona de pouso de arquivos brutos (Volumes)';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS vidaplus.bronze
# MAGIC COMMENT 'Dados brutos em formato Delta, fiéis à origem, com colunas de procedência';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS vidaplus.silver
# MAGIC COMMENT 'Dados limpos, tipados, validados e conformados com quarentena';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS vidaplus.gold
# MAGIC COMMENT 'Tabelas agregadas e preparadas para decisão, modelos e consultas de negócio';
# MAGIC
# MAGIC -- 3. Criar o Volume para recepção dos arquivos CSV
# MAGIC CREATE VOLUME IF NOT EXISTS vidaplus.raw.landing
# MAGIC COMMENT 'Volume de armazenamento para arquivos brutos organizados por fonte';
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Definição do Grão dos Dados
# MAGIC
# MAGIC > **Conceito de Grão (Slide 11):**  
# MAGIC > *"Uma linha da tabela de atendimentos representa o quê?"*  
# MAGIC > **Resposta:** Uma linha representa um **episódio único de atendimento assistencial prestado a um paciente** (seja consulta de pronto-socorro, internação em leito clínico ou permanência em UTI) em uma determinada data e unidade hospitalar da rede VidaPlus.  
# MAGIC > *Identificador natural:* `id_atendimento`.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Ingestão Automatizada das Dimensões e Fatos para a Camada Bronze
# MAGIC

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.functions import current_timestamp, md5, concat_ws

# Caminho base do volume de dados
BASE_VOLUME_PATH = "/Volumes/vidaplus/raw/landing"

def adicionar_procedencia(df):
    """
    Adiciona as 3 colunas de procedência e auditoria conforme Slide 26
    """
    colunas_conteudo = [c for c in df.columns if not c.startswith("_")]
    return df \
        .withColumn("_arquivo_origem", F.col("_metadata.file_name")) \
        .withColumn("_ts_ingestao", current_timestamp()) \
        .withColumn("_hash_linha", md5(concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in colunas_conteudo])))

# COMMAND ----------

# MAGIC %md
# MAGIC #### 3.1. Tabelas de Dimensões
# MAGIC

# COMMAND ----------

# 1. Dimensão Unidades
df_unidades = spark.read.option("header", True).option("inferSchema", True).csv(f"{BASE_VOLUME_PATH}/dim/dim_unidades.csv")
df_unidades_bronze = adicionar_procedencia(df_unidades)
df_unidades_bronze.write.format("delta").mode("overwrite").saveAsTable("vidaplus.bronze.dim_unidades")
print(f"vidaplus.bronze.dim_unidades gravada: {df_unidades_bronze.count()} linhas.")

# 2. Dimensão Bairros
df_bairros = spark.read.option("header", True).option("inferSchema", True).csv(f"{BASE_VOLUME_PATH}/dim/dim_bairros.csv")
df_bairros_bronze = adicionar_procedencia(df_bairros)
df_bairros_bronze.write.format("delta").mode("overwrite").saveAsTable("vidaplus.bronze.dim_bairros")
print(f"vidaplus.bronze.dim_bairros gravada: {df_bairros_bronze.count()} linhas.")

# 3. Dimensão Municípios
df_municipios = spark.read.option("header", True).option("inferSchema", True).csv(f"{BASE_VOLUME_PATH}/dim/dim_municipios.csv")
df_municipios_bronze = adicionar_procedencia(df_municipios)
df_municipios_bronze.write.format("delta").mode("overwrite").saveAsTable("vidaplus.bronze.dim_municipios")
print(f"vidaplus.bronze.dim_municipios gravada: {df_municipios_bronze.count()} linhas.")

# 4. Dimensão CID-10
df_cid = spark.read.option("header", True).option("inferSchema", True).csv(f"{BASE_VOLUME_PATH}/dim/dim_cid10.csv")
df_cid_bronze = adicionar_procedencia(df_cid)
df_cid_bronze.write.format("delta").mode("overwrite").saveAsTable("vidaplus.bronze.dim_cid10")
print(f"vidaplus.bronze.dim_cid10 gravada: {df_cid_bronze.count()} linhas.")

# 5. Dimensão Insumos
df_insumos = spark.read.option("header", True).option("inferSchema", True).csv(f"{BASE_VOLUME_PATH}/dim/dim_insumos.csv")
df_insumos_bronze = adicionar_procedencia(df_insumos)
df_insumos_bronze.write.format("delta").mode("overwrite").saveAsTable("vidaplus.bronze.dim_insumos")
print(f"vidaplus.bronze.dim_insumos gravada: {df_insumos_bronze.count()} linhas.")


# COMMAND ----------

# MAGIC %md
# MAGIC #### 3.2. F3: Clima Diário (Conferência de 21.912 linhas)
# MAGIC

# COMMAND ----------

df_clima = spark.read.option("header", True).option("inferSchema", True).csv(f"{BASE_VOLUME_PATH}/f3_clima/*.csv")
df_clima_bronze = adicionar_procedencia(df_clima)
df_clima_bronze.write.format("delta").mode("overwrite").saveAsTable("vidaplus.bronze.clima")

total_clima = df_clima_bronze.count()
print(f"vidaplus.bronze.clima gravada: {total_clima} linhas. (Esperado: 21.912)")
assert total_clima == 21912, f"Alerta: contagem de clima ({total_clima}) difere do esperado (21912)."


# COMMAND ----------

# MAGIC %md
# MAGIC #### 3.3. F5: IBGE Socioeconômico dos Bairros
# MAGIC

# COMMAND ----------

df_ibge = spark.read.option("header", True).option("inferSchema", True).csv(f"{BASE_VOLUME_PATH}/f5_ibge/*.csv")
df_ibge_bronze = adicionar_procedencia(df_ibge)
df_ibge_bronze.write.format("delta").mode("overwrite").saveAsTable("vidaplus.bronze.ibge")
print(f"vidaplus.bronze.ibge gravada: {df_ibge_bronze.count()} linhas.")


# COMMAND ----------

# MAGIC %md
# MAGIC #### 3.4. F4: Recursos Hospitalares (Leitos, Equipes e Estoque de Insumos)
# MAGIC

# COMMAND ----------

# F4A: Leitos e Equipes
df_leitos = spark.read.option("header", True).option("inferSchema", True).csv(f"{BASE_VOLUME_PATH}/f4a_recursos/*.csv")
df_leitos_bronze = adicionar_procedencia(df_leitos)
df_leitos_bronze.write.format("delta").mode("overwrite").saveAsTable("vidaplus.bronze.recursos_leitos")
print(f"vidaplus.bronze.recursos_leitos gravada: {df_leitos_bronze.count()} linhas.")

# F4B: Estoque de Insumos
df_estoque = spark.read.option("header", True).option("inferSchema", True).csv(f"{BASE_VOLUME_PATH}/f4b_estoque/*.csv")
df_estoque_bronze = adicionar_procedencia(df_estoque)
df_estoque_bronze.write.format("delta").mode("overwrite").saveAsTable("vidaplus.bronze.recursos_estoque")
print(f"vidaplus.bronze.recursos_estoque gravada: {df_estoque_bronze.count()} linhas.")


# COMMAND ----------

# MAGIC %md
# MAGIC #### 3.5. F2: Notificações Epidemiológicas (SINAN / SIVEP-Gripe)
# MAGIC

# COMMAND ----------

df_notif = spark.read.option("header", True).option("inferSchema", True).csv(f"{BASE_VOLUME_PATH}/f2_sinan/*.csv")
df_notif_bronze = adicionar_procedencia(df_notif)
df_notif_bronze.write.format("delta").mode("overwrite").saveAsTable("vidaplus.bronze.notificacoes")
print(f"vidaplus.bronze.notificacoes gravada: {df_notif_bronze.count()} linhas. (Esperado: 220.745)")


# COMMAND ----------

# MAGIC %md
# MAGIC #### 3.6. F1: Atendimentos Hospitalares (5 Anos Consolidados em Operador Único)
# MAGIC Conforme Slide 22, ao apontar o leitor para a **pasta** `f1_atendimentos/`, todos os 5 CSVs anuais são lidos e concatenados diretamente, economizando operadores e deixando o pipeline preparado para 2026.
# MAGIC

# COMMAND ----------

df_atendimentos = spark.read.option("header", True).option("inferSchema", True).csv(f"{BASE_VOLUME_PATH}/f1_atendimentos/*.csv")
df_atendimentos_bronze = adicionar_procedencia(df_atendimentos)
df_atendimentos_bronze.write.format("delta").mode("overwrite").saveAsTable("vidaplus.bronze.atendimentos")

total_atendimentos = df_atendimentos_bronze.count()
print(f"vidaplus.bronze.atendimentos gravada com sucesso: {total_atendimentos} linhas. (Esperado: ~1.509.481)")


# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Validação e Auditoria da Camada Bronze
# MAGIC Conferência das tabelas criadas no catálogo `vidaplus.bronze` e amostra das colunas de procedência.
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN vidaplus.bronze;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC   id_atendimento, 
# MAGIC   id_paciente_pseudo, 
# MAGIC   data_admissao, 
# MAGIC   _arquivo_origem, 
# MAGIC   _ts_ingestao, 
# MAGIC   _hash_linha
# MAGIC FROM vidaplus.bronze.atendimentos
# MAGIC LIMIT 5;
# MAGIC