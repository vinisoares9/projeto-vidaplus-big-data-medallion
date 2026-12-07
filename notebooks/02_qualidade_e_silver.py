# Databricks notebook source
# MAGIC %md
# MAGIC # VidaPlus · Pipeline de Dados de Saúde
# MAGIC ## Aula 3: Qualidade de Dados e Camada Silver com Quarentena
# MAGIC
# MAGIC **Objetivos:**
# MAGIC 1. Tratar e tipar os dados brutos com segurança (Prepare).
# MAGIC 2. **Resolver as 2 Armadilhas do Dataset (Slide 36)**:
# MAGIC    - Inserir a linha sentinela `'EXTERNA'` na `dim_unidades` (evita a perda silenciosa de ~40% das notificações).
# MAGIC    - Manter notificações com classificação *"Descartado"* usando flag `caso_descartado = 1` (não excluir!).
# MAGIC 3. Aplicar as **9 regras de consistência clínica, de faixa e integridade** sobre atendimentos.
# MAGIC 4. Implementar o operador de Quarentena:
# MAGIC    - Saída 1: `vidaplus.silver.atendimentos` (dados confiáveis para negócio).
# MAGIC    - Saída 2: `vidaplus.silver.quarentena_atendimentos` (dados defeituosos + motivo do descarte).
# MAGIC 5. Medir taxas de rejeição e auditar a conservação: `COUNT(bronze) = COUNT(silver) + COUNT(quarentena)`.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Tratamento das Dimensões e Resolução da Armadilha da Unidade Externa
# MAGIC

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

# Carregar dim_unidades do bronze
df_unidades_raw = spark.table("vidaplus.bronze.dim_unidades")

# ARMADILHA 2 (Slide 36): Criar linha sentinela EXTERNA na dimensão de unidades
# Permite fazer JOIN sem perder 39,86% das fichas de notificação emitidas fora da rede VidaPlus
schema_unidade = df_unidades_raw.select(
    "id_unidade", "nome_unidade", "cod_municipio_ibge", "porte", 
    "perfil_assistencial", "leitos_clinicos_cadastrados", "leitos_uti_cadastrados", 
    "municipio", "uf", "regional_saude"
).schema

linha_externa = spark.createDataFrame([
    ("EXTERNA", "Unidade Notificante de Fora da Rede", 0, "Externo", "Vigilancia Externa", 0, 0, "Outros", "BR", "Nacional")
], schema_unidade)

df_unidades_silver = df_unidades_raw.select(schema_unidade.fieldNames()).unionByName(linha_externa)
df_unidades_silver.write.format("delta").mode("overwrite").saveAsTable("vidaplus.silver.dim_unidades")

print("vidaplus.silver.dim_unidades salva com sentinela EXTERNA adicionada.")

# Demais dimensões para a camada silver
spark.table("vidaplus.bronze.dim_bairros").write.format("delta").mode("overwrite").saveAsTable("vidaplus.silver.dim_bairros")
spark.table("vidaplus.bronze.dim_municipios").write.format("delta").mode("overwrite").saveAsTable("vidaplus.silver.dim_municipios")
spark.table("vidaplus.bronze.dim_cid10").write.format("delta").mode("overwrite").saveAsTable("vidaplus.silver.dim_cid10")
spark.table("vidaplus.bronze.dim_insumos").write.format("delta").mode("overwrite").saveAsTable("vidaplus.silver.dim_insumos")


# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Tratamento de Notificações (SINAN / SIVEP) e Armadilha do "Descartado"
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ARMADILHA 1 (Slide 36): Notificações descartadas não se apagam!
# MAGIC -- Marcamos com a flag caso_descartado, preservando o denominador da taxa de descarte da vigilância
# MAGIC CREATE OR REPLACE TABLE vidaplus.silver.notificacoes AS
# MAGIC SELECT 
# MAGIC   id_notificacao,
# MAGIC   sistema_origem,
# MAGIC   agravo,
# MAGIC   cid10,
# MAGIC   CAST(data_inicio_sintomas AS DATE) AS data_inicio_sintomas,
# MAGIC   CAST(data_notificacao AS DATE) AS data_notificacao,
# MAGIC   CAST(ano_epidemiologico AS INT) AS ano_epidemiologico,
# MAGIC   CAST(semana_epidemiologica AS INT) AS semana_epidemiologica,
# MAGIC   CAST(cod_municipio_ibge AS INT) AS cod_municipio_ibge,
# MAGIC   municipio,
# MAGIC   uf,
# MAGIC   id_bairro_residencia,
# MAGIC   id_unidade_notificante,
# MAGIC   sexo,
# MAGIC   CAST(idade AS INT) AS idade,
# MAGIC   faixa_etaria,
# MAGIC   classificacao_final,
# MAGIC   -- Flags analíticas
# MAGIC       CASE WHEN classificacao_final = 'Descartado' THEN 1 ELSE 0 END AS caso_descartado,
# MAGIC   CASE WHEN classificacao_final NOT IN ('Descartado', 'Inconclusivo') THEN 1 ELSE 0 END AS caso_confirmado,
# MAGIC   criterio_confirmacao,
# MAGIC   hospitalizacao,
# MAGIC   evolucao,
# MAGIC   CAST(data_encerramento AS DATE) AS data_encerramento,
# MAGIC   _arquivo_origem,
# MAGIC   _ts_ingestao
# MAGIC FROM vidaplus.bronze.notificacoes;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Aplicação das 9 Regras de Qualidade sobre Atendimentos
# MAGIC

# COMMAND ----------

from pyspark.sql.window import Window

df_atd = spark.table("vidaplus.bronze.atendimentos")

# Lista de IDs válidos para validação de chaves estrangeiras
valid_unidades = [row.id_unidade for row in spark.table("vidaplus.silver.dim_unidades").select("id_unidade").collect()]
valid_bairros = [row.id_bairro for row in spark.table("vidaplus.silver.dim_bairros").select("id_bairro").collect()]

# Window para checagem de unicidade do id_atendimento
window_id = Window.partitionBy("id_atendimento")

# Tipagem e avaliação das 9 regras
df_avaliado = df_atd \
    .withColumn("data_admissao_dt", F.to_date(F.col("data_admissao"))) \
    .withColumn("data_desfecho_dt", F.to_date(F.col("data_desfecho"))) \
    .withColumn("idade_num", F.col("idade").cast("int")) \
    .withColumn("custo_num", F.col("custo_estimado_brl").cast("double")) \
    .withColumn("dias_internacao_num", F.col("dias_internacao").cast("int")) \
    .withColumn("dias_uti_num", F.col("dias_uti").cast("int")) \
    .withColumn("uti_num", F.col("uti").cast("int")) \
    .withColumn("internacao_num", F.col("internacao").cast("int")) \
    .withColumn("contagem_id", F.count("id_atendimento").over(window_id)) \
    .withColumn("motivo_rejeicao", F.concat_ws("; ",
        F.when(F.col("dias_uti_num") > F.col("dias_internacao_num"), F.lit("R1: dias_uti > dias_internacao")).otherwise(F.lit(None)),
        F.when((F.col("uti_num") == 1) & (F.col("internacao_num") != 1), F.lit("R2: uti=1 sem internacao=1")).otherwise(F.lit(None)),
        F.when(F.col("data_desfecho_dt") < F.col("data_admissao_dt"), F.lit("R3: desfecho antes de admissao")).otherwise(F.lit(None)),
        F.when((F.col("idade_num") < 0) | (F.col("idade_num") > 120) | F.col("idade_num").isNull(), F.lit("R4: idade fora da faixa 0-120")).otherwise(F.lit(None)),
        F.when((F.col("custo_num") <= 0) | F.col("custo_num").isNull(), F.lit("R5: custo <= 0 ou nulo")).otherwise(F.lit(None)),
        F.when(~F.col("id_unidade").isin(valid_unidades), F.lit("R6: id_unidade inexistente")).otherwise(F.lit(None)),
        F.when(~F.col("id_bairro_residencia").isin(valid_bairros), F.lit("R7: id_bairro inexistente")).otherwise(F.lit(None)),
        F.when(F.col("contagem_id") > 1, F.lit("R8: id_atendimento duplicado")).otherwise(F.lit(None)),
        F.when(F.col("data_admissao_dt").isNull() | F.col("data_desfecho_dt").isNull(), F.lit("R9: data invalida")).otherwise(F.lit(None))
    )) \
    .withColumn("aprovado_qualidade", F.when(F.col("motivo_rejeicao") == "", F.lit(True)).otherwise(F.lit(False)))

# Separar em Silver e Quarentena (Slide 35)
df_silver_atendimentos = df_avaliado.filter(F.col("aprovado_qualidade") == True).drop("contagem_id", "motivo_rejeicao", "aprovado_qualidade")
df_quarentena_atendimentos = df_avaliado.filter(F.col("aprovado_qualidade") == False).drop("contagem_id", "aprovado_qualidade")

# Persistir tabelas Delta
df_silver_atendimentos.write.format("delta").mode("overwrite").saveAsTable("vidaplus.silver.atendimentos")
df_quarentena_atendimentos.write.format("delta").mode("overwrite").saveAsTable("vidaplus.silver.quarentena_atendimentos")

print("Tabelas vidaplus.silver.atendimentos e quarentena_atendimentos persistidas com sucesso.")


# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Conformação das Tabelas de Apoio na Camada Silver
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Clima limpo e tipado
# MAGIC CREATE OR REPLACE TABLE vidaplus.silver.clima AS
# MAGIC SELECT 
# MAGIC   CAST(data AS DATE) AS data,
# MAGIC   CAST(cod_municipio_ibge AS INT) AS cod_municipio_ibge,
# MAGIC   municipio,
# MAGIC   uf,
# MAGIC   CAST(temp_media_c AS DOUBLE) AS temp_media_c,
# MAGIC   CAST(temp_max_c AS DOUBLE) AS temp_max_c,
# MAGIC   CAST(temp_min_c AS DOUBLE) AS temp_min_c,
# MAGIC   CAST(umidade_relativa_media_pct AS DOUBLE) AS umidade_relativa_media_pct,
# MAGIC   CAST(precipitacao_mm AS DOUBLE) AS precipitacao_mm,
# MAGIC   CAST(dias_consecutivos_sem_chuva AS INT) AS dias_consecutivos_sem_chuva,
# MAGIC   CAST(ano_epidemiologico AS INT) AS ano_epidemiologico,
# MAGIC   CAST(semana_epidemiologica AS INT) AS semana_epidemiologica
# MAGIC FROM vidaplus.bronze.clima;
# MAGIC
# MAGIC -- IBGE limpo e tipado
# MAGIC CREATE OR REPLACE TABLE vidaplus.silver.ibge AS
# MAGIC SELECT 
# MAGIC   CAST(cod_municipio_ibge AS INT) AS cod_municipio_ibge,
# MAGIC   municipio,
# MAGIC   uf,
# MAGIC   id_bairro,
# MAGIC   nome_bairro,
# MAGIC   CAST(ano AS INT) AS ano,
# MAGIC   CAST(populacao_estimada AS BIGINT) AS populacao_estimada,
# MAGIC   CAST(renda_domiciliar_media_brl AS DOUBLE) AS renda_domiciliar_media_brl,
# MAGIC   CAST(pct_domicilios_agua_encanada AS DOUBLE) AS pct_domicilios_agua_encanada,
# MAGIC   CAST(pct_domicilios_esgoto_sanitario AS DOUBLE) AS pct_domicilios_esgoto_sanitario,
# MAGIC   CAST(indice_vulnerabilidade_social AS DOUBLE) AS indice_vulnerabilidade_social
# MAGIC FROM vidaplus.bronze.ibge;
# MAGIC
# MAGIC -- Recursos Leitos limpo e tipado
# MAGIC CREATE OR REPLACE TABLE vidaplus.silver.recursos_leitos AS
# MAGIC SELECT 
# MAGIC   CAST(data AS DATE) AS data,
# MAGIC   id_unidade,
# MAGIC   CAST(cod_municipio_ibge AS INT) AS cod_municipio_ibge,
# MAGIC   uf,
# MAGIC   CAST(leitos_clinicos_operacionais AS INT) AS leitos_clinicos_operacionais,
# MAGIC   CAST(leitos_clinicos_ocupados AS INT) AS leitos_clinicos_ocupados,
# MAGIC   CAST(taxa_ocupacao_clinica AS DOUBLE) AS taxa_ocupacao_clinica,
# MAGIC   CAST(leitos_uti_operacionais AS INT) AS leitos_uti_operacionais,
# MAGIC   CAST(leitos_uti_ocupados AS INT) AS leitos_uti_ocupados,
# MAGIC   CAST(taxa_ocupacao_uti AS DOUBLE) AS taxa_ocupacao_uti,
# MAGIC   CAST(pacientes_aguardando_leito AS INT) AS pacientes_aguardando_leito,
# MAGIC   CAST(tempo_medio_espera_leito_horas AS DOUBLE) AS tempo_medio_espera_leito_horas,
# MAGIC   CAST(ano_epidemiologico AS INT) AS ano_epidemiologico,
# MAGIC   CAST(semana_epidemiologica AS INT) AS semana_epidemiologica
# MAGIC FROM vidaplus.bronze.recursos_leitos;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5. Medição de Qualidade e Equação de Conservação (Slide 37 e 38)
# MAGIC **Critério:** `COUNT(bronze) = COUNT(silver) + COUNT(quarentena)`.
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC   (SELECT COUNT(*) FROM vidaplus.bronze.atendimentos) AS total_bronze,
# MAGIC   (SELECT COUNT(*) FROM vidaplus.silver.atendimentos) AS total_silver,
# MAGIC   (SELECT COUNT(*) FROM vidaplus.silver.quarentena_atendimentos) AS total_quarentena,
# MAGIC   ROUND(((SELECT COUNT(*) FROM vidaplus.silver.quarentena_atendimentos) * 100.0) / 
# MAGIC         (SELECT COUNT(*) FROM vidaplus.bronze.atendimentos), 4) AS taxa_rejeicao_pct,
# MAGIC   CASE 
# MAGIC     WHEN (SELECT COUNT(*) FROM vidaplus.bronze.atendimentos) = 
# MAGIC          ((SELECT COUNT(*) FROM vidaplus.silver.atendimentos) + (SELECT COUNT(*) FROM vidaplus.silver.quarentena_atendimentos))
# MAGIC     THEN '✓ CONSERVAÇÃO PERFEITA: Nenhuma linha perdida'
# MAGIC     ELSE '✗ ERRO DE CONSERVAÇÃO'
# MAGIC   END AS status_auditoria;
# MAGIC