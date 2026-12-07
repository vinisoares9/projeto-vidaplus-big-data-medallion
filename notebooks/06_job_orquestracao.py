# Databricks notebook source
# MAGIC %md
# MAGIC # VidaPlus · Pipeline de Dados de Saúde
# MAGIC ## Aula 6: Orquestração do Pipeline e Execução do Job Automatizado
# MAGIC
# MAGIC **Objetivos:**
# MAGIC 1. Orquestrar as etapas do pipeline em um grafo de dependências sequencial (DAG).
# MAGIC 2. **Implementar a Barreira de Qualidade (Quality Gate - Slide 66 e 73)**:
# MAGIC    - Avaliar a taxa de rejeição da quarentena.
# MAGIC    - Se a taxa for superior ao limite do contrato de dados (2%), o pipeline **falha de propósito** (`raise Exception`), interrompendo o fluxo antes de poluir a camada Gold e o Agente Genie com dados corrompidos.
# MAGIC 3. Atualizar a camada de Features Preditivas e disparar a geração de alertas antecipados.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Tarefa 1: Validação da Ingestão Bronze
# MAGIC

# COMMAND ----------

print(">>> [TAREFA 1] Verificando integridade da camada Bronze...")

tabelas_esperadas = [
    "vidaplus.bronze.atendimentos", 
    "vidaplus.bronze.notificacoes", 
    "vidaplus.bronze.clima", 
    "vidaplus.bronze.ibge",
    "vidaplus.bronze.recursos_leitos"
]

for tab in tabelas_esperadas:
    qtd = spark.table(tab).count()
    print(f"  • {tab}: {qtd:,} linhas encontradas.")
    assert qtd > 0, f"Falha na Tarefa 1: Tabela {tab} está vazia!"

print(">>> [TAREFA 1] Concluída com sucesso.\n")


# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Tarefa 2: Quality Gate e Barreira de Falha Preventiva (Slide 66)
# MAGIC

# COMMAND ----------

print(">>> [TAREFA 2] Executando Quality Gate sobre a Quarentena...")

total_bronze = spark.table("vidaplus.bronze.atendimentos").count()
total_quarentena = spark.table("vidaplus.silver.quarentena_atendimentos").count()
taxa_rejeicao = total_quarentena / total_bronze

LIMITE_CONTRATO_DADOS = 0.02 # 2% de tolerância máxima

print(f"  • Total Atendimentos Ingeridos: {total_bronze:,}")
print(f"  • Registros na Quarentena: {total_quarentena:,}")
print(f"  • Taxa de Rejeição Medida: {taxa_rejeicao*100:.4f}%")
print(f"  • Limite Máximo Contratual: {LIMITE_CONTRATO_DADOS*100:.1f}%\n")

if taxa_rejeicao > LIMITE_CONTRATO_DADOS:
    mensagem_erro = (
        f"🚨 [INTERRUPÇÃO DE SEGURANÇA]: A taxa de rejeição ({taxa_rejeicao*100:.2f}%) "
        f"ultrapassou o limite do contrato ({LIMITE_CONTRATO_DADOS*100:.1f}%). "
        "O pipeline falhou de propósito para impedir que dados defeituosos contaminem a Camada Gold e a IA."
    )
    raise Exception(mensagem_erro)
else:
    print(">>> [TAREFA 2] Quality Gate aprovado com sucesso! Dados confiáveis para a Camada Gold.\n")


# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Tarefa 3: Recálculo das Tabelas Gold e Features de Clima
# MAGIC

# COMMAND ----------

print(">>> [TAREFA 3] Atualizando Camada Gold e Features com defasagem de 6 semanas...")

# Re-executar o cálculo das features preditivas
spark.sql("""
CREATE OR REPLACE TABLE vidaplus.gold.features_predicao_dengue AS
SELECT 
  cod_municipio_ibge,
  municipio,
  uf,
  ano_epidemiologico,
  semana_epidemiologica,
  tempo_seq,
  casos_dengue,
  chuva_total_semana_mm,
  temp_media_semana_c,
  ROUND(SUM(chuva_total_semana_mm) OVER (
    PARTITION BY cod_municipio_ibge 
    ORDER BY tempo_seq 
    ROWS BETWEEN 3 PRECEDING AND CURRENT ROW
  ), 2) AS chuva_acum_lag0,
  ROUND(SUM(chuva_total_semana_mm) OVER (
    PARTITION BY cod_municipio_ibge 
    ORDER BY tempo_seq 
    ROWS BETWEEN 9 PRECEDING AND 6 PRECEDING
  ), 2) AS chuva_acum_lag6
FROM vidaplus.gold.serie_semanal;
""")

total_features = spark.table("vidaplus.gold.features_predicao_dengue").count()
print(f"  • vidaplus.gold.features_predicao_dengue atualizada: {total_features:,} registros.\n")
print(">>> [TAREFA 3] Concluída com sucesso.\n")


# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Tarefa 4: Geração de Alertas de Epidemia para os Gestores
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Monitor de risco com antecedência de 6 semanas
# MAGIC SELECT 
# MAGIC   municipio,
# MAGIC   ano_epidemiologico,
# MAGIC   semana_epidemiologica,
# MAGIC   casos_dengue,
# MAGIC   chuva_acum_lag6,
# MAGIC   CASE 
# MAGIC     WHEN chuva_acum_lag6 > 250 THEN 'ALERTA VERMELHO: Risco Iminente de Colapso de Leitos em 40 dias'
# MAGIC     WHEN chuva_acum_lag6 > 150 THEN 'ALERTA AMARELO: Reforçar Estoque de Soro e Dipirona'
# MAGIC     ELSE 'MONITORAMENTO DE ROTINA'
# MAGIC   END AS alerta_vigilancia
# MAGIC FROM vidaplus.gold.features_predicao_dengue
# MAGIC WHERE ano_epidemiologico = 2024 AND semana_epidemiologica = 1
# MAGIC ORDER BY chuva_acum_lag6 DESC;
# MAGIC