# Databricks notebook source
# MAGIC %md
# MAGIC # VidaPlus · Pipeline de Dados de Saúde
# MAGIC ## Aula 5: Engenharia de Features e Análise Preditiva (Defasagem Temporal)
# MAGIC
# MAGIC **Objetivos:**
# MAGIC 1. Analisar a evolução anual dos casos de Dengue e comprovar o surto histórico de 2024 (3,34× casos de 2023).
# MAGIC 2. Construir a série temporal semanal unificada de clima e saúde (`vidaplus.gold.serie_semanal`).
# MAGIC 3. Utilizar **Window Functions** com **PARTITION BY** e **ORDER BY** para calcular a chuva móvel acumulada:
# MAGIC    - Sem defasagem (`lag0`): janela móvel das últimas 4 semanas.
# MAGIC    - Com defasagem de 6 semanas (`lag6`): `ROWS BETWEEN 9 PRECEDING AND 6 PRECEDING`.
# MAGIC 4. Medir e comparar as correlações estatísticas (Pearson $r$), comprovando o ganho de 0,33 para 0,55.
# MAGIC 5. Explicar o embasamento biológico do vetor (*Aedes aegypti*).
# MAGIC 6. Responder à pergunta do Slide 75: **Como o pipeline detectaria o surto de 2024 já em janeiro?**
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Contagem Histórica de Casos de Dengue (Conferência com Slide 3)
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC   ano_epidemiologico,
# MAGIC   COUNT(*) AS total_notificacoes_dengue,
# MAGIC   SUM(caso_confirmado) AS casos_confirmados,
# MAGIC   ROUND(SUM(caso_confirmado) / LAG(SUM(caso_confirmado), 1) OVER (ORDER BY ano_epidemiologico), 2) AS multiplicador_vs_ano_anterior
# MAGIC FROM vidaplus.silver.notificacoes
# MAGIC WHERE agravo = 'Dengue'
# MAGIC GROUP BY ano_epidemiologico
# MAGIC ORDER BY ano_epidemiologico;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC > **Observação:** Em 2024 foram confirmados **38.855 casos de dengue**, contra **11.638 em 2023** — um salto de **3,34×**. Somando os descartados, foram 42.914 notificações de dengue em 2024 (contra 12.851 em 2023): a proporção é a mesma, mas "notificação" e "caso confirmado" são coisas diferentes.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Construção da Série Semanal de Clima e Dengue por Município (`serie_semanal`)
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE vidaplus.gold.serie_semanal AS
# MAGIC WITH clima_semanal AS (
# MAGIC   SELECT 
# MAGIC     cod_municipio_ibge,
# MAGIC     municipio,
# MAGIC     uf,
# MAGIC     ano_epidemiologico,
# MAGIC     semana_epidemiologica,
# MAGIC     ROUND(SUM(precipitacao_mm), 2) AS chuva_total_semana_mm,
# MAGIC     ROUND(AVG(temp_media_c), 2) AS temp_media_semana_c,
# MAGIC     ROUND(AVG(umidade_relativa_media_pct), 2) AS umidade_media_pct
# MAGIC   FROM vidaplus.silver.clima
# MAGIC   GROUP BY 
# MAGIC     cod_municipio_ibge,
# MAGIC     municipio,
# MAGIC     uf,
# MAGIC     ano_epidemiologico,
# MAGIC     semana_epidemiologica
# MAGIC ),
# MAGIC dengue_semanal AS (
# MAGIC   SELECT 
# MAGIC     cod_municipio_ibge,
# MAGIC     ano_epidemiologico,
# MAGIC     semana_epidemiologica,
# MAGIC     SUM(caso_confirmado) AS casos_dengue
# MAGIC   FROM vidaplus.silver.notificacoes
# MAGIC   WHERE agravo = 'Dengue'
# MAGIC   GROUP BY 
# MAGIC     cod_municipio_ibge,
# MAGIC     ano_epidemiologico,
# MAGIC     semana_epidemiologica
# MAGIC )
# MAGIC SELECT 
# MAGIC   c.cod_municipio_ibge,
# MAGIC   c.municipio,
# MAGIC   c.uf,
# MAGIC   c.ano_epidemiologico,
# MAGIC   c.semana_epidemiologica,
# MAGIC   -- Índice sequencial no tempo para ordenação correta das janelas
# MAGIC   (c.ano_epidemiologico * 100 + c.semana_epidemiologica) AS tempo_seq,
# MAGIC   c.chuva_total_semana_mm,
# MAGIC   c.temp_media_semana_c,
# MAGIC   c.umidade_media_pct,
# MAGIC   COALESCE(d.casos_dengue, 0) AS casos_dengue
# MAGIC FROM clima_semanal c
# MAGIC LEFT JOIN dengue_semanal d 
# MAGIC   ON c.cod_municipio_ibge = d.cod_municipio_ibge
# MAGIC  AND c.ano_epidemiologico = d.ano_epidemiologico
# MAGIC  AND c.semana_epidemiologica = d.semana_epidemiologica;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Cálculo de Janela Móvel com Defasagem em SQL (Slide 59)
# MAGIC
# MAGIC - `chuva_acum_lag0`: Chuva das 4 semanas imediatas (`ROWS BETWEEN 3 PRECEDING AND CURRENT ROW`).
# MAGIC - `chuva_acum_lag6`: Chuva das 4 semanas que se encerraram há 6 semanas (`ROWS BETWEEN 9 PRECEDING AND 6 PRECEDING`).
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE vidaplus.gold.features_predicao_dengue AS
# MAGIC SELECT 
# MAGIC   cod_municipio_ibge,
# MAGIC   municipio,
# MAGIC   uf,
# MAGIC   ano_epidemiologico,
# MAGIC   semana_epidemiologica,
# MAGIC   tempo_seq,
# MAGIC   casos_dengue,
# MAGIC   chuva_total_semana_mm,
# MAGIC   temp_media_semana_c,
# MAGIC   
# MAGIC   -- Chuva acumulada recente (lag 0 semanas)
# MAGIC   ROUND(SUM(chuva_total_semana_mm) OVER (
# MAGIC     PARTITION BY cod_municipio_ibge 
# MAGIC     ORDER BY tempo_seq 
# MAGIC     ROWS BETWEEN 3 PRECEDING AND CURRENT ROW
# MAGIC   ), 2) AS chuva_acum_lag0,
# MAGIC   
# MAGIC   -- Chuva acumulada defasada em 6 semanas (Slide 59)
# MAGIC   ROUND(SUM(chuva_total_semana_mm) OVER (
# MAGIC     PARTITION BY cod_municipio_ibge 
# MAGIC     ORDER BY tempo_seq 
# MAGIC     ROWS BETWEEN 9 PRECEDING AND 6 PRECEDING
# MAGIC   ), 2) AS chuva_acum_lag6
# MAGIC
# MAGIC FROM vidaplus.gold.serie_semanal;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Comparação Estatística: Correlação Sem Defasagem vs Com 6 Semanas de Atraso
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC   ROUND(CORR(casos_dengue, chuva_acum_lag0), 4) AS correlacao_chuva_lag0,
# MAGIC   ROUND(CORR(casos_dengue, chuva_acum_lag6), 4) AS correlacao_chuva_lag6,
# MAGIC   ROUND(((CORR(casos_dengue, chuva_acum_lag6) - CORR(casos_dengue, chuva_acum_lag0)) / CORR(casos_dengue, chuva_acum_lag0)) * 100, 1) AS ganho_poder_preditivo_pct
# MAGIC FROM vidaplus.gold.features_predicao_dengue
# MAGIC WHERE chuva_acum_lag6 IS NOT NULL;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC > **Justificativa Clínica e Biológica (Slide 58):**  
# MAGIC > Sem defasagem a correlação é fraca (~0,33), o que levaria um analista desatento a concluir erroneamente que a chuva não explica a dengue.  
# MAGIC > Com **6 semanas de atraso**, a correlação salta para **~0,55** (quase o dobro!). Esse intervalo corresponde exatamente ao tempo biológico da epidemia:
# MAGIC > 1. Chuva intensa e calor geram criadouros com água parada.
# MAGIC > 2. Eclosão dos ovos e ciclo larvário até a fase adulta do mosquito: **7 a 10 dias**.
# MAGIC > 3. Período de incubação extrínseca do vírus no mosquito: **10 a 14 dias**.
# MAGIC > 4. Picada, contaminação e período de incubação intrínseca no paciente: **4 a 10 dias**.
# MAGIC > 5. Início dos sintomas, evolução para sinais de alarme e busca por atendimento médico: **3 a 7 dias**.  
# MAGIC > **Total: ~40 a 45 dias (aproximadamente 6 semanas).**
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5. A Prova do Slide 75: Como o Pipeline teria visto o surto de 2024 em Janeiro?
# MAGIC
# MAGIC Ao monitorar `chuva_acum_lag6`, na primeira semana de janeiro de 2024 (SE 01/2024), a chuva acumulada em novembro e dezembro de 2023 já atingia níveis anômalos, permitindo ao gestor disparar compra de insumos e abertura de leitos **4 meses antes do pico de maio**.
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Alerta precoce gerado na Semana 01 de 2024 (Janeiro)
# MAGIC SELECT 
# MAGIC   municipio,
# MAGIC   ano_epidemiologico,
# MAGIC   semana_epidemiologica,
# MAGIC   casos_dengue AS casos_observados_no_momento,
# MAGIC   chuva_acum_lag6 AS sinal_chuva_acumulada_6sem_atras,
# MAGIC   CASE 
# MAGIC     WHEN chuva_acum_lag6 > 250 THEN '🚨 ALERTA CRÍTICO DE SURTO PARA MARÇO/ABRIL'
# MAGIC     WHEN chuva_acum_lag6 > 150 THEN '⚠️ ATENÇÃO: AUMENTO DE VETORES'
# MAGIC     ELSE 'NORMAL'
# MAGIC   END AS indicador_alerta_precoce
# MAGIC FROM vidaplus.gold.features_predicao_dengue
# MAGIC WHERE ano_epidemiologico = 2024 AND semana_epidemiologica BETWEEN 1 AND 5
# MAGIC ORDER BY chuva_acum_lag6 DESC;
# MAGIC