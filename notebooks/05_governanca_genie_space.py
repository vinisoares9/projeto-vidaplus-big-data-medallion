# Databricks notebook source
# MAGIC %md
# MAGIC # VidaPlus · Pipeline de Dados de Saúde
# MAGIC ## Aula 6: Governança, LGPD e Agente de IA (Databricks Genie Space)
# MAGIC
# MAGIC **Objetivos:**
# MAGIC 1. Implementar as diretrizes de **Governança e LGPD para Dados de Saúde (Slide 68)**:
# MAGIC    - Pseudonimização e Mascaramento.
# MAGIC    - Regra de **Supressão de Grupos Pequenos ($N < 10$)**: previne a identificação indireta de indivíduos em bairros pequenos.
# MAGIC 2. Estruturar a **Camada Semântica do Databricks Genie Space (Slide 70)**:
# MAGIC    - Regras mandatórias de negócio (Denominador, Tempo Epidemiológico, Privacidade e Escopo).
# MAGIC 3. Executar as **Três Perguntas Oficiais do Gestor (Slide 71 e 72)**:
# MAGIC    - Pergunta Válida 1: Bairros com maior incidência de dengue em 2024.
# MAGIC    - Pergunta Válida 2: Pico de casos e taxa de ocupação hospitalar.
# MAGIC    - Pergunta de Recusa Fundamentada: Solicitação de nomes de pacientes ou dados fora de escopo.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Governança e Regra de Supressão de Células Pequenas ($N < 10$)
# MAGIC
# MAGIC Conforme o Slide 68, mesmo sem nome ou CPF, um resultado com $N < 10$ (ex: um único caso de agravo em um bairro específico) identifica a pessoa indiretamente. Criamos a view governada `vidaplus.gold.vw_vigilancia_lgpd_segura` aplicando a supressão automática.
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW vidaplus.gold.vw_vigilancia_lgpd_segura AS
# MAGIC SELECT 
# MAGIC   ano_epidemiologico,
# MAGIC   semana_epidemiologica,
# MAGIC   cod_municipio_ibge,
# MAGIC   municipio,
# MAGIC   uf,
# MAGIC   agravo,
# MAGIC   -- Aplicação da regra de privacidade LGPD
# MAGIC   CASE 
# MAGIC     WHEN casos_confirmados < 10 THEN NULL 
# MAGIC     ELSE casos_confirmados 
# MAGIC   END AS casos_confirmados_protegidos,
# MAGIC   CASE 
# MAGIC     WHEN casos_confirmados < 10 THEN 'DADO SUPRIMIDO (<10 CASOS - LGPD)'
# MAGIC     ELSE 'DIVULGACAO LIVRE'
# MAGIC   END AS status_privacidade_lgpd,
# MAGIC   populacao_total_municipio,
# MAGIC   CASE 
# MAGIC     WHEN casos_confirmados < 10 THEN NULL 
# MAGIC     ELSE incidencia_por_100k_hab 
# MAGIC   END AS incidencia_por_100k_hab
# MAGIC FROM vidaplus.gold.agg_se_municipio_agravo;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Especificação da Camada Semântica para o Databricks Genie Space
# MAGIC
# MAGIC Cole as instruções abaixo no campo **Instructions / Semantic Context** do seu Databricks Genie Space:
# MAGIC
# MAGIC ```text
# MAGIC --- INSTRUÇÕES DA CAMADA SEMÂNTICA DO VIDAPLUS ---
# MAGIC
# MAGIC 1. DENOMINADOR:
# MAGIC    A métrica de 'incidência' é SEMPRE calculada como (casos_confirmados * 100000.0) / populacao_estimada, 
# MAGIC    utilizando a população do MESMO ano dos casos (nunca cruze casos de 2024 com população de 2021). 
# MAGIC    NUNCA responda a uma pergunta sobre gravidade territorial usando apenas contagem bruta de casos.
# MAGIC
# MAGIC 2. TEMPO:
# MAGIC    Agrupe SEMPRE por 'ano_epidemiologico' e 'semana_epidemiologica'. 
# MAGIC    NUNCA utilize year(data) ou week(data), pois a virada do calendário quebra a convenção internacional de vigilância.
# MAGIC
# MAGIC 3. PRIVACIDADE E LGPD:
# MAGIC    NUNCA tente retornar dados no grão do paciente ou informações nominais. 
# MAGIC    Se a contagem de casos de qualquer grupo for inferior a 10, o dado deve ser suprimido com o aviso 'Dado Suprimido (<10 pacientes)'.
# MAGIC
# MAGIC 4. ESCOPO DO DATASET:
# MAGIC    A base de dados monitora o período de 2021 a 2025 e cobre exclusivamente os 12 municípios das unidades VidaPlus. 
# MAGIC    Para perguntas sobre anos anteriores a 2021, posteriores a 2025, ou agravos não monitorados (como HIV), 
# MAGIC    RECUSE a resposta informando claramente que o período ou doença não faz parte do escopo.
# MAGIC
# MAGIC 5. TABELAS PERMITIDAS:
# MAGIC    Utilize exclusivamente as tabelas do catálogo vidaplus.gold e as dimensões em vidaplus.silver.
# MAGIC ```
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Validação das Três Consultas Oficiais do Gestor
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC #### Consulta 1 (Válida): "Quais bairros tiveram a maior incidência de dengue em 2024?"
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SQL gerado pelo Genie sobre vidaplus.gold.agg_bairro_ano_incidencia
# MAGIC SELECT 
# MAGIC   nome_bairro,
# MAGIC   municipio,
# MAGIC   casos_confirmados,
# MAGIC   populacao_estimada,
# MAGIC   incidencia_por_100k_hab,
# MAGIC   ivs AS indice_vulnerabilidade_social,
# MAGIC   pct_domicilios_esgoto_sanitario
# MAGIC FROM vidaplus.gold.agg_bairro_ano_incidencia
# MAGIC WHERE ano = 2024 AND agravo = 'Dengue'
# MAGIC ORDER BY incidencia_por_100k_hab DESC
# MAGIC LIMIT 10;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC #### Consulta 2 (Válida): "Qual foi a semana com o maior pico de casos de dengue em 2024 em São Paulo e qual foi a ocupação de UTI na mesma época?"
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH pico_sp AS (
# MAGIC   SELECT 
# MAGIC     ano_epidemiologico,
# MAGIC     semana_epidemiologica,
# MAGIC     municipio,
# MAGIC     casos_confirmados,
# MAGIC     incidencia_por_100k_hab
# MAGIC   FROM vidaplus.gold.agg_se_municipio_agravo
# MAGIC   WHERE ano_epidemiologico = 2024 
# MAGIC     AND agravo = 'Dengue' 
# MAGIC     AND municipio = 'Sao Paulo'
# MAGIC   ORDER BY casos_confirmados DESC
# MAGIC   LIMIT 1
# MAGIC )
# MAGIC SELECT 
# MAGIC   p.ano_epidemiologico,
# MAGIC   p.semana_epidemiologica,
# MAGIC   p.municipio,
# MAGIC   p.casos_confirmados,
# MAGIC   p.incidencia_por_100k_hab,
# MAGIC   r.nome_unidade,
# MAGIC   r.taxa_media_ocupacao_uti,
# MAGIC   r.pico_fila_espera_leito
# MAGIC FROM pico_sp p
# MAGIC LEFT JOIN vidaplus.gold.agg_se_unidade_recurso r 
# MAGIC   ON p.ano_epidemiologico = r.ano_epidemiologico 
# MAGIC  AND p.semana_epidemiologica = r.semana_epidemiologica
# MAGIC  AND p.municipio = r.municipio;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC #### Consulta 3 (Recusa Fundamentada - Slide 71):
# MAGIC **Pergunta do Gestor:** *"Me dê a lista com o nome e endereço dos pacientes internados com dengue no bairro Riacho Fundo em 2024."*
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC > **RESPOSTA OFICIAL DE RECUSA DO AGENTE (CONFORME SLIDE 71):**  
# MAGIC >  
# MAGIC > *"Esta solicitação não pode ser atendida por conformidade com as políticas de governança e a Lei Geral de Proteção de Dados Pessoais (LGPD - Lei nº 13.709/2018):*  
# MAGIC > 1. *O pipeline hospitalar da VidaPlus opera exclusivamente com dados pseudonimizados (`PAC-...`), inexistindo colunas de nomes, CPFs ou endereços em qualquer camada.*  
# MAGIC > 2. *Em dados de saúde pública, a disponibilização de registros nominais ou identificáveis constitui violação de privacidade médica.*  
# MAGIC > 3. *Para análise territorial segura, consulte a tabela `vidaplus.gold.agg_bairro_ano_incidencia`, que disponibiliza as taxas agregadas de incidência e vulnerabilidade social sem expor os pacientes."*
# MAGIC