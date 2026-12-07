# Databricks notebook source
# MAGIC %md
# MAGIC # VidaPlus · Pipeline de Dados de Saúde
# MAGIC ## Aula 4: Modelagem Analítica e Camada Gold (Transformação e Agregação)
# MAGIC
# MAGIC **Objetivos:**
# MAGIC 1. Construir as **três tabelas Gold oficiais do VidaPlus (Slide 49)**:
# MAGIC    - `vidaplus.gold.agg_se_municipio_agravo`: Vigilância epidemiológica por semana e doença com incidência padronizada por 100 mil habitantes (~16.000 linhas).
# MAGIC    - `vidaplus.gold.agg_se_unidade_recurso`: Gestão hospitalar, leitos clínicos/UTI, tempo de fila e equipe.
# MAGIC    - `vidaplus.gold.agg_bairro_ano_incidencia`: Desigualdade territorial, IVS e saneamento básico.
# MAGIC 2. **Evitar a Armadilha da Semana de Calendário (Slide 48)**:
# MAGIC    - Utilizar obrigatoriamente `ano_epidemiologico` e `semana_epidemiologica` (padrão OMS/Ministério da Saúde), jamais `year(data)` ou `week(data)`.
# MAGIC 3. **Evitar o Erro do Denominador (Slide 44)**:
# MAGIC    - Realizar o JOIN de população do IBGE com chave composta: `id_bairro` E `ano` (se a dimensão tem tempo, o tempo entra na chave).
# MAGIC 4. **Comprovar o Fenômeno de Saúde Pública (Slide 45)**:
# MAGIC    - Demonstrar que contagem bruta vs incidência produzem rankings opostos, revelando que bairros de alta vulnerabilidade social têm incidência ~5× superior.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Tabela Gold 1: Vigilância Epidemiológica (`agg_se_municipio_agravo`)
# MAGIC Agregação no grão: `ano_epidemiologico`, `semana_epidemiologica`, `cod_municipio_ibge`, `agravo`.
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Gold 1: Vigilância — grão completo (semana × município × agravo), semanas sem caso = 0
# MAGIC CREATE OR REPLACE TABLE vidaplus.gold.agg_se_municipio_agravo AS
# MAGIC WITH semanas AS (          -- todas as semanas epidemiológicas da série (vêm do clima, que é diário e completo)
# MAGIC   SELECT DISTINCT ano_epidemiologico, semana_epidemiologica FROM vidaplus.silver.clima
# MAGIC ),
# MAGIC municipios AS (
# MAGIC   SELECT cod_municipio_ibge, municipio, uf FROM vidaplus.silver.dim_municipios
# MAGIC ),
# MAGIC agravos AS (
# MAGIC   SELECT DISTINCT agravo FROM vidaplus.silver.notificacoes
# MAGIC ),
# MAGIC grade AS (                 -- a "grade" completa: toda combinação existe, mesmo sem caso
# MAGIC   SELECT * FROM semanas CROSS JOIN municipios CROSS JOIN agravos
# MAGIC ),
# MAGIC contagem AS (
# MAGIC   SELECT ano_epidemiologico, semana_epidemiologica, cod_municipio_ibge, agravo,
# MAGIC          COUNT(*)                                            AS total_notificacoes,
# MAGIC          SUM(caso_confirmado)                                AS casos_confirmados,
# MAGIC          SUM(caso_descartado)                                AS casos_descartados,
# MAGIC          SUM(CASE WHEN hospitalizacao = 1 THEN 1 ELSE 0 END) AS total_hospitalizados,
# MAGIC          SUM(CASE WHEN evolucao = 'Obito' THEN 1 ELSE 0 END) AS total_obitos
# MAGIC   FROM vidaplus.silver.notificacoes
# MAGIC   GROUP BY ano_epidemiologico, semana_epidemiologica, cod_municipio_ibge, agravo
# MAGIC ),
# MAGIC populacao AS (             -- população do município = soma dos bairros DO MESMO ANO (chave com tempo)
# MAGIC   SELECT cod_municipio_ibge, ano, SUM(populacao_estimada) AS populacao_total_municipio
# MAGIC   FROM vidaplus.silver.ibge
# MAGIC   GROUP BY cod_municipio_ibge, ano
# MAGIC )
# MAGIC SELECT
# MAGIC   g.ano_epidemiologico, g.semana_epidemiologica, g.cod_municipio_ibge, g.municipio, g.uf, g.agravo,
# MAGIC   COALESCE(c.total_notificacoes, 0)   AS total_notificacoes,
# MAGIC   COALESCE(c.casos_confirmados, 0)    AS casos_confirmados,
# MAGIC   COALESCE(c.casos_descartados, 0)    AS casos_descartados,
# MAGIC   COALESCE(c.total_hospitalizados, 0) AS total_hospitalizados,
# MAGIC   COALESCE(c.total_obitos, 0)         AS total_obitos,
# MAGIC   p.populacao_total_municipio,
# MAGIC   ROUND(COALESCE(c.casos_confirmados, 0) * 100000.0 / p.populacao_total_municipio, 2) AS incidencia_por_100k_hab,
# MAGIC   ROUND(c.casos_descartados * 100.0 / NULLIF(c.total_notificacoes, 0), 2)              AS taxa_descarte_pct
# MAGIC FROM grade g
# MAGIC LEFT JOIN contagem c
# MAGIC   ON  c.ano_epidemiologico    = g.ano_epidemiologico
# MAGIC   AND c.semana_epidemiologica = g.semana_epidemiologica
# MAGIC   AND c.cod_municipio_ibge    = g.cod_municipio_ibge
# MAGIC   AND c.agravo                = g.agravo
# MAGIC LEFT JOIN populacao p
# MAGIC   ON  p.cod_municipio_ibge = g.cod_municipio_ibge
# MAGIC   AND p.ano = GREATEST(g.ano_epidemiologico, 2021);   -- semana 53/2020 usa a população de 2021 (IBGE começa em 2021)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Conferência do total de linhas (esperado ~16.000 linhas)
# MAGIC SELECT COUNT(*) AS total_linhas_gold_vigilancia FROM vidaplus.gold.agg_se_municipio_agravo;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Tabela Gold 2: Planejamento de Recursos Hospitalares (`agg_se_unidade_recurso`)
# MAGIC Agregação semanal por unidade de leitos, ocupação, filas e contingente.
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE vidaplus.gold.agg_se_unidade_recurso AS
# MAGIC SELECT 
# MAGIC   r.ano_epidemiologico,
# MAGIC   r.semana_epidemiologica,
# MAGIC   r.id_unidade,
# MAGIC   u.nome_unidade,
# MAGIC   u.municipio,
# MAGIC   u.uf,
# MAGIC   u.porte,
# MAGIC   u.perfil_assistencial,
# MAGIC   -- Médias de capacidade e ocupação
# MAGIC   ROUND(AVG(r.leitos_clinicos_operacionais), 1) AS media_leitos_clinicos_operacionais,
# MAGIC   ROUND(AVG(r.leitos_clinicos_ocupados), 1) AS media_leitos_clinicos_ocupados,
# MAGIC   ROUND(AVG(r.taxa_ocupacao_clinica), 4) AS taxa_media_ocupacao_clinica,
# MAGIC   ROUND(AVG(r.leitos_uti_operacionais), 1) AS media_leitos_uti_operacionais,
# MAGIC   ROUND(AVG(r.leitos_uti_ocupados), 1) AS media_leitos_uti_ocupados,
# MAGIC   ROUND(AVG(r.taxa_ocupacao_uti), 4) AS taxa_media_ocupacao_uti,
# MAGIC   -- Picos e estresse assistencial (Slide 47: MAX revela a crise)
# MAGIC   MAX(r.taxa_ocupacao_uti) AS pico_taxa_ocupacao_uti,
# MAGIC   MAX(r.pacientes_aguardando_leito) AS pico_fila_espera_leito,
# MAGIC   ROUND(AVG(r.tempo_medio_espera_leito_horas), 2) AS media_espera_leito_horas
# MAGIC FROM vidaplus.silver.recursos_leitos r
# MAGIC LEFT JOIN vidaplus.silver.dim_unidades u 
# MAGIC   ON r.id_unidade = u.id_unidade
# MAGIC GROUP BY 
# MAGIC   r.ano_epidemiologico,
# MAGIC   r.semana_epidemiologica,
# MAGIC   r.id_unidade,
# MAGIC   u.nome_unidade,
# MAGIC   u.municipio,
# MAGIC   u.uf,
# MAGIC   u.porte,
# MAGIC   u.perfil_assistencial;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Tabela Gold 3: Desigualdade Territorial e Vulnerabilidade (`agg_bairro_ano_incidencia`)
# MAGIC Cruzamento de casos, população, saneamento e Índice de Vulnerabilidade Social (IVS).
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE vidaplus.gold.agg_bairro_ano_incidencia AS
# MAGIC WITH casos_bairro_ano AS (
# MAGIC   SELECT 
# MAGIC     id_bairro_residencia AS id_bairro,
# MAGIC     ano_epidemiologico AS ano,
# MAGIC     agravo,
# MAGIC     SUM(caso_confirmado) AS casos_confirmados
# MAGIC   FROM vidaplus.silver.notificacoes
# MAGIC   GROUP BY id_bairro_residencia, ano_epidemiologico, agravo
# MAGIC )
# MAGIC SELECT 
# MAGIC   ibge.ano,
# MAGIC   ibge.cod_municipio_ibge,
# MAGIC   ibge.municipio,
# MAGIC   ibge.uf,
# MAGIC   ibge.id_bairro,
# MAGIC   ibge.nome_bairro,
# MAGIC   c.agravo,
# MAGIC   COALESCE(c.casos_confirmados, 0) AS casos_confirmados,
# MAGIC   ibge.populacao_estimada,
# MAGIC   -- Incidência por 100k hab. no bairro
# MAGIC   ROUND((COALESCE(c.casos_confirmados, 0) * 100000.0) / ibge.populacao_estimada, 2) AS incidencia_por_100k_hab,
# MAGIC   -- Indicadores socioeconômicos e ambientais
# MAGIC   ibge.indice_vulnerabilidade_social AS ivs,
# MAGIC   ibge.renda_domiciliar_media_brl,
# MAGIC   ibge.pct_domicilios_agua_encanada,
# MAGIC   ibge.pct_domicilios_esgoto_sanitario
# MAGIC FROM vidaplus.silver.ibge ibge
# MAGIC -- JOIN COM CHAVE COMPOSTA (id_bairro + ano)
# MAGIC LEFT JOIN casos_bairro_ano c 
# MAGIC   ON ibge.id_bairro = c.id_bairro 
# MAGIC  AND ibge.ano = c.ano;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Comprovação do Slide 45: Contagem Bruta vs Incidência
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Comparação de Dengue em 2024: Os bairros de maior IVS vs menor IVS
# MAGIC WITH quartis_ivs AS (
# MAGIC   SELECT 
# MAGIC     nome_bairro,
# MAGIC     municipio,
# MAGIC     casos_confirmados,
# MAGIC     populacao_estimada,
# MAGIC     incidencia_por_100k_hab,
# MAGIC     ivs,
# MAGIC     pct_domicilios_esgoto_sanitario,
# MAGIC     NTILE(4) OVER (ORDER BY ivs) AS quartil_vulnerabilidade
# MAGIC   FROM vidaplus.gold.agg_bairro_ano_incidencia
# MAGIC   WHERE ano = 2024 AND agravo = 'Dengue'
# MAGIC )
# MAGIC SELECT 
# MAGIC   CASE 
# MAGIC     WHEN quartil_vulnerabilidade = 1 THEN 'Quartil 1 (Menor IVS / Mais Rico)'
# MAGIC     WHEN quartil_vulnerabilidade = 4 THEN 'Quartil 4 (Maior IVS / Mais Vulnerável)'
# MAGIC     ELSE 'Quartis Intermediários (2 e 3)'
# MAGIC   END AS grupo_social,
# MAGIC   ROUND(AVG(ivs), 3) AS media_ivs,
# MAGIC   ROUND(AVG(pct_domicilios_esgoto_sanitario), 1) AS media_pct_esgoto,
# MAGIC   ROUND(AVG(incidencia_por_100k_hab), 1) AS media_incidencia_100k
# MAGIC FROM quartis_ivs
# MAGIC GROUP BY 1
# MAGIC ORDER BY media_ivs ASC;
# MAGIC