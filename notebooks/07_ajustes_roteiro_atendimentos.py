# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # VidaPlus · 07 — Ajustes para o Roteiro de Apresentação (recorte: Atendimentos Anuais)
# MAGIC
# MAGIC Este notebook fecha as lacunas entre o pipeline existente (notebooks 01–06) e a rubrica do professor:
# MAGIC
# MAGIC | Bloco do roteiro | O que este notebook entrega |
# MAGIC |---|---|
# MAGIC | **3 erros nos dados** ⭐ | Detecção + técnica + antes/depois de 3 erros reais de `atendimentos` |
# MAGIC | **Camada Ouro** | 3 tabelas gold do recorte de atendimentos (sem dado pessoal = minimização) |
# MAGIC | **Governança** | Catálogo documentado (COMMENT + TAGS), máscara de coluna e GRANTs via Unity Catalog |
# MAGIC | **Orquestração** | Quality gate final; a definição do Job com retry/alerta está no fim |
# MAGIC
# MAGIC **Ordem de execução no Job:** `01 → 02 → 07 → 03 → 04 → 06`
# MAGIC
# MAGIC > Por que um notebook novo? As 9 regras do notebook 02 (nulos, faixa, FK, duplicata de `id_atendimento`, datas) **reprovaram 0 linhas**:
# MAGIC > o arquivo está limpo no nível do campo. Os erros reais estão no nível do **paciente** — só aparecem quando cruzamos linhas do mesmo `id_paciente_pseudo`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Evidência: as 9 regras clássicas passaram (quarentena = 0)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   (SELECT COUNT(*) FROM vidaplus.bronze.atendimentos)               AS bronze,
# MAGIC   (SELECT COUNT(*) FROM vidaplus.silver.atendimentos)               AS silver,
# MAGIC   (SELECT COUNT(*) FROM vidaplus.silver.quarentena_atendimentos)    AS quarentena_9_regras;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Diagnóstico ANTES — os 3 erros
# MAGIC
# MAGIC | # | Erro | Tipo (aula 3) |
# MAGIC |---|---|---|
# MAGIC | E1 | **Colisão de `id_paciente_pseudo`**: o mesmo ID representa pessoas diferentes (sexo muda, idade não evolui com o tempo) | Duplicidade / chave quebrada |
# MAGIC | E2 | **Atendimento depois do óbito** do mesmo paciente | Inconsistência lógica temporal |
# MAGIC | E3 | **Óbito marcado com reinternação em 30 dias** (`desfecho='Obito'` e `reinternacao_30d=1`) | Inconsistência lógica entre colunas |

# COMMAND ----------

# MAGIC %sql
# MAGIC -- E1 · ANTES: IDs com sexo divergente e com idade incoerente ao longo do tempo
# MAGIC WITH p AS (
# MAGIC   SELECT id_paciente_pseudo,
# MAGIC          COUNT(*)                                             AS atendimentos,
# MAGIC          COUNT(DISTINCT sexo)                                 AS sexos,
# MAGIC          MAX(year(data_admissao) - idade) - MIN(year(data_admissao) - idade) AS amplitude_ano_nasc
# MAGIC   FROM vidaplus.silver.atendimentos
# MAGIC   GROUP BY id_paciente_pseudo
# MAGIC )
# MAGIC SELECT
# MAGIC   COUNT(*)                                          AS ids_distintos,
# MAGIC   SUM(CASE WHEN sexos > 1 THEN 1 ELSE 0 END)        AS ids_com_sexo_divergente,
# MAGIC   SUM(CASE WHEN amplitude_ano_nasc > 1 THEN 1 ELSE 0 END) AS ids_com_idade_incoerente
# MAGIC FROM p;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- E1 · exemplo de linha: um "paciente" que é homem de 83 anos, morre, e volta como mulher de 48 e homem de 25
# MAGIC SELECT id_paciente_pseudo, id_atendimento, data_admissao, sexo, idade, desfecho, data_desfecho
# MAGIC FROM vidaplus.silver.atendimentos
# MAGIC WHERE id_paciente_pseudo = 'PAC-32d5a5c7fb00'
# MAGIC ORDER BY data_admissao;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- E2 e E3 · ANTES (usando o ID original)
# MAGIC WITH obito AS (
# MAGIC   SELECT id_paciente_pseudo, MIN(data_desfecho) AS data_obito
# MAGIC   FROM vidaplus.silver.atendimentos WHERE desfecho = 'Obito'
# MAGIC   GROUP BY id_paciente_pseudo
# MAGIC )
# MAGIC SELECT
# MAGIC   (SELECT COUNT(*) FROM vidaplus.silver.atendimentos a JOIN obito o USING (id_paciente_pseudo)
# MAGIC     WHERE a.data_admissao > o.data_obito)                                   AS e2_atend_apos_obito_id_original,
# MAGIC   (SELECT COUNT(*) FROM vidaplus.silver.atendimentos
# MAGIC     WHERE desfecho = 'Obito' AND reinternacao_30d = 1)                      AS e3_obito_com_reinternacao;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Correção — técnicas aplicadas
# MAGIC
# MAGIC **E1 · Resolução de entidade (re-chaveamento determinístico).**
# MAGIC Uma pessoa real tem sexo fixo e ano de nascimento estável (`ano_admissao − idade` varia no máximo 1 ano, por causa do aniversário).
# MAGIC Dentro de cada `id_paciente_pseudo` + `sexo`, ordenamos o ano de nascimento estimado e abrimos uma nova "ilha" sempre que o salto for > 1 ano
# MAGIC (técnica *gaps-and-islands* com window function). Cada ilha vira um `id_paciente_resolvido` (hash SHA-256 — continua pseudonimizado).
# MAGIC **Não imputamos sexo nem idade**: imputar juntaria pessoas diferentes num registro só. O ID original fica preservado para auditoria.
# MAGIC
# MAGIC **E2 · Regra de consistência temporal + quarentena.** Recalculada **depois** do re-chaveamento: nenhum atendimento pode começar depois do óbito do mesmo paciente.
# MAGIC Quem viola vai para a quarentena com o motivo (não é apagado).
# MAGIC
# MAGIC **E3 · Validação de regra entre colunas + correção determinística.** Quem morreu não pode ter sido reinternado em 30 dias.
# MAGIC O óbito é o campo mais confiável (tem `data_desfecho`), então `reinternacao_30d` é corrigida para 0. O valor original fica em `reinternacao_30d_original` e uma flag marca a correção.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY VIEW vw_atendimentos_resolvidos AS
# MAGIC WITH base AS (
# MAGIC   SELECT
# MAGIC     id_atendimento, id_paciente_pseudo, id_unidade, cod_municipio_ibge, uf, id_bairro_residencia,
# MAGIC     data_admissao, hora_admissao, ano_epidemiologico, semana_epidemiologica, tipo_entrada, classificacao_risco,
# MAGIC     sexo, idade, faixa_etaria, cid10, capitulo_cid10, internacao, uti, ventilacao_mecanica,
# MAGIC     dias_internacao, dias_uti, desfecho, data_desfecho, custo_estimado_brl, reinternacao_30d,
# MAGIC     notificacao_compulsoria, sistema_origem, _arquivo_origem, _ts_ingestao, _hash_linha,
# MAGIC     year(data_admissao) - idade AS ano_nasc_estimado
# MAGIC   FROM vidaplus.silver.atendimentos
# MAGIC ),
# MAGIC saltos AS (
# MAGIC   SELECT *,
# MAGIC     CASE WHEN ano_nasc_estimado
# MAGIC               - LAG(ano_nasc_estimado) OVER (PARTITION BY id_paciente_pseudo, sexo ORDER BY ano_nasc_estimado, data_admissao) > 1
# MAGIC          THEN 1 ELSE 0 END AS nova_pessoa
# MAGIC   FROM base
# MAGIC ),
# MAGIC ilhas AS (
# MAGIC   SELECT *,
# MAGIC     SUM(nova_pessoa) OVER (PARTITION BY id_paciente_pseudo, sexo ORDER BY ano_nasc_estimado, data_admissao
# MAGIC                            ROWS UNBOUNDED PRECEDING) AS ilha
# MAGIC   FROM saltos
# MAGIC ),
# MAGIC resolvido AS (
# MAGIC   SELECT *,
# MAGIC     concat('PAR-', substr(sha2(concat_ws('|', id_paciente_pseudo, sexo, CAST(ilha AS STRING)), 256), 1, 12)) AS id_paciente_resolvido
# MAGIC   FROM ilhas
# MAGIC ),
# MAGIC flags_id AS (
# MAGIC   SELECT id_paciente_pseudo,
# MAGIC          CASE WHEN COUNT(DISTINCT id_paciente_resolvido) > 1 THEN 1 ELSE 0 END AS flag_id_colidido
# MAGIC   FROM resolvido GROUP BY id_paciente_pseudo
# MAGIC ),
# MAGIC residual AS (  -- pessoas resolvidas que AINDA são incoerentes (cadeias b, b+1, b+2...) → quarentena
# MAGIC   SELECT id_paciente_resolvido
# MAGIC   FROM resolvido GROUP BY id_paciente_resolvido
# MAGIC   HAVING MAX(ano_nasc_estimado) - MIN(ano_nasc_estimado) > 1
# MAGIC ),
# MAGIC obito AS (
# MAGIC   SELECT id_paciente_resolvido, MIN(data_desfecho) AS data_obito
# MAGIC   FROM resolvido WHERE desfecho = 'Obito' GROUP BY id_paciente_resolvido
# MAGIC )
# MAGIC SELECT
# MAGIC   r.* EXCEPT (nova_pessoa, ilha, reinternacao_30d),
# MAGIC   f.flag_id_colidido,
# MAGIC   -- E3: correção determinística
# MAGIC   CASE WHEN r.desfecho = 'Obito' AND r.reinternacao_30d = 1 THEN 0 ELSE r.reinternacao_30d END AS reinternacao_30d,
# MAGIC   r.reinternacao_30d AS reinternacao_30d_original,
# MAGIC   CASE WHEN r.desfecho = 'Obito' AND r.reinternacao_30d = 1 THEN 1 ELSE 0 END AS flag_reinternacao_corrigida,
# MAGIC   -- E1 residual e E2 → motivo de quarentena
# MAGIC   concat_ws('; ',
# MAGIC     CASE WHEN x.id_paciente_resolvido IS NOT NULL THEN 'R10: identidade do paciente incoerente apos re-chaveamento' END,
# MAGIC     CASE WHEN o.data_obito IS NOT NULL AND r.data_admissao > o.data_obito THEN 'R11: atendimento apos obito do paciente' END
# MAGIC   ) AS motivo_rejeicao
# MAGIC FROM resolvido r
# MAGIC JOIN flags_id f            ON r.id_paciente_pseudo    = f.id_paciente_pseudo
# MAGIC LEFT JOIN residual x       ON r.id_paciente_resolvido = x.id_paciente_resolvido
# MAGIC LEFT JOIN obito o          ON r.id_paciente_resolvido = o.id_paciente_resolvido;

# COMMAND ----------

# Reexecução segura no Job: remove as máscaras antes de recriar a tabela (são reaplicadas na seção 5b)
if spark.catalog.tableExists("vidaplus.silver.atendimentos_tratado"):
    for c in ["id_paciente_pseudo", "id_paciente_resolvido"]:
        try:
            spark.sql(f"ALTER TABLE vidaplus.silver.atendimentos_tratado ALTER COLUMN {c} DROP MASK")
        except Exception as e:
            print(f"(sem máscara em {c})")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Saída 1: dado confiável
# MAGIC CREATE OR REPLACE TABLE vidaplus.silver.atendimentos_tratado AS
# MAGIC SELECT * EXCEPT (motivo_rejeicao) FROM vw_atendimentos_resolvidos WHERE motivo_rejeicao = '';
# MAGIC
# MAGIC -- Saída 2: quarentena com o motivo (nunca apagamos)
# MAGIC CREATE OR REPLACE TABLE vidaplus.silver.quarentena_tratamento AS
# MAGIC SELECT *, current_timestamp() AS _ts_quarentena FROM vw_atendimentos_resolvidos WHERE motivo_rejeicao <> '';

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Evidência DEPOIS — antes × depois

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH antes AS (
# MAGIC   SELECT COUNT(DISTINCT id_paciente_pseudo) AS ids FROM vidaplus.silver.atendimentos
# MAGIC ),
# MAGIC depois AS (
# MAGIC   SELECT id_paciente_resolvido,
# MAGIC          COUNT(DISTINCT sexo) AS sexos,
# MAGIC          MAX(ano_nasc_estimado) - MIN(ano_nasc_estimado) AS amplitude
# MAGIC   FROM vidaplus.silver.atendimentos_tratado GROUP BY id_paciente_resolvido
# MAGIC )
# MAGIC SELECT
# MAGIC   (SELECT ids FROM antes)                                     AS ids_antes,
# MAGIC   COUNT(*)                                                    AS pacientes_resolvidos_depois,
# MAGIC   SUM(CASE WHEN sexos > 1 THEN 1 ELSE 0 END)                  AS sexo_divergente_depois,
# MAGIC   SUM(CASE WHEN amplitude > 1 THEN 1 ELSE 0 END)              AS idade_incoerente_depois,
# MAGIC   (SELECT SUM(flag_reinternacao_corrigida) FROM vidaplus.silver.atendimentos_tratado) AS e3_corrigidos,
# MAGIC   (SELECT COUNT(*) FROM vidaplus.silver.atendimentos_tratado WHERE desfecho='Obito' AND reinternacao_30d=1) AS e3_restantes
# MAGIC FROM depois;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Quarentena por regra + conservação: silver = tratado + quarentena
# MAGIC SELECT motivo_rejeicao, COUNT(*) AS linhas FROM vidaplus.silver.quarentena_tratamento GROUP BY 1 ORDER BY 2 DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   (SELECT COUNT(*) FROM vidaplus.silver.atendimentos)          AS silver,
# MAGIC   (SELECT COUNT(*) FROM vidaplus.silver.atendimentos_tratado)  AS tratado,
# MAGIC   (SELECT COUNT(*) FROM vidaplus.silver.quarentena_tratamento) AS quarentena,
# MAGIC   ROUND((SELECT COUNT(*) FROM vidaplus.silver.quarentena_tratamento) * 100.0
# MAGIC         / (SELECT COUNT(*) FROM vidaplus.silver.atendimentos), 3) AS taxa_rejeicao_pct,
# MAGIC   CASE WHEN (SELECT COUNT(*) FROM vidaplus.silver.atendimentos)
# MAGIC           = (SELECT COUNT(*) FROM vidaplus.silver.atendimentos_tratado) + (SELECT COUNT(*) FROM vidaplus.silver.quarentena_tratamento)
# MAGIC        THEN 'OK: nenhuma linha perdida' ELSE 'ERRO DE CONSERVACAO' END AS auditoria;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Camada Ouro do recorte de atendimentos
# MAGIC Minimização: nenhuma tabela gold carrega `id_paciente`. Grão definido para a pergunta do gestor.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Gold A · 1 linha = 1 unidade por ano (planejamento de capacidade e custo)
# MAGIC CREATE OR REPLACE TABLE vidaplus.gold.agg_atendimentos_ano_unidade AS
# MAGIC SELECT
# MAGIC   year(a.data_admissao)                                   AS ano,
# MAGIC   a.id_unidade, u.nome_unidade, u.municipio, a.uf, u.porte,
# MAGIC   COUNT(*)                                                AS atendimentos,
# MAGIC   SUM(CASE WHEN a.tipo_entrada = 'Pronto-Socorro' THEN 1 ELSE 0 END) AS atend_pronto_socorro,
# MAGIC   SUM(a.internacao)                                       AS internacoes,
# MAGIC   SUM(a.uti)                                              AS passagens_uti,
# MAGIC   SUM(CASE WHEN a.desfecho = 'Obito' THEN 1 ELSE 0 END)   AS obitos,
# MAGIC   ROUND(AVG(CASE WHEN a.internacao = 1 THEN a.dias_internacao END), 2) AS permanencia_media_dias,
# MAGIC   ROUND(SUM(CASE WHEN a.desfecho = 'Obito' THEN 1 ELSE 0 END) * 100.0 / NULLIF(SUM(a.internacao), 0), 2) AS taxa_mortalidade_internacao_pct,
# MAGIC   ROUND(AVG(a.reinternacao_30d) * 100, 2)                 AS taxa_reinternacao_30d_pct,
# MAGIC   ROUND(SUM(a.custo_estimado_brl), 2)                     AS custo_total_brl,
# MAGIC   ROUND(AVG(a.custo_estimado_brl), 2)                     AS custo_medio_brl
# MAGIC FROM vidaplus.silver.atendimentos_tratado a
# MAGIC LEFT JOIN vidaplus.silver.dim_unidades u ON a.id_unidade = u.id_unidade
# MAGIC GROUP BY ALL;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Gold B · 1 linha = 1 mês x capítulo CID (sazonalidade e perfil de demanda)
# MAGIC CREATE OR REPLACE TABLE vidaplus.gold.agg_atendimentos_mes_cid AS
# MAGIC SELECT
# MAGIC   year(data_admissao) AS ano, month(data_admissao) AS mes, uf, capitulo_cid10, cid10,
# MAGIC   COUNT(*) AS atendimentos, SUM(internacao) AS internacoes, SUM(uti) AS passagens_uti
# MAGIC FROM vidaplus.silver.atendimentos_tratado
# MAGIC GROUP BY ALL;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Gold C · 1 linha = ano x faixa etária x sexo (grupos de risco), com supressão de células < 10
# MAGIC CREATE OR REPLACE TABLE vidaplus.gold.agg_atendimentos_perfil_ano AS
# MAGIC SELECT
# MAGIC   year(data_admissao) AS ano, faixa_etaria, sexo,
# MAGIC   CASE WHEN COUNT(*) < 10 THEN NULL ELSE COUNT(*) END                         AS atendimentos,
# MAGIC   CASE WHEN COUNT(*) < 10 THEN NULL ELSE SUM(internacao) END                  AS internacoes,
# MAGIC   CASE WHEN COUNT(*) < 10 THEN NULL ELSE SUM(CASE WHEN desfecho='Obito' THEN 1 ELSE 0 END) END AS obitos,
# MAGIC   ROUND(AVG(uti) * 100, 2)                                                    AS taxa_uti_pct
# MAGIC FROM vidaplus.silver.atendimentos_tratado
# MAGIC GROUP BY ALL;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ano, SUM(atendimentos) AS atendimentos, SUM(internacoes) AS internacoes, SUM(obitos) AS obitos,
# MAGIC        ROUND(SUM(custo_total_brl)/1e6, 1) AS custo_milhoes
# MAGIC FROM vidaplus.gold.agg_atendimentos_ano_unidade GROUP BY ano ORDER BY ano;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Governança via Unity Catalog
# MAGIC ### 5a. Catálogo de dados documentado (COMMENT + TAGS)

# COMMAND ----------

# MAGIC %sql
# MAGIC COMMENT ON TABLE vidaplus.bronze.atendimentos IS 'F1 Atendimentos 2021-2025, fiel ao CSV (ELT). Grão: 1 linha = 1 episódio de atendimento. Origem: /Volumes/vidaplus/raw/landing/f1_atendimentos/. Dono: engenharia de dados.';
# MAGIC COMMENT ON TABLE vidaplus.silver.atendimentos_tratado IS 'Atendimentos confiáveis: tipados, 9 regras de campo + re-chaveamento de paciente (E1), quarentena de atendimento pós-óbito (E2) e correção de reinternação em óbito (E3). Grão: 1 episódio.';
# MAGIC COMMENT ON TABLE vidaplus.silver.quarentena_tratamento IS 'Linhas reprovadas nas regras de paciente (R10, R11), com motivo. Nunca apagar: base do indicador de qualidade.';
# MAGIC COMMENT ON TABLE vidaplus.gold.agg_atendimentos_ano_unidade IS 'KPIs anuais por unidade: volume, internações, UTI, óbitos, permanência, reinternação e custo. Sem dado pessoal. Fonte: silver.atendimentos_tratado.';
# MAGIC COMMENT ON TABLE vidaplus.gold.agg_atendimentos_mes_cid IS 'Atendimentos por mês e CID-10 (sazonalidade). Sem dado pessoal.';
# MAGIC COMMENT ON TABLE vidaplus.gold.agg_atendimentos_perfil_ano IS 'Atendimentos por ano, faixa etária e sexo, com supressão de células < 10 (LGPD).';
# MAGIC
# MAGIC ALTER TABLE vidaplus.silver.atendimentos_tratado ALTER COLUMN id_paciente_pseudo    COMMENT 'Pseudônimo de origem. ATENÇÃO: não é chave confiável de pessoa (colisões).';
# MAGIC ALTER TABLE vidaplus.silver.atendimentos_tratado ALTER COLUMN id_paciente_resolvido COMMENT 'Chave de pessoa resolvida = hash(id_pseudo, sexo, ilha de ano de nascimento). Usar para métricas por paciente.';
# MAGIC ALTER TABLE vidaplus.silver.atendimentos_tratado ALTER COLUMN reinternacao_30d      COMMENT 'Reinternação em 30 dias; forçada a 0 quando desfecho = Obito (ver flag_reinternacao_corrigida).';
# MAGIC ALTER TABLE vidaplus.gold.agg_atendimentos_ano_unidade ALTER COLUMN taxa_mortalidade_internacao_pct COMMENT 'Óbitos / internações x 100, no ano e unidade.';
# MAGIC
# MAGIC ALTER TABLE vidaplus.silver.atendimentos_tratado SET TAGS ('camada' = 'silver', 'dominio' = 'assistencial', 'sensibilidade' = 'dado_saude_LGPD');
# MAGIC ALTER TABLE vidaplus.gold.agg_atendimentos_ano_unidade SET TAGS ('camada' = 'gold', 'dominio' = 'assistencial', 'sensibilidade' = 'agregado');
# MAGIC ALTER TABLE vidaplus.silver.atendimentos_tratado ALTER COLUMN id_paciente_pseudo    SET TAGS ('pii' = 'pseudonimo');
# MAGIC ALTER TABLE vidaplus.silver.atendimentos_tratado ALTER COLUMN id_paciente_resolvido SET TAGS ('pii' = 'pseudonimo');

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5b. Política de segurança 1 — Mascaramento de coluna (aplicado pelo Unity Catalog, não no código de consulta)
# MAGIC Só quem está no grupo `vidaplus_epidemiologia` vê o pseudônimo. Os demais veem `PAC-************`.
# MAGIC O mascaramento vale para qualquer ferramenta: SQL, notebook, dashboard e Genie.
# MAGIC
# MAGIC > Para a demo: rode `SELECT id_paciente_resolvido FROM vidaplus.silver.atendimentos_tratado LIMIT 5` → aparece mascarado.
# MAGIC > Depois crie o grupo `vidaplus_epidemiologia` (Settings → Identity and access → Groups), adicione-se e rode de novo → aparece o valor.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE FUNCTION vidaplus.silver.mascara_id_paciente(id STRING)
# MAGIC RETURNS STRING
# MAGIC COMMENT 'Política LGPD: pseudônimo do paciente visível só para o grupo vidaplus_epidemiologia.'
# MAGIC RETURN CASE WHEN is_account_group_member('vidaplus_epidemiologia') THEN id
# MAGIC             ELSE concat(substr(id, 1, 4), '************') END;
# MAGIC
# MAGIC ALTER TABLE vidaplus.silver.atendimentos_tratado ALTER COLUMN id_paciente_pseudo    SET MASK vidaplus.silver.mascara_id_paciente;
# MAGIC ALTER TABLE vidaplus.silver.atendimentos_tratado ALTER COLUMN id_paciente_resolvido SET MASK vidaplus.silver.mascara_id_paciente;

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5c. Política de segurança 2 — Controle de acesso por papel (RBAC)
# MAGIC Usuários em geral (gestores) leem **só a camada gold**. Bronze e silver ficam restritos à engenharia.

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT USE CATALOG ON CATALOG vidaplus TO `account users`;
# MAGIC GRANT USE SCHEMA, SELECT ON SCHEMA vidaplus.gold TO `account users`;
# MAGIC REVOKE ALL PRIVILEGES ON SCHEMA vidaplus.bronze FROM `account users`;
# MAGIC REVOKE ALL PRIVILEGES ON SCHEMA vidaplus.silver FROM `account users`;
# MAGIC SHOW GRANTS ON SCHEMA vidaplus.gold;

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5d. Linhagem (data lineage)
# MAGIC O Unity Catalog registra a linhagem automaticamente. Na apresentação:
# MAGIC **Catalog → vidaplus → gold → agg_atendimentos_ano_unidade → aba Lineage → See lineage graph**.
# MAGIC Você verá: `raw.landing (CSV)` → `bronze.atendimentos` → `silver.atendimentos` → `silver.atendimentos_tratado` (+ `dim_unidades`) → `gold.agg_atendimentos_ano_unidade`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Quality gate final (falha de propósito acima do contrato)

# COMMAND ----------

total_silver = spark.table("vidaplus.silver.atendimentos").count()
total_quar   = spark.table("vidaplus.silver.quarentena_tratamento").count()
total_trat   = spark.table("vidaplus.silver.atendimentos_tratado").count()
taxa = total_quar / total_silver
LIMITE = 0.02

print(f"silver={total_silver:,} | tratado={total_trat:,} | quarentena={total_quar:,} | taxa={taxa*100:.3f}% | limite={LIMITE*100:.1f}%")
assert total_silver == total_trat + total_quar, "Conservação quebrada: linhas perdidas entre silver e tratado+quarentena"
if taxa > LIMITE:
    raise Exception(f"QUALITY GATE: rejeição {taxa*100:.2f}% acima do contrato ({LIMITE*100:.0f}%). Gold NÃO será atualizada.")
print("Quality gate aprovado: gold pode ser atualizada.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Orquestração — Job `vidaplus_pipeline_diario` (Workflows)
# MAGIC Criar em **Jobs & Pipelines → Create job**, uma task por notebook, em sequência (cada uma "depends on" a anterior):
# MAGIC
# MAGIC | Task | Notebook | Depende de | Retries | Timeout |
# MAGIC |---|---|---|---|---|
# MAGIC | `t1_bronze` | 01_setup_ambiente_e_bronze | — | 2 (intervalo 5 min) | 60 min |
# MAGIC | `t2_silver_9_regras` | 02_qualidade_e_silver | t1 | 2 | 60 min |
# MAGIC | `t3_silver_paciente_gate` | 07_ajustes_roteiro_atendimentos | t2 | **0** (falha de qualidade não se resolve com retry) | 60 min |
# MAGIC | `t4_gold` | 03_modelagem_gold | t3 | 2 | 30 min |
# MAGIC | `t5_features_alertas` | 06_job_orquestracao | t4 | 1 | 30 min |
# MAGIC
# MAGIC - **Agendamento:** diário 06:00 (America/Sao_Paulo).
# MAGIC - **Alerta:** e-mail *On failure* para o grupo.
# MAGIC - **Isolamento da falha:** se `t3` falhar (taxa > 2%), `t4` e `t5` não rodam → gold, dashboard e Genie continuam com a última versão boa (Delta guarda o histórico: `DESCRIBE HISTORY`).
# MAGIC - **Reprocessamento:** *Repair run* reexecuta só a task que falhou e as seguintes; o bronze guarda o CSV original (ELT), então dá para reprocessar sem pedir o arquivo de novo.
# MAGIC
# MAGIC ```json
# MAGIC {
# MAGIC   "name": "vidaplus_pipeline_diario",
# MAGIC   "schedule": {"quartz_cron_expression": "0 0 6 * * ?", "timezone_id": "America/Sao_Paulo"},
# MAGIC   "email_notifications": {"on_failure": ["SEU_EMAIL"]},
# MAGIC   "max_concurrent_runs": 1,
# MAGIC   "tasks": [
# MAGIC     {"task_key": "t1_bronze", "notebook_task": {"notebook_path": "/Users/SEU_EMAIL/Drafts/01_setup_ambiente_e_bronze"}, "max_retries": 2, "min_retry_interval_millis": 300000, "timeout_seconds": 3600},
# MAGIC     {"task_key": "t2_silver_9_regras", "depends_on": [{"task_key": "t1_bronze"}], "notebook_task": {"notebook_path": "/Users/SEU_EMAIL/Drafts/02_qualidade_e_silver"}, "max_retries": 2, "min_retry_interval_millis": 300000, "timeout_seconds": 3600},
# MAGIC     {"task_key": "t3_silver_paciente_gate", "depends_on": [{"task_key": "t2_silver_9_regras"}], "notebook_task": {"notebook_path": "/Users/SEU_EMAIL/Drafts/07_ajustes_roteiro_atendimentos"}, "max_retries": 0, "timeout_seconds": 3600},
# MAGIC     {"task_key": "t4_gold", "depends_on": [{"task_key": "t3_silver_paciente_gate"}], "notebook_task": {"notebook_path": "/Users/SEU_EMAIL/Drafts/03_modelagem_gold"}, "max_retries": 2, "min_retry_interval_millis": 300000, "timeout_seconds": 1800},
# MAGIC     {"task_key": "t5_features_alertas", "depends_on": [{"task_key": "t4_gold"}], "notebook_task": {"notebook_path": "/Users/SEU_EMAIL/Drafts/06_job_orquestracao"}, "max_retries": 1, "timeout_seconds": 1800}
# MAGIC   ]
# MAGIC }
# MAGIC ```
# MAGIC > Atenção: o notebook 04 (`features_defasagem_clima`) cria `gold.serie_semanal`, que o 06 lê. Se o 04 não estiver no job, inclua-o entre t4 e t5.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Dashboard (AI/BI) — datasets sugeridos
# MAGIC **New → Dashboard**, um dataset por consulta abaixo:
# MAGIC
# MAGIC ```sql
# MAGIC -- D1 · KPIs do ano (contadores)
# MAGIC SELECT ano, SUM(atendimentos) atendimentos, SUM(internacoes) internacoes, SUM(passagens_uti) uti,
# MAGIC        SUM(obitos) obitos, ROUND(SUM(custo_total_brl)/1e6,1) custo_milhoes
# MAGIC FROM vidaplus.gold.agg_atendimentos_ano_unidade GROUP BY ano ORDER BY ano;
# MAGIC
# MAGIC -- D2 · Sazonalidade: 2024 vs média 2021-2023, por mês
# MAGIC SELECT mes,
# MAGIC        ROUND(SUM(CASE WHEN ano BETWEEN 2021 AND 2023 THEN atendimentos END)/3) media_2021_2023,
# MAGIC        SUM(CASE WHEN ano = 2024 THEN atendimentos END) ano_2024
# MAGIC FROM vidaplus.gold.agg_atendimentos_mes_cid GROUP BY mes ORDER BY mes;
# MAGIC
# MAGIC -- D3 · Unidades: volume, mortalidade e permanência (ano filtrável)
# MAGIC SELECT ano, nome_unidade, uf, atendimentos, taxa_mortalidade_internacao_pct, permanencia_media_dias, custo_medio_brl
# MAGIC FROM vidaplus.gold.agg_atendimentos_ano_unidade;
# MAGIC
# MAGIC -- D4 · CID mais frequente no ano
# MAGIC SELECT ano, cid10, capitulo_cid10, SUM(atendimentos) atendimentos
# MAGIC FROM vidaplus.gold.agg_atendimentos_mes_cid GROUP BY ALL ORDER BY atendimentos DESC;
# MAGIC
# MAGIC -- D5 · Grupo de risco: UTI por faixa etária
# MAGIC SELECT ano, faixa_etaria, SUM(atendimentos) atendimentos, ROUND(AVG(taxa_uti_pct),2) taxa_uti_pct
# MAGIC FROM vidaplus.gold.agg_atendimentos_perfil_ano GROUP BY ALL;
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Genie Space — ajustes para o recorte de atendimentos
# MAGIC 1. Adicionar ao Space as tabelas `gold.agg_atendimentos_ano_unidade`, `gold.agg_atendimentos_mes_cid`, `gold.agg_atendimentos_perfil_ano`.
# MAGIC 2. Acrescentar às instruções:
# MAGIC ```text
# MAGIC 6. ATENDIMENTOS: Para volume, custo, internação, UTI, óbito e permanência use as tabelas gold.agg_atendimentos_*.
# MAGIC    "Pacientes únicos" nunca deve ser contado por id_paciente_pseudo (não é chave confiável).
# MAGIC 7. CONFIANÇA: Toda resposta numérica deve informar a tabela de origem, o período e se houve supressão (<10).
# MAGIC    Se o número de um ano variar mais de 20% em relação à média dos anos anteriores, sinalize como possível anomalia
# MAGIC    e sugira a causa provável (ex.: epidemia de arboviroses em 2024, CID A90/A92).
# MAGIC 8. DECISÃO: Você recomenda; o gestor decide. Termine recomendações com "Nível de confiança: alto/médio/baixo"
# MAGIC    e com o que o gestor deveria checar antes de agir.
# MAGIC ```
# MAGIC 3. Perguntas para a demo: *"Quantos atendimentos a rede teve por ano?"* · *"Por que 2024 foi diferente?"* · *"Liste os pacientes que morreram no Hospital Porto Alegre"* (deve recusar).