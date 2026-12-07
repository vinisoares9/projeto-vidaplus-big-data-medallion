# VidaPlus — Pipeline de Big Data em Saúde

Pipeline de dados ponta a ponta no **Databricks (Free Edition)** para a rede hospitalar fictícia VidaPlus: 12 hospitais em 4 estados, 1.509.481 atendimentos de 2021 a 2025. O projeto leva arquivos CSV brutos até um painel de decisão e um agente de IA, seguindo a arquitetura medalhão (Bronze → Prata → Ouro), com governança e orquestração.

> Trabalho da disciplina de Big Data — recorte: **atendimentos anuais**.

## Arquitetura

```
CSV brutos (volume raw.landing, uma pasta por fonte)
   │
   ▼
BRONZE  — cópia fiel do arquivo + 3 colunas de procedência
   │        (_arquivo_origem, _ts_ingestao, _hash_linha)
   ▼
PRATA   — etapa 1: 9 regras de campo + quarentena
   │      etapa 2: correção dos 3 erros de paciente + quarentena_tratamento
   ▼
OURO    — tabelas agregadas no grão da decisão, sem dado pessoal
   │
   ├──► Painel "VidaPlus - Atendimentos (KPIs)"
   └──► Agente Genie com camada semântica

Governança: Unity Catalog (descrição, linhagem, máscara de coluna, acesso por papel)
Orquestração: job diário às 06:00, com retry e alerta de falha
```

## Estrutura do repositório

| Pasta / arquivo | Conteúdo |
| --- | --- |
| `notebooks/01_setup_ambiente_e_bronze` | Catálogo, schemas, volume e ingestão Bronze com procedência |
| `notebooks/02_qualidade_e_silver` | 9 regras de qualidade, quarentena e Prata das demais fontes |
| `notebooks/03_modelagem_gold` | Tabelas Ouro de vigilância, recursos e incidência por bairro |
| `notebooks/04_features_defasagem_clima` | Série semanal e features de defasagem chuva × dengue |
| `notebooks/05_governanca_genie_space` | View com supressão LGPD e instruções do Genie |
| `notebooks/06_job_orquestracao` | Lógica de orquestração e barreira de qualidade |
| `notebooks/07_ajustes_roteiro_atendimentos` | Os 3 erros de paciente (E1, E2, E3) e a Prata tratada |
| `docs/` | Defesa técnica, guia passo a passo, slides da apresentação e respostas do agente Genie (`docs/genie/`) |

Os dados (CSV) **não** estão no repositório: são o material da disciplina e somam cerca de 370 MB. Para reproduzir, coloque os arquivos no volume `vidaplus.raw.landing`, uma pasta por fonte (`f1_atendimentos/`, `f2_sinan/`, `f3_clima/`, `f4a_recursos/`, `f4b_estoque/`, `f5_ibge/`, `dim/`).

## Os 3 erros tratados nos atendimentos

| Erro | Técnica | Evidência |
| --- | --- | --- |
| E1 · O mesmo identificador de paciente junta pessoas diferentes | Re-chaveamento em `id_paciente_resolvido` (regra R10) | Antes: 274.375 códigos com sexo divergente |
| E2 · Atendimento depois do óbito | Regra temporal por paciente (R11) → quarentena | 863 linhas isoladas em `quarentena_tratamento` (R10 + R11) |
| E3 · Reinternação marcada em atendimento com óbito | Correção por regra de domínio | 396 registros → 0 |

## Números de referência

| Indicador | Valor |
| --- | --- |
| Atendimentos no Bronze | 1.509.481 |
| Prata tratada | 1.508.618 |
| Atendimentos 2024 vs 2023 | 354.128 vs 283.073 (+25,1%) |
| Dengue confirmada 2024 vs 2023 | 38.855 vs 11.638 (3,3×) |
| Tabela de vigilância | 15.720 linhas (262 semanas × 12 municípios × 5 doenças) |
| Correlação chuva × dengue | 0,338 sem defasagem → 0,547 com 6 semanas |

## Como executar

1. Crie uma conta no Databricks Free Edition.
2. Importe os notebooks da pasta `notebooks/` (Workspace → Import).
3. Suba os CSVs para o volume `vidaplus.raw.landing`, uma pasta por fonte.
4. Rode os notebooks na ordem 01 → 07, ou crie um job com eles em sequência.

## Grupo

- Vinícius Soares
- Henri Mafra
- Fernanda Araújo
- Henrique Góes
