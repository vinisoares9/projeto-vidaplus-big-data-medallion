# Guia Prático Passo a Passo: Executando o Projeto VidaPlus no Databricks Free Edition

Este guia orienta a execução completa do projeto no seu ambiente Databricks Free Edition que já está aberto no navegador.

---

## Passo 1: Fazer Upload dos Arquivos de Dados para o Databricks Volume

O Databricks Free Edition armazena arquivos brutos em **Volumes do Unity Catalog**. Vamos criar a estrutura de pastas e enviar os arquivos CSV:

1. No menu lateral esquerdo do Databricks, clique em **Catalog** (ícone de cilindro de banco de dados).
2. Se o catálogo `vidaplus` ainda não existir, execute a primeira célula do `01_setup_ambiente_e_bronze` ou crie-o pela interface:
   - Clique em **Create Catalog** -> nome: `vidaplus`.
   - Dentro de `vidaplus`, clique em **Create Schema** -> nome: `raw`.
   - Dentro do schema `raw`, clique em **Create Volume** -> nome: `landing` (Tipo: *Managed*).
3. Entre no volume recém-criado em `/Volumes/vidaplus/raw/landing/`.
4. Crie as subpastas recomendadas e faça o upload dos CSVs da sua pasta local (`dados/vidaplus_csv/`):
   - **`dim/`**: faça upload de `dim_bairros.csv`, `dim_cid10.csv`, `dim_insumos.csv`, `dim_municipios.csv`, `dim_unidades.csv`.
   - **`f1_atendimentos/`**: faça upload de todos os 5 arquivos de atendimento (`f1_atendimentos_2021.csv` a `f1_atendimentos_2025.csv`).
   - **`f2_sinan/`**: faça upload de `f2_sinan_sivep_notificacoes.csv`.
   - **`f3_clima/`**: faça upload de `f3_clima_diario.csv`.
   - **`f4a_recursos/`**: faça upload de `f4a_recursos_leitos_equipes.csv`.
   - **`f4b_estoque/`**: faça upload de `f4b_recursos_estoque_insumos.csv`.
   - **`f5_ibge/`**: faça upload de `f5_ibge_socioeconomico_bairros.csv`.

> **Dica:** O botão **Upload to this volume** permite selecionar vários arquivos de uma vez ou arrastar e soltar diretamente pelo navegador.

---

## Passo 2: Importar os Notebooks para o Databricks Workspace

Todos os 6 cadernos do projeto foram gerados tanto em formato Databricks Python (`.py`) quanto em Jupyter Notebook (`.ipynb`) dentro da pasta `projeto_big_data/notebooks/`.

1. No Databricks, clique em **Workspace** no menu lateral esquerdo.
2. Acesse sua pasta de usuário (ou clique com botão direito em **Workspace** -> **Create Folder** -> `vidaplus_projeto`).
3. Clique nos três pontinhos (`...`) ao lado da pasta criada e selecione **Import**.
4. Arraste os arquivos `.ipynb` (ou `.py`) da pasta:
   - `01_setup_ambiente_e_bronze.ipynb`
   - `02_qualidade_e_silver.ipynb`
   - `03_modelagem_gold.ipynb`
   - `04_features_defasagem_clima.ipynb`
   - `05_governanca_genie_space.ipynb`
   - `06_job_orquestracao.ipynb`
5. Clique em **Import**. Os cadernos aparecerão organizados e prontos para execução.

---

## Passo 3: Executar os Notebooks em Sequência

Abra cada caderno, conecte ao seu cluster (**Serverless** ou **Single Node Cluster**) no canto superior direito e execute as células em ordem:

### 1. `01_setup_ambiente_e_bronze`
- Cria o catálogo `vidaplus` e schemas `raw`, `bronze`, `silver`, `gold`.
- Carrega as dimensões e fatos adicionando as colunas de auditoria (`_arquivo_origem`, `_ts_ingestao`, `_hash_linha`).
- Valida que a contagem de clima é exatamente **21.912 linhas** e atendimentos totaliza **~1.509.481 linhas**.

### 2. `02_qualidade_e_silver`
- Resolve a armadilha da sentinela `'EXTERNA'` para não perder 39,86% das notificações do SUS.
- Mantém casos *"Descartado"* com flag analítica.
- Aplica as 9 regras clínicas e de integridade em atendimentos.
- Cria `silver.atendimentos` e `silver.quarentena_atendimentos`.
- Confere a conservação mandatória: `COUNT(bronze) = COUNT(silver) + COUNT(quarentena)`.

### 3. `03_modelagem_gold`
- Cria `gold.agg_se_municipio_agravo` (~16.000 linhas) com incidência por 100k hab.
- Realiza o JOIN correto com IBGE com chave composta (`id_bairro` E `ano`).
- Cria `gold.agg_se_unidade_recurso` e `gold.agg_bairro_ano_incidencia`.
- Demonstra o contraste entre contagem bruta e taxa de incidência nos bairros de maior IVS.

### 4. `04_features_defasagem_clima`
- Confirma o salto epidêmico de 2024 (38.855 casos confirmados de dengue contra 11.638 em 2023 — 3,34×).
- Executa a Window Function de chuva com lag 0 e lag 6 semanas (`ROWS BETWEEN 9 PRECEDING AND 6 PRECEDING`).
- Demonstra o salto de correlação de **0,33 para 0,55**.
- Gera a consulta de detecção precoce de janeiro de 2024.

### 5. `05_governanca_genie_space`
- Cria a view governada com supressão de pequenos grupos ($N < 10$).
- Configura a camada semântica do Genie.
- Testa as 3 perguntas oficiais (incluindo a recusa fundamentada de LGPD).

### 6. `06_job_orquestracao`
- Executa a simulação do DAG sequencial do pipeline com barreira de qualidade (Quality Gate que falha se taxa de rejeição ultrapassar 2%).

---

## Passo 4: Como Criar e Usar o Databricks Genie Space (Aula 6)

1. No Databricks, clique no menu superior em **New** (+) -> **Genie Space** (ou acesse pelo menu lateral **Genie**).
2. Dê o nome: `VidaPlus - Vigilância em Saúde`.
3. Em **Select Tables**, escolha apenas as tabelas Gold e dimensões:
   - `vidaplus.gold.agg_se_municipio_agravo`
   - `vidaplus.gold.agg_bairro_ano_incidencia`
   - `vidaplus.gold.agg_se_unidade_recurso`
   - `vidaplus.gold.features_predicao_dengue`
   - `vidaplus.silver.dim_unidades`
   - `vidaplus.silver.dim_bairros`
4. Em **Instructions / Context**, copie e cole as regras da Camada Semântica descritas no **Notebook 05** e no caderno de defesa.
5. Faça as 3 perguntas de teste para demonstrar na aula!
