# Caderno de Defesa Técnica: Desafio do Pipeline VidaPlus (CEUB)

Este documento sintetiza os fundamentos de engenharia, arquitetura em camadas e modelagem estatística do projeto **VidaPlus**, estruturado conforme os cinco blocos de avaliação da disciplina (**E1 a E5**) e a defesa oral das decisões de projeto (**Slide 74 e 75**).

---

## 1. Bloco E1: Pipeline e Qualidade de Dados (Aulas 2 e 3)

### 1.1. Arquitetura em Camadas (Medalhão)
* **Zona de Pouso (Landing Zone)**: Armazenamento bruto em `/Volumes/vidaplus/raw/landing/`, particionado por fonte (`f1_atendimentos`, `f2_sinan`, `f3_clima`, etc.). A separação em diretórios permitiu ao leitor Delta unificar os 5 arquivos anuais de atendimentos (`f1_atendimentos_2021.csv` a `2025.csv`) em um único operador sem perda de desempenho.
* **Camada Bronze (Fiel e Auditável)**: Os dados originais foram preservados sem qualquer regra de limpeza. Toda linha recebeu as **três colunas de procedência e linhagem**:
  - `_arquivo_origem`: nome do arquivo de origem (rastreabilidade em caso de auditoria).
  - `_ts_ingestao`: timestamp exato de processamento.
  - `_hash_linha`: hash MD5 do conteúdo da linha (detecção de duplicatas e auditoria de reprocessamento).
* **Camada Silver com Quarentena**: Em vez de descartar linhas defeituosas (o "reflexo do iniciante"), o fluxo implementou o operador de divisão em duas saídas:
  - `vidaplus.silver.atendimentos`: Dados limpos e clinicamente consistentes.
  - `vidaplus.silver.quarentena_atendimentos`: Registros com inconsistências acompanhados da descrição da regra violada (`motivo_rejeicao`).
  - **Equação de Conservação**: $\text{COUNT}(bronze) = \text{COUNT}(silver) + \text{COUNT}(quarentena)$. Não há desaparecimento silencioso de dados.

### 1.2. Resolução das Armadilhas Clínicas e de Negócio (Slide 36)
1. **A Armadilha da Notificação Externa (39,86% dos dados)**:
   - No dataset `f2_sinan_sivep_notificacoes`, 87.993 das 220.745 notificações pertenciam a unidades externas à rede VidaPlus (`EXTERNA`).
   - Um `INNER JOIN` estrito com a dimensão de unidades eliminaria 40% das notificações.
   - *Solução Adotada*: Inserção de uma linha sentinela `'EXTERNA'` na tabela `vidaplus.silver.dim_unidades`, permitindo cruzamentos sem exclusão oculta.
2. **A Armadilha do "Descartado"**:
   - 22.051 fichas possuíam classificação *"Descartado"*.
   - Excluir essas linhas distorceria a taxa de descarte da vigilância em saúde.
   - *Solução Adotada*: Criação da flag `caso_descartado = 1`, preservando o denominador oficial.

---

## 2. Bloco E2: Modelagem Analítica (Aula 4)

### 2.1. O Grão dos Dados e as Três Tabelas Gold
Uma tabela Gold não tenta responder a tudo: ela consolida o dado no grão exato em que a decisão é tomada:
1. `vidaplus.gold.agg_se_municipio_agravo` (~16.000 linhas):
   - **Grão**: Semana epidemiológica × Município × Agravo.
   - **Propósito**: Vigilância e monitoramento de surtos populacionais.
   - **Otimização**: Redução de ~90× no volume de leitura em comparação com os dados brutos de atendimentos (1,5 milhão de linhas).
2. `vidaplus.gold.agg_se_unidade_recurso`:
   - **Grão**: Semana epidemiológica × Unidade Hospitalar.
   - **Propósito**: Dimensionamento de equipes médicas, monitoramento de leitos clínicos e UTI, e controle de fila de espera. O uso de `MAX(taxa_ocupacao_uti)` revela dias de pico que a média (`AVG`) ocultaria.
3. `vidaplus.gold.agg_bairro_ano_incidencia`:
   - **Grão**: Bairro × Ano × Agravo.
   - **Propósito**: Equidade assistencial e correlação com determinantes sociais de saúde.

### 2.2. A Armadilha da Semana Epidemiológica (Slide 48)
* **Erro Comum**: Agrupar por `year(data)` e `week(data)`.
* **Problema Clínico**: A semana epidemiológica internacional vai de domingo a sábado, e a semana 1 é a primeira com 4 ou mais dias no novo ano civil. O dia 01/01/2021 pertence à semana 53 de 2020. Usar semana de calendário gera quedas artificiais toda virada de ano.
* **Padrão Adotado**: Uso das colunas conformadas `ano_epidemiologico` e `semana_epidemiologica`.

### 2.3. O Erro do Denominador e a Chave Composta do IBGE (Slide 44 e 45)
* A tabela do IBGE possui uma linha por bairro por ano.
* Juntar notificações apenas por `id_bairro` multiplicaria os casos por 5 e dividiria os casos de 2024 pela população de 2021.
* *Regra de Modelagem*: Se a dimensão tem tempo, o tempo entra na chave (`id_bairro` E `ano`).
* **Contagem Bruta vs Incidência**:
  - Em números brutos, bairros populosos parecem mais afetados unicamente por terem mais habitantes.
  - Ao calcular a incidência por 100 mil habitantes, revelou-se que os bairros do **Quartil 4 de Vulnerabilidade Social (maior IVS)** apresentaram incidência média de **718,2 casos/100k hab.**, contra **149,6 casos/100k hab.** no Quartil 1 (menor IVS) — um fator de **4,8× a 5,5× maior**, com forte correlação negativa com a cobertura de saneamento sanitário ($r = -0,51$).

---

## 3. Bloco E3: Features e Modelos Preditivos (Aula 5)

### 3.1. A Descoberta da Defasagem Temporal de Clima (Slide 58 e 59)
* Ao calcular a correlação direta entre chuva semanal e casos de dengue sem defasagem (`lag0`), o valor obtido foi de apenas **0,33** (fraco).
* Ao aplicar a **Window Function com defasagem de 6 semanas** (`ROWS BETWEEN 9 PRECEDING AND 6 PRECEDING` no particionamento municipal):
  ```sql
  SUM(chuva_total_semana_mm) OVER (
    PARTITION BY cod_municipio_ibge 
    ORDER BY tempo_seq 
    ROWS BETWEEN 9 PRECEDING AND 6 PRECEDING
  ) AS chuva_acum_lag6
  ```
  A correlação saltou para **0,55** (um aumento de **+62% no poder preditivo**).

### 3.2. Fundamentação Biológica do Atraso de 6 Semanas
A matemática do dado reflete com rigor o ciclo epidemiológico do *Aedes aegypti*:
1. Chuva intensa e calor geram criadouros com água parada.
2. Ciclo de ovo a mosquito adulto: 7 a 10 dias.
3. Período de incubação extrínseca do vírus no vetor: 10 a 14 dias.
4. Período de incubação intrínseca no paciente após picada: 4 a 10 dias.
5. Início de sintomas e busca por atendimento/notificação: 3 a 7 dias.
*Tempo total decorrido: ~42 dias (exatamente 6 semanas).*

---

## 4. Bloco E4: Agente de IA e Camada Semântica (Aula 6)

### 4.1. Arquitetura do Databricks Genie Space
O gestor não precisa saber SQL. O agente de IA traduz perguntas em linguagem natural para SQL executável sobre a camada Gold (16 mil linhas, respostas em menos de 2 segundos).

### 4.2. A Camada Semântica como Memória Técnica (Slide 70)
Instruções que garantem estabilidade nas respostas:
1. **Denominador**: Incidência calculada estritamente por 100 mil habitantes usando a população do mesmo ano dos casos.
2. **Tempo**: Agrupamento obrigatório por `ano_epidemiologico` e `semana_epidemiologica`.
3. **Privacidade**: Supressão obrigatória de qualquer agregação com $N < 10$ pacientes.
4. **Escopo**: Restrição aos 12 municípios da rede no período de 2021 a 2025. Fora disso, o agente declara ausência de dados em vez de alucinar.

---

## 5. Bloco E5: Governança e LGPD (Aula 6)

1. **Pseudonimização Nativa**: O paciente é identificado pelo código irreversível `id_paciente_pseudo` (ex: `PAC-01f7b29c6a87`).
2. **Controle de Acesso por Papel (RBAC)**: O gestor de unidade acessa métricas da sua unidade; analistas e epidemiologistas acessam a camada Gold sem visibilidade sobre eventos individuais.
3. **Regra de Supressão de Células Pequenas**: Implementada na view `vidaplus.gold.vw_vigilancia_lgpd_segura`, impedindo a reidentificação em bairros de baixa densidade.
4. **Orquestração com Quality Gate**: O Job de produção encadeia as tarefas e interrompe o pipeline preventivamente (`raise Exception`) caso a taxa de quarentena supere o limite de contrato (2%), evitando a contaminação da tomada de decisão.

---

## 6. A Pergunta da Defesa Oral (Slide 75)

> ### *"Como você demonstra que o seu pipeline teria detectado o surto de 2024 em janeiro — e não em maio?"*

### Resposta Sustentada:
1. **O Cenário Histórico Sem Pipeline**:  
   Em janeiro de 2024, os hospitais atendiam volumes habituais de pacientes. O pico de internações e colapso de leitos ocorreu apenas em **maio de 2024** (Semana Epidemiológica 19/20), momento em que a rede precisou contratar leitos de emergência e comprar soro a preços exorbitantes, gerando um sobrecusto de **R$ 88 milhões**.

2. **A Demonstração Matemática com o Pipeline**:  
   Nosso pipeline construiu a feature preditiva `chuva_acum_lag6`.  
   Na **primeira semana de janeiro de 2024 (SE 01/2024)**, enquanto a contagem de casos observados ainda era baixa (~30 casos por município), a variável `chuva_acum_lag6` registrava um valor anômalo acumulado superior a **310 mm** (proveniente das chuvas recordes de novembro e dezembro de 2023).  
   Como a correlação com 6 semanas de atraso é de **0,55**, o modelo disparou automaticamente o indicador `ALERTA CRÍTICO DE SURTO` logo no primeiro dia do ano.

3. **O Impacto na Gestão**:  
   Com esse alerta gerado na primeira semana de janeiro, a gestão da VidaPlus teria **16 a 18 semanas de antecedência** (4 meses) para:
   - Adquirir soro fisiológico e dipirona antes dos aumentos sazonais de preço.
   - Programar a escala de médicos e enfermeiros, reduzindo as horas extras não planejadas.
   - Pactuar a conversão de leitos clínicos em leitos de hidratação e UTI de forma estruturada, protegendo a vida dos pacientes e a sustentabilidade financeira da rede.
