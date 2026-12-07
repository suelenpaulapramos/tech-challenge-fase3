# Tech Challenge Fase 3: Predição e inteligência analítica para alfabetização no Brasil

Continuação da Fase 2 (pipeline em camadas Bronze, Silver e Gold no Databricks). Nesta fase, a Gold foi **enriquecida** com dados de município e escola e usada para responder: **o que explica a alfabetização das crianças do 2º ano e onde o risco educacional é maior?**

## Sumário

1. [Contexto](#1-contexto)
2. [Objetivo](#2-objetivo)
3. [Dados](#3-dados)
4. [Etapas da modelagem](#4-etapas-da-modelagem)
5. [Escolha do algoritmo](#5-escolha-do-algoritmo)
6. [Métricas](#6-métricas)
7. [Interpretação do modelo](#7-interpretação-do-modelo)
8. [Insights e respostas às perguntas de negócio](#8-insights-e-respostas-às-perguntas-de-negócio)
9. [Limitações](#9-limitações)
10. [Aplicação em políticas públicas](#10-aplicação-em-políticas-públicas)
11. [Evoluções futuras](#11-evoluções-futuras)

Também neste arquivo: [conceitos importantes](#conceitos-que-não-podem-ser-confundidos), [decisões tomadas](#decisões-tomadas-e-motivos), [como reproduzir](#como-reproduzir), [estrutura do repositório](#estrutura-do-repositório) e [credenciais](#credenciais).

## Conceitos que não podem ser confundidos

- **Meta pactuada:** valor definido para cada município/estado na fonte (`meta_alfabetizacao_2030`). Em vários casos é **80**. É com ela que o projeto compara a trajetória.
- **Universalização:** 100% das crianças alfabetizadas. É uma aspiração, **diferente** da meta pactuada.
- **Alfabetizado:** definido pelo INEP pelo corte de 743 pontos na proficiência. Por isso `proficiencia` nunca entra como variável do modelo.

## 1. Contexto

A alfabetização na idade certa é uma das metas centrais da educação básica. O INEP mede a proporção de crianças alfabetizadas no 2º ano do ensino fundamental, e cada município e estado tem uma meta pactuada. Os resultados variam muito entre regiões: em 2024, por exemplo, 90,5% dos municípios do RS e 81% dos da BA ficaram abaixo da meta, contra 8,7% no CE. Entender o que está associado a essa diferença ajuda a decidir onde agir primeiro.

## 2. Objetivo

- Construir um modelo supervisionado que estima a chance de um aluno do 2º ano ser **alfabetizado**.
- Identificar os fatores de contexto mais associados ao resultado.
- Indicar os municípios com maior **risco educacional** e os que têm perfis parecidos.
- Estimar quais municípios podem **ficar abaixo da meta** no próximo ano.
- Entregar um pipeline que qualquer pessoa consiga **reproduzir**.

## 3. Dados

**Origem:** microdados e indicadores do INEP, via Base dos Dados (BigQuery). A Fase 2 entregou as camadas Bronze, Silver e Gold. Nesta fase foram acrescentadas, por município: indicadores e IDEB das escolas, Censo Escolar (estrutura), população, PIB e Censo 2022.

**Tabela final (`workspace.gold.ds_alunos_fase3`):** 3.355.846 alunos que fizeram a prova (2023: 1.503.058; 2024: 1.852.788), 90 colunas, 59,1% alfabetizados (sem peso). `serie` tem um único valor (2º ano), então não entra como variável.

**Validação dos dados:** a taxa calculada a partir dos alunos (ponderada por `peso_aluno`) foi comparada com a taxa oficial do INEP por município (rede municipal): correlação 1,000 e erro médio de 0,02 ponto (2024) e 0,05 ponto (2023). SP, DF e AC não têm alunos em 2023 na fonte, então a comparação entre anos só vale sem esses três: **57,46% (2023) para 59,55% (2024), +2,1 pontos**.

**Qualidade:** cada tabela é preparada em área própria (`silver_staging`, `gold_staging`), passa por conferências (log em `monitoring.fase3_dq_silver` e `monitoring.fase3_dq_gold`) e só então é publicada.

### Decisões tomadas e motivos

| Decisão | Motivo |
|---|---|
| Alvo do aluno: `alfabetizado`, só com `presenca = '1'` | só quem fez a prova tem resultado |
| `proficiencia` e `preenchimento_caderno` fora das variáveis | a primeira define o alvo; a segunda está ligada ao resultado (**vazamento**) |
| `peso_aluno` usado como peso | os alunos representam populações diferentes |
| **Enriquecimento por município, não por escola** | os códigos de escola dos alunos (`60000001` a `60042811`) são anônimos e nenhum existe no Censo Escolar (0 de 42.811 casam); não há tabela de tradução |
| Dados de escola resumidos por município | % de escolas públicas com biblioteca, internet, laboratório etc., para não perder a informação |
| Variáveis sempre de anos **anteriores** à prova | evita usar informação do futuro. Censo Escolar, população e PIB: ano da prova menos 1. Indicadores das escolas e IDEB: último ano anterior com dado utilizável |
| Indicadores das escolas de 2022 não usados | a fonte vem vazia em 2022 para todos os municípios; alunos de 2023 usam 2021, alunos de 2024 usam 2023 |
| Variável com menos de 90% de preenchimento é descartada na Silver | evita variável quase vazia (descartadas: `had_ef_anos_iniciais`, `had_ef_2_ano`, `taxa_aprovacao_ef_2_ano`, `ied_ef_anos_iniciais_nivel_1`) |
| Estado (UF) não entra como variável | o modelo "decoraria" o estado e não serviria para prever outro |
| Código anônimo da escola usado só para separar treino e teste | evita misturar alunos da mesma escola nos dois lados |
| Teste sempre por **município novo** | alunos do mesmo município têm as mesmas variáveis; misturá-los entre treino e teste inflaria o resultado |

## 4. Etapas da modelagem

| Notebook | O que faz |
|---|---|
| `01_ingestao_enriquecimento` | traz as tabelas novas do BigQuery para a Bronze |
| `02_silver_enriquecimento` | limpa, remove duplicados e monta o contexto por município e ano |
| `03_gold_dataset_alunos` | junta tudo na tabela final de alunos |
| `04_analise_exploratoria` | taxas por ano, rede e estado; valores faltantes; correlações |
| `05_modelo_municipios` | risco de o município ficar abaixo da meta em 2025 |
| `06_modelo_alunos` | primeiros modelos por aluno, SHAP e calibração |
| `07_agrupamento_municipios` | perfis de municípios (KMeans) |
| `08_pipeline_final` | pipeline completo, teste separado, otimização e sobreajuste |
| `09_comparacao_modelos` | 6 modelos lado a lado e a ideia da taxa do ano anterior |
| `10_exemplo_municipio` | sorteia um município, mostra as variáveis, a chance prevista, a taxa real e o risco |

**O pipeline (código em `src/`)** é um único objeto do scikit-learn, treinado de uma vez:

1. **Remove colunas proibidas** (identificadores, estado, proficiência etc.) por dentro do pipeline, para o vazamento não voltar por descuido.
2. **Números:** preenche a falta com a mediana do treino e acrescenta uma coluna "faltava?". Só a regressão logística recebe padronização.
3. **Texto** (`rede_codigo`): uma coluna 0/1 por opção; opção nova é ignorada sem erro.
4. **Modelo.**

**Validação:** 80% dos municípios para treino e validação, 20% guardados para o teste final (uso único). Dentro dos 80%, validação cruzada em 5 dobras **por município**. **Otimização:** busca aleatória de parâmetros, com regra que, entre combinações empatadas, escolhe a de menor diferença entre treino e validação. **Replicabilidade:** semente fixa (0) em todas as etapas, versões mínimas em `requirements.txt` e testes automáticos em `tests/`.

## 5. Escolha do algoritmo

Seis modelos foram testados com as **mesmas regras** (mesma amostra de 100 mil alunos, mesmas 72 variáveis, validação por município). Resultados do notebook `09_comparacao_modelos`:

| Modelo | AUC treino | AUC validação | Diferença | AUC teste |
|---|---|---|---|---|
| Referência (sempre a média) | 0,500 | 0,500 | 0,000 | 0,500 |
| Regressão logística | 0,639 | 0,628 | 0,011 | 0,636 |
| Árvore de decisão | 0,636 | 0,613 | 0,023 | 0,628 |
| Floresta aleatória | 0,660 | 0,633 | 0,028 | 0,641 |
| Árvores extras | 0,642 | 0,628 | 0,014 | 0,635 |
| **Gradiente de árvores** | 0,664 | **0,637** | 0,027 | **0,642** |

**Regra de escolha (definida antes dos resultados):** vale o maior AUC de validação; se outro modelo ficar a até 0,002 dele, escolhe-se o mais simples. O gradiente de árvores venceu, e o segundo colocado (floresta) ficou a 0,004 de distância.

**Por que o gradiente de árvores:**
- teve o maior AUC na validação e no teste;
- trata sozinho os valores que faltam e as relações que não são retas;
- é estável entre as dobras (desvio de 0,004 no AUC de validação);
- a árvore única foi a pior (0,613): sozinha, é instável.

**Honestidade sobre o ganho:** a diferença para a regressão logística, bem mais simples, é **pequena** (+0,009 na validação, +0,006 no teste). Se a prioridade fosse explicar o modelo em uma frase, a logística seria uma escolha defensável. Mantivemos as árvores por serem um pouco melhores e por permitirem o SHAP.

**Otimização de parâmetros** (notebook `08_pipeline_final`, 15 combinações): AUC de validação foi de 0,637 (padrão) para 0,640 e AUC de teste de 0,643 para 0,647; a regressão logística ficou em 0,631 (validação) e 0,642 (teste). O ganho é de 0,003 a 0,004. Nessa rodada a otimização **aumentou** a diferença entre treino e validação (0,022 para 0,035), e por isso o código passou a preferir, entre combinações empatadas, a de menor sobreajuste.

## 6. Métricas

- **AUC (curva ROC):** chance de o modelo dar nota maior a um aluno alfabetizado do que a um não alfabetizado. 0,5 é acaso; 1,0 é perfeito. É a métrica principal, porque não depende de escolher um corte.
- **AUC de precisão (PR):** complementa o AUC quando as classes têm tamanhos diferentes (59% alfabetizados).
- **Brier:** erro das probabilidades (menor é melhor); mostra se as probabilidades são confiáveis.
- Todas as medidas são **ponderadas por `peso_aluno`**.
- **Teto:** 0,68. É o AUC que um modelo teria se soubesse a taxa real de cada município. Como todos os alunos de um município recebem as mesmas variáveis, nenhum modelo baseado só no contexto do município passa disso. O resultado atual (0,64) está perto do teto.
- Os resultados do modelo final (notebook 08, teste por município novo): AUC 0,647; AUC de precisão 0,715; Brier 0,227.

## 7. Interpretação do modelo

**Importância por permutação** (queda do AUC ao embaralhar a variável, no teste):

| Variável | Queda do AUC |
|---|---|
| `ideb_mun_ideb` | 0,0156 |
| `ideb_mun_nota_saeb_matematica` | 0,0076 |
| `ideb_mun_nota_saeb_lingua_portuguesa` | 0,0073 |
| `c22_taxa_alfabetizacao` (Censo 2022) | 0,0036 |
| `ideb_mun_nota_saeb_media_padronizada` | 0,0029 |
| `rede_codigo` (estadual ou municipal) | 0,0023 |

Da sétima variável em diante a importância é de 0,002 ou menos, quase ruído, e não deve ser interpretada isoladamente.

**SHAP:** IDEB alto empurra a probabilidade de alfabetização para cima. `c22_taxa_alfabetizacao` e `pct_agua_rede_publica` aparecem às vezes com sinal contrário ao esperado, o que indica que funcionam como **substitutas da região**, não como causas.

**Aviso:** importância e SHAP descrevem o que o modelo usa, não o que causa o resultado.

## 8. Insights e respostas às perguntas de negócio

![Variáveis do município mais ligadas à alfabetização](images/eda_correlacao_variaveis_municipio.png)

**Quais fatores têm mais impacto?** O desempenho educacional anterior do município: IDEB, notas do Saeb e a taxa de alfabetização do Censo 2022. A rede (estadual ou municipal) vem depois. Estrutura das escolas e variáveis econômicas pesam bem menos.

**Quais municípios têm maior risco educacional?** A lista completa está em `workspace.gold.municipios_risco_meta_2025`, com a probabilidade de risco para 2025, a faixa de risco e um indicador de que o município está fora da faixa vista no treino. Em termos de perfil (notebook 07), o grupo de maior risco é o **Norte**, com baixa renda e pouca estrutura: 40% dos municípios em faixa alta de risco para 2025 e 55% abaixo da meta de 2024.

**Quais regiões têm padrões semelhantes?** O agrupamento forma 4 perfis, que acompanham as regiões:

| Perfil | Municípios | Característica | Onde está |
|---|---|---|---|
| 1 | 1.270 | médios e grandes, ricos, boa estrutura; taxa 63,2%, IDEB 6,1 | DF (100%), RJ (82%), metade de SP |
| 2 | 2.036 | pequenos, renda boa, boa estrutura; **maior taxa**: 72,6%, IDEB 6,3 | RS (79%), PR (68%), SC (67%), GO (65%), MG (57%) |
| 3 | 506 | **Norte**, baixa renda, pouca estrutura (11% das escolas com biblioteca); taxa 51,4%, IDEB 4,8 | AM (94%), AP (94%), AC (86%), RR (80%), PA (65%), MA (59%) |
| 4 | 1.758 | Nordeste e Tocantins, renda baixa, estrutura intermediária; taxa 56,0%, IDEB 5,3 | PI (84%), PB (83%), CE (80%), RN (79%), SE (79%), BA (76%), AL (75%) |

Cuidados: os grupos são **fracos** (silhueta 0,20; abaixo de 0,25 indica grupos que se sobrepõem), mas **muito estáveis** (repetindo com 5 sementes, resultado praticamente igual). Há muita variação dentro de cada perfil: no perfil 4, a taxa de 2024 vai de 10% a 100% (por exemplo, o Ceará tem renda baixa e taxa alta). O perfil descreve, não decide.

**Dá para prever quais municípios podem ficar abaixo da meta?** Só em parte. O modelo por município (notebook 05) acerta pouco com variáveis de contexto: AUC de cerca de 0,62 em estados que não viu. Em 2024, a diferença entre estados domina (variação mediana de +14 pontos em MG e −20 no RS). A lista de risco de 2025 deve ser lida como **"municípios muito distantes da meta em 2024"**, não como previsão precisa: 41% da lista (2.189 de 5.352 municípios, e 95% dos de faixa alta) está fora da faixa vista no treino.

**Que variáveis mais influenciam?** As mesmas da seção 7. A ideia abaixo mostra um caminho para melhorar.

### Exemplos de municípios (notebook 10)

O notebook `10_exemplo_municipio` sorteia um município, treina o modelo **sem ele** e compara a chance prevista com a taxa real de 2024. Quatro exemplos:

| Município | Previsto | Real 2024 | Risco 2025 | Resultado |
|---|---|---|---|---|
| 4104659 (PR) | 67,2% | 69,2% | 69% (alta) | acertou |
| 3516309 (SP) | 60,7% | 50,9% | 57% (alta) | errou para cima |
| 2703304 (AL) | 70,6% | 80,2% | 40% (baixa) | errou para baixo |
| 2306405 (CE) | 81,9% | 88,6% | 42% (baixa) | nível certo, valor baixo |

O modelo acerta o **nível geral**, mas não separa bem um município do outro. A taxa do ano anterior e a regra de risco avisaram melhor.

### Ideia para melhorar: a taxa do município no ano anterior

Como trocar de modelo quase não muda o resultado, o limite está nos **dados**. Testamos usar a taxa real de alfabetização do município no ano anterior (informação que a rede de ensino já tem quando faz a previsão; não há vazamento). Teste com alunos de 2024 em municípios novos (notebook 09):

| Versão | AUC validação | AUC teste |
|---|---|---|
| Só o contexto do município | 0,656 | 0,651 |
| **Contexto + taxa do ano anterior** | **0,665** | **0,666** |
| Só a taxa do ano anterior (sem modelo) | n/a | 0,648 |
| Teto (taxa real do mesmo ano) | n/a | 0,689 |

- A taxa do ano passado, **sozinha e sem modelo**, rende quase o mesmo que as 72 variáveis de contexto (0,648 contra 0,651).
- Juntar as duas dá +0,015 no teste e fica a 0,023 do teto.
- Cuidado: o teste cobre uma única passagem (2023 para 2024) e só municípios com dados nos dois anos (sem SP, DF e AC).

![Alfabetização por estado, 2023 e 2024](images/eda_alfabetizacao_por_estado.png)

![Alfabetização por faixa de IDEB do município](images/eda_faixa_ideb.png)

## 9. Limitações

- Não há variável socioeconômica por aluno nem por escola identificável; o contexto é aproximado por PIB por habitante, Censo 2022 e estrutura média das escolas públicas do município.
- Os códigos de escola dos alunos são anônimos: não foi possível ligá-los ao Censo Escolar.
- Todos os alunos do mesmo município têm as mesmas variáveis, o que cria um teto (0,68) para o AUC.
- Só há dois anos de microdados (2023 e 2024), e SP, DF e AC faltam em 2023. Previsões para 2025 se apoiam em uma única passagem entre anos.
- Algumas colunas chegam vazias na Gold para 2023 e 2024 (`va`, `impostos_liquidos`, `pct_va_*` e `media_quantidade_*`) e ficam fora do modelo.
- O desempenho do modelo é modesto (AUC 0,64) e as previsões descrevem **associação, não causa**. Não servem para decidir sobre um aluno em particular.
- Os perfis de município se sobrepõem (silhueta 0,20) e acompanham as regiões.

## 10. Aplicação em políticas públicas

- **Priorizar, não punir.** Usar a lista de risco e os perfis para decidir **onde olhar primeiro**, com visita e diagnóstico local depois. Municípios marcados como "fora da faixa" pedem cuidado extra.
- **Olhar o perfil:** o perfil Norte (baixa renda e pouca estrutura) sugere começar por infraestrutura e apoio técnico; no perfil Nordeste, a grande variação mostra que há municípios muito bem-sucedidos com renda baixa, e vale aprender com eles.
- **Acompanhar a taxa ano a ano:** a taxa do ano anterior é um bom alerta antecipado e já está disponível para toda a rede.
- **Metas diferentes por ponto de partida:** a meta pactuada exige subidas muito diferentes de cada município; o acompanhamento deve considerar a distância até a meta.
- **Usar com transparência:** informar sempre que o modelo tem poder limitado (AUC 0,64) e que o resultado do aluno depende de muito mais do que o município.

## 11. Evoluções futuras

- Incluir variáveis socioeconômicas (INSE, por escola ou aluno) e dados de formação e experiência dos professores.
- Conseguir a tabela de tradução dos códigos anônimos de escola, para modelar no nível da escola.
- Acrescentar mais anos (2025 em diante) para validar a previsão da taxa do ano seguinte.
- Testar um modelo em dois níveis (aluno dentro do município) e variáveis de municípios vizinhos.
- Usar a taxa do ano anterior no modelo por município e na lista de risco.
- Acompanhar mudanças nos dados ao longo do tempo (`monitoring`) e reavaliar o modelo a cada novo ano.
- Custos (FinOps): como na Fase 2, medir o gasto de armazenamento e de consulta antes de ampliar a amostra.

## Como reproduzir

1. Instalar as versões do `requirements.txt` (Python 3.11 ou mais novo): `pip install -r requirements.txt`.
2. Rodar os testes: `python -m pytest tests`.
3. No Databricks, importar o repositório como *Git folder* e rodar os notebooks em ordem (`01` a `10`). A chave do BigQuery fica nos Segredos do Databricks.
4. Os resultados são gravados em `workspace.gold` e em `workspace.monitoring` (tabelas `fase3_*`). Para a execução mais recente, ordene por `execucao`.
5. Semente fixa (0): repetir a execução com os mesmos dados dá os mesmos números.

## Estrutura do repositório

```
data/        amostras pequenas e dicionário das variáveis (dados completos ficam no Databricks)
notebooks/   Databricks: 01 a 10 (ingestão, silver, gold, análise, modelos, pipeline final, comparação, exemplo)
src/         código reutilizável: preprocessing, modeling, evaluation, visualization
tests/       testes automáticos do pipeline
reports/     relatório técnico, roteiro do vídeo e passo a passo de Git
images/      gráficos do README e do vídeo
```

## Credenciais

Nenhuma credencial fica no repositório. A chave do Google fica nos Segredos do Databricks (escopo `tech-challenge`).
