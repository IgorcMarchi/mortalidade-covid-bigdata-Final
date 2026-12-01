# Mortalidade no Brasil durante a pandemia de COVID-19: Big Data com Spark e Hadoop

Continuação (Parte 2) do projeto [mortalidade-covid-brasil](https://github.com/IgorcMarchi/mortalidade-covid-brasil), que fez a coleta, a EDA, a limpeza e a análise do SIM/DATASUS de 2018 a 2023 com pandas e DuckDB.

Nesta parte, a base é ampliada e levada para um cluster Hadoop (HDFS + YARN) com Spark em Docker Compose, organizada nas camadas Bronze, Silver e Gold no HDFS, modelada como data warehouse, publicada no Supabase (PostgreSQL) e no MongoDB Atlas e consumida por um painel em Streamlit. Por fim, as tecnologias das duas partes são comparadas em testes de desempenho.

**Painel publicado (Streamlit Community Cloud):** https://mortalidade-covid-bigdata-final-2xhxtaute3kfen45wiy5yy.streamlit.app

**Pergunta central:** para esta base e estas consultas, quando vale a pena usar processamento distribuído, e qual modelo de armazenamento, relacional ou de documentos, serve melhor ao consumo analítico?

> **Situação atual:** Etapas 1 (ambiente e ingestão na Bronze), 2 (processamento com Spark e camada Silver), 3 (data warehouse na camada Gold), 4 (Supabase e MongoDB Atlas), 5 (testes de desempenho) e 6 (visualizações e painel em Streamlit) concluídas, com o relatório integrado das Partes 1 e 2 (`Relatorio_Partes_1_e_2_Mortalidade_COVID_Igor_Marchi`).

## Base de dados

| Fonte | Conteúdo | Período | Linhas |
|---|---|---|---|
| DATASUS, SIM (pasta `DORES`) | declarações de óbito por UF de residência (CID-10) | 2010 a 2023 | 18.878.605 |
| DATASUS, SINASC (pasta `DNRES`) | declarações de nascido vivo por UF de residência | 2010 a 2023 | 39.663.928 |
| IBGE, Projeções da População (Revisão 2024) | população por UF, sexo e grupo quinquenal | 2010 a 2023 | denominador das taxas |
| IBGE, API de localidades e DATASUS `CADMUN.DBF` | municípios, UFs e regiões | | dimensão geográfica |

Total na Bronze: **58.542.533 linhas** (o enunciado exige no mínimo 50 milhões).

## Estrutura do repositório

```
├── docker-compose.yml       # cluster: NameNode, ResourceManager, 2 workers, Spark History Server, Jupyter
├── docker/                  # imagem única do cluster (Dockerfile), configuração do Hadoop e do Spark
├── hdfs/
│   ├── ingestao_bronze.py   # download do DATASUS/IBGE e gravação da Bronze no HDFS, por ano
│   ├── manifesto_ingestao.csv
│   ├── fsck_bronze.txt      # saída do hdfs fsck da Bronze
│   ├── fsck_silver.txt      # saída do hdfs fsck da Silver
│   └── fsck_gold.txt        # saída do hdfs fsck da Gold
├── spark/
│   ├── comum.py             # sessão Spark, caminhos do HDFS e utilidades
│   ├── esquemas.py          # schemas explícitos (StructType) da Bronze
│   ├── silver.py            # job Bronze -> Silver (óbitos, nascimentos, população e municípios)
│   └── gold.py              # job Silver -> Gold (esquema estrela, agregadas, catálogo e dicionário)
├── warehouse/
│   ├── modelo_dimensional.dbml  # diagrama do modelo dimensional (dbdiagram.io) e a imagem .png
│   ├── dicionario_gold.md       # dicionário da Gold (também em .csv), gerado pelo job
│   ├── catalogo.sql             # registro da Gold no Hive Metastore, gerado pelo job
│   └── consultas.sql            # as 10 consultas analíticas em Spark SQL
├── supabase/
│   ├── schema.sql           # DDL do esquema estrela no esquema dw (tabelas e índices)
│   ├── visoes.sql           # visões materializadas equivalentes às agregadas da Gold
│   ├── acesso.sql           # usuário somente leitura do painel
│   ├── carga.py             # carga via COPY (dimensões, fato do recorte, agregadas)
│   └── consultas.sql        # as 10 consultas portadas para o PostgreSQL
├── mongodb/
│   ├── carga.py             # modelo de documentos, carga com insert_many, validador e índices
│   └── pipelines.py         # as 10 consultas como pipelines de agregação
├── app/
│   ├── streamlit_app.py     # painel: Supabase ou MongoDB, 3 filtros no banco, 3 abas, tempo de cada consulta
│   ├── fontes.py            # as consultas do painel em SQL e em pipelines (filtros dentro da consulta)
│   ├── desempenho.py        # preparação de benchmarks/resultados.csv para os gráficos
│   ├── dados/ufs_br.geojson # limites das UFs (IBGE, malha mínima) para o mapa
│   └── requirements.txt     # dependências do painel (Streamlit Community Cloud)
├── .streamlit/              # config.toml (tema) e secrets.toml.example (o secrets.toml real não vai para o Git)
├── benchmarks/
│   ├── executar.py          # os 12 experimentos (E1 a E12), com o protocolo do enunciado
│   ├── comum.py             # resultados.csv, vigia de memória e tempo, métricas do Spark
│   ├── tarefas.py           # tarefas T1 e T2 em pandas, Polars, DuckDB e Spark
│   ├── processo_local.py    # uma execução local num processo novo
│   ├── consultas_silver.sql # as consultas da fato reescritas sobre a Silver (E5)
│   ├── consultas_painel.py  # consultas seletivas do painel nas três tecnologias (E12)
│   ├── hardware.json        # configuração de hardware e software dos testes
│   └── resultados.csv       # uma linha por execução
├── src/                     # módulos da Parte 1 (configuração, coleta, DBF, IBGE, gráficos), servico.py (recorte e conexões)
│                            # e consultas.py (as 10 consultas nas três tecnologias e a comparação dos resultados)
├── referencias_parte1/      # tabelas da Parte 1 usadas nas validações (contagens, log de limpeza, excesso e taxas)
├── notebooks/
│   ├── 00_parte1_revisada.ipynb  # Parte 1 revisada: as 6 perguntas refeitas com a Gold da Parte 2
│   ├── 01_ingestao.ipynb    # Etapa 1: ambiente, ingestão, volume, fsck e contas em nuvem
│   ├── 02_silver.ipynb      # Etapa 2: schema explícito x inferência, Silver, validação, joins, partição, explain
│   ├── 03_gold.ipynb        # Etapa 3: esquema estrela, chaves, medidas, catálogo, agregadas e as 10 consultas
│   ├── 04_supabase_mongodb.ipynb  # Etapa 4: recorte, Supabase, MongoDB Atlas, validação e comparação dos modelos
│   ├── 05_benchmarks.ipynb  # Etapa 5: plano, protocolo e resultados dos testes de desempenho
│   └── 06_visualizacoes.ipynb  # Etapa 6: 7 visualizações analíticas e 5 de desempenho
├── reports/                 # gráficos (figures/) e tabelas (tables/) gerados pelos notebooks
├── logs/                    # logs de ingestão e log de decisões da Silver (silver_log.csv)
└── .env.example             # modelo das credenciais do Supabase e do MongoDB Atlas (sem credenciais reais)
```

## Como subir o ambiente e executar

Pré-requisitos: Docker Desktop (no Windows, com WSL2) e cerca de 12 GB de memória para o Docker. No Windows, o arquivo `%USERPROFILE%\.wslconfig` usado foi:

```ini
[wsl2]
memory=12GB
processors=16
swap=8GB
```

```bash
# 1. Cluster (a primeira construção da imagem leva alguns minutos)
docker compose up -d --build

# 2. Ingestão da Bronze no HDFS (baixa cerca de 3 GB do DATASUS na primeira vez, cerca de 1 hora; depois só confere)
docker compose exec jupyter python hdfs/ingestao_bronze.py tudo

# 3. Silver no HDFS (cerca de 35 minutos neste cluster; "spark/silver.py 2021" testa com um ano só, em /tmp)
docker compose exec jupyter spark-submit spark/silver.py

# 4. Gold no HDFS e no Hive Metastore (cerca de 90 segundos; "spark/gold.py catalogo" só refaz o catálogo e o dicionário)
docker compose exec jupyter spark-submit spark/gold.py

# 5. Camada de serviço (precisa do .env preenchido): Supabase em cerca de 1 minuto, MongoDB Atlas em cerca de 8
docker compose exec jupyter python supabase/carga.py
docker compose exec jupyter python mongodb/carga.py

# 6. Testes de desempenho (cerca de 45 minutos; grava benchmarks/resultados.csv)
docker compose exec jupyter python benchmarks/executar.py --refazer --reescrever-dados

# 7. Notebooks: abrir http://localhost:8888 ou executar pela linha de comando
docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace notebooks/00_parte1_revisada.ipynb
docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace notebooks/01_ingestao.ipynb
docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=3600 notebooks/02_silver.ipynb
docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=3600 notebooks/03_gold.ipynb
docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=3600 notebooks/04_supabase_mongodb.ipynb
docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace notebooks/05_benchmarks.ipynb
docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace notebooks/06_visualizacoes.ipynb

# 8. Painel (precisa de .streamlit/secrets.toml, copiado de .streamlit/secrets.toml.example): http://localhost:8501
docker compose exec jupyter streamlit run app/streamlit_app.py --server.port 8501 --server.address 0.0.0.0

# Parar (os dados do HDFS ficam nos volumes do Docker) ou apagar tudo, inclusive o HDFS
docker compose stop
docker compose down -v
```

Os notebooks 02 e 03 reaproveitam a Silver e a Gold se elas já existirem no HDFS (para reconstruir dentro deles, defina `RECONSTRUIR_SILVER=1` ou `RECONSTRUIR_GOLD=1`). O catálogo da Gold usa o Hive Metastore embutido do Spark (Derby), guardado no volume `metastore` do contêiner `jupyter`; o Derby aceita uma sessão por vez, então feche o notebook 03 antes de rodar `spark/gold.py` pela linha de comando.

As credenciais do Supabase e do MongoDB Atlas ficam em `.env` (copie de `.env.example`). O arquivo é lido pelo contêiner `jupyter` e não vai para o Git. A carga do Supabase cria o usuário somente leitura e grava a URL dele no `.env`. O notebook 04 reaproveita os dados já carregados (para recarregar dentro dele, defina `RECARREGAR_SUPABASE=1` ou `RECARREGAR_MONGODB=1`).

| Interface | Endereço |
|---|---|
| JupyterLab (driver do Spark) | http://localhost:8888 |
| HDFS NameNode | http://localhost:9870 |
| YARN ResourceManager | http://localhost:8088 |
| Spark History Server | http://localhost:18080 |
| Spark UI (aplicação ativa) | http://localhost:4040 |
| Painel Streamlit (quando rodando) | http://localhost:8501 |

### Configuração do cluster

| Contêiner | Serviços | Recursos |
|---|---|---|
| `namenode` | HDFS NameNode | heap de 512 MB |
| `resourcemanager` | YARN ResourceManager | heap de 512 MB |
| `worker1`, `worker2` | DataNode + NodeManager | 3,5 GB e 6 núcleos virtuais para o YARN, cada um |
| `historyserver` | Spark History Server | 256 MB |
| `jupyter` | driver do Spark (modo cliente no YARN) + JupyterLab | driver com 2 GB |

Versões: Hadoop 3.4.2, Spark 3.5.9, Java 11 (Temurin) e Python 3.11, numa imagem única para todos os nós. HDFS com replicação 2 e blocos de 128 MB. Máquina usada: Intel Core i7-12700 (12 núcleos, 20 threads) e 16 GB de RAM.

## Camada Silver (Etapa 2)

| Tabela | Grão | Linhas | Como foi escrita |
|---|---|---|---|
| `/datalake/silver/obitos` | um óbito (SIM) | 18.878.605 | DataFrame API, regras do log de limpeza da Parte 1 |
| `/datalake/silver/nascimentos` | um nascido vivo (SINASC) | 39.663.928 | Spark SQL, regras novas no mesmo espírito da Parte 1 |
| `/datalake/silver/populacao` | ano x UF x sexo x faixa etária | | Projeção do IBGE, Revisão 2024 |
| `/datalake/silver/municipios` | um município | | CADMUN (DATASUS) unida à lista do IBGE |

- Bronze lida com **schema explícito** (`spark/esquemas.py`): a inferência padrão perde colunas que surgiram depois de 2010, e a inferência com `mergeSchema` acerta, mas leva cerca de 2 vezes mais para montar o DataFrame.
- Partição por **ano**, com os registros ordenados por UF dentro de cada arquivo e row groups de 16 MB: o filtro por ano poda partições, e o filtro por UF pula os row groups cujas estatísticas mínimo e máximo não incluem a UF.
- Cada regra está em `logs/silver_log.csv`, com os registros afetados no total e só em 2018 a 2023. Nesse período, o SIM tratado no Spark é **idêntico** ao da Parte 1 em linhas, COVID, idade e sexo ignorados e em cada regra do log.

## Camada Gold e data warehouse (Etapa 3)

Processo de negócio: o registro de óbitos no SIM. Grão da fato: **um óbito não fetal declarado** (18.878.605 linhas, uma por óbito da Silver). As tabelas ficam em `/datalake/gold` e no banco `dw_mortalidade` do Hive Metastore, como tabelas externas. O dicionário completo está em [warehouse/dicionario_gold.md](warehouse/dicionario_gold.md), e o diagrama em [warehouse/modelo_dimensional.dbml](warehouse/modelo_dimensional.dbml).

| Tabela | Tipo | Grão | Linhas |
|---|---|---|---|
| `fato_obito` | fato (particionada por ano) | um óbito | 18.878.605 |
| `dim_tempo` | dimensão de tempo | um dia, com semana epidemiológica e período | 5.114 |
| `dim_local` | dimensão geográfica (papéis: residência e ocorrência) | um município, com UF e região | 5.660 |
| `dim_causa` | dimensão de mudança lenta do tipo 2 | um código da CID-10 em cada vigência (B34.2 muda em 2020) | 8.048 |
| `dim_perfil` | minidimensão | sexo, faixa etária, raça/cor, escolaridade e estado civil | 7.893 |
| `dim_ocorrencia` | minidimensão | local, circunstância, assistência médica e necropsia | 297 |
| `agg_mensal_uf` | agregada | ano, mês, UF, sexo e grupo de causa | 70.691 |
| `agg_excesso` | agregada | linha de base, ano, UF, sexo e faixa etária | 49.848 |
| `agg_taxa_padronizada` | agregada | ano e nível (Brasil, região e UF) | 462 |
| `agg_nascimentos_uf_ano` | agregada (SIM com SINASC) | ano e UF | 378 |
| `agg_populacao` | apoio (IBGE) | ano, UF, sexo e faixa etária | 14.364 |

- **Chaves substitutas** determinísticas e membro -1 ("Não informado") em todas as dimensões; nenhuma chave da fato fica sem par.
- **Medidas:** aditivas na fato (`qtd_obitos`, `obito_covid`, `covid_mencionada`), não aditiva (`idade_anos`) e semiaditiva (população). As agregadas guardam numerador e denominador, para que as taxas sejam recalculadas em qualquer recorte.
- **Excesso de mortalidade:** linha de base principal com as taxas de 2015 a 2019 por UF, sexo e faixa etária, corrigidas pela tendência de queda das taxas estimada em 2010 a 2019. Com a linha de base 2018 a 2019, a Gold reproduz exatamente as tabelas da Parte 1.
- **10 consultas analíticas** em [warehouse/consultas.sql](warehouse/consultas.sql): as 6 perguntas da Parte 1 e 4 novas (ondas mensais, mortalidade materna com o SINASC, local do óbito, desigualdade por raça/cor e escolaridade).

## Camada de serviço: Supabase e MongoDB Atlas (Etapa 4)

Os planos gratuitos não comportam a fato inteira (meta de cerca de 400 MB por serviço). Os dois bancos recebem as **dimensões e as agregadas completas** e o **mesmo recorte da fato: os óbitos de residentes no Amazonas e em Sergipe, de 2010 a 2023** (441.256 linhas, 2,3% da fato). São a UF de maior e a de menor excesso de mortalidade na pandemia, com a série completa e números reais. O limite que define o tamanho do recorte é o do Atlas: cada documento tem cerca de 770 bytes.

| | Supabase (PostgreSQL 17) | MongoDB Atlas (M0, MongoDB 8.0) |
|---|---|---|
| Região | us-west-2 (São Paulo indisponível) | sa-east-1 (São Paulo) |
| Modelo | esquema estrela no esquema `dw`: chaves primárias e estrangeiras, 13 índices, 4 visões materializadas | coleção `obitos` com as dimensões embutidas; dimensões referenciadas; coleções de agregados; validador `$jsonSchema` |
| Carga | COPY com psycopg: 60 s | `insert_many` em lotes de 10 mil: 444 s |
| Tamanho | 110 MB de 500 MB | 378 MB de 512 MB (dados e índices) |
| Acesso do painel | usuário `painel_leitura`, só SELECT e transações somente leitura | usuário `painel`, `readAnyDatabase` |
| Consultas | as 10 em `supabase/consultas.sql`, com `EXPLAIN ANALYZE` | as 10 em `mongodb/pipelines.py`, com `explain()` |

As 10 consultas dão **os mesmos números** no Spark SQL (com o mesmo recorte), no Supabase e no MongoDB Atlas (`reports/tables/p2_validacao_tres_tecnologias.csv`). A comparação dos três modelos está em `reports/tables/p2_comparacao_modelos.csv` e na seção 5 do notebook 04.

## Testes de desempenho (Etapa 5)

Doze experimentos, cada configuração executada 6 vezes (a primeira, fria, à parte; mediana e desvio das outras 5), com memória, CPU, tarefas, shuffle, bytes lidos, latência de rede e tempo no servidor. Ferramentas de nó único com vigia de 6 GB e 30 minutos; falhas registradas como resultado. Tudo em `benchmarks/resultados.csv` (734 execuções) e no notebook 05.

| Experimento | Principal resultado |
|---|---|
| E1 e E2: volume (pandas, Polars, DuckDB, Spark local e no cluster) | Nenhuma falha; mesmo resultado nas cinco. Base inteira: DuckDB 0,15 s (T1) e 1,4 s (T2); Spark no cluster cerca de 1 s e 4 s, com custo fixo de cerca de 0,8 s |
| E3: executores | Speedup de 2,2 com 3 executores na tarefa pesada; a tarefa leve não escala (custo fixo) |
| E4: formatos | Parquet zstd 13 vezes menor que o CSV e 38 vezes menor que o JSON, e 25 vezes mais rápido de ler que o CSV |
| E5: Silver contra Gold | Silver mais rápida em 4 de 5 consultas no Spark (colunar); Gold 2 vezes mais rápida na consulta que junta municípios |
| E6, E7, E8 | Partição e ordenação: 33 a 38 vezes menos bytes lidos; cache sem ganho; broadcast 4,3 vezes mais rápido |
| E9 a E12: Spark SQL, Supabase e MongoDB | Latência de 224 ms (Supabase) e 20 ms (Atlas); PostgreSQL o mais rápido no servidor; MongoDB o mais rápido no cliente nas consultas seletivas; as 13 consultas dão o mesmo resultado nas três |

## Visualizações e painel (Etapa 6)

O notebook 06 tem **7 visualizações analíticas**, todas a partir da Gold:
- série mensal de 2010 a 2023;
- **mapa coroplético** da taxa padronizada por UF;
- mapa de calor do P-score por UF e ano;
- mortalidade materna e infantil (SIM com SINASC);
- excesso por idade e sexo;
- desigualdade por raça/cor e escolaridade;
- uma **visualização interativa** em Plotly (`reports/figures/p2_06_a7_interativo.html`).

E **5 visualizações de desempenho**:
- tempo por tecnologia e volume, em escala log;
- speedup;
- tamanho por formato;
- Silver contra Gold;
- Spark SQL contra Supabase e MongoDB.

Os títulos trazem a conclusão, calculada a partir dos dados; os eixos têm unidade e há fonte no rodapé. A paleta é validada para daltonismo, e cada tecnologia tem sempre a mesma cor.

O **painel** (`app/streamlit_app.py`) atende aos seis requisitos do enunciado:

| Requisito | Como foi feito |
|---|---|
| Duas fontes com seletor | Supabase (PostgreSQL) ou MongoDB Atlas na barra lateral; os números são iguais nas duas (conferido com o `AppTest` do Streamlit) |
| 3 filtros aplicados no banco | Período, UF ou região e grupo de causa, enviados como parâmetros do SQL ou estágio `$match` do pipeline |
| 3 abas | Visão geral (`st.metric` e série mensal), Análises (mapa, excesso por ano e por idade, principais causas na fato com `$lookup`) e Desempenho (gráficos de `benchmarks/resultados.csv` e as consultas da sessão) |
| Tempo e fonte de cada consulta | Legenda sob cada gráfico, indicando se o resultado veio do banco ou do cache |
| Cache | `st.cache_data(ttl=600)` nas consultas e `st.cache_resource` nas conexões |
| Credenciais | `st.secrets` (`.streamlit/secrets.toml`, no `.gitignore`), só com os usuários somente leitura |

**Painel publicado:** https://mortalidade-covid-bigdata-final-2xhxtaute3kfen45wiy5yy.streamlit.app

**Publicação no Streamlit Community Cloud:**
1. No MongoDB Atlas, em *Network Access*, libere o acesso de qualquer IP (`0.0.0.0/0`). Os servidores do Community Cloud não têm IP fixo; o painel usa só o usuário de leitura.
2. Em https://share.streamlit.io, entre com o GitHub e use *Create app*: repositório `mortalidade-covid-bigdata-Final`, branch `main`, arquivo `app/streamlit_app.py`.
3. Em *Advanced settings*, escolha o Python 3.11 e cole em *Secrets* o conteúdo do `.streamlit/secrets.toml`, com os usuários de leitura.

**Reserva para a demonstração ao vivo (Ngrok):**
1. Rode o painel no contêiner (comando 8 acima).
2. No Windows, com o Ngrok instalado e autenticado, rode `ngrok http 8501` e use o link que ele mostrar.

O Supabase gratuito pausa depois de 7 dias sem uso. Abra o painel na véspera da apresentação.

## Relatório e Parte 1 revisada

- **Relatório integrado das Partes 1 e 2:** `Relatorio_Partes_1_e_2_Mortalidade_COVID_Igor_Marchi` (Word e PDF), com as 11 seções pedidas pelo enunciado em 13 páginas, mais os anexos.
- **Parte 1 revisada:** `notebooks/00_parte1_revisada.ipynb` refaz as 6 perguntas da Parte 1 com a Gold da Parte 2. Confirmam-se o ano com mais óbitos (2021), a participação da COVID e a faixa de 40 a 59 anos como a mais afetada. Com a linha de base com tendência:
  - o excesso de 2020 a 2022 sobe de 16,1% para 17,2%;
  - o Norte passa o Centro-Oeste como região mais atingida;
  - 2023 passa de 1,2% abaixo para 1,3% acima do esperado.
