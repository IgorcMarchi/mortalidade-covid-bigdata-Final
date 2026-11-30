# Mortalidade no Brasil durante a pandemia de COVID-19: Big Data com Spark e Hadoop

Continuação (Parte 2) do projeto [mortalidade-covid-brasil](https://github.com/IgorcMarchi/mortalidade-covid-brasil), que fez a coleta, a EDA, a limpeza e a análise do SIM/DATASUS de 2018 a 2023 com pandas e DuckDB.

Nesta parte, a base é ampliada e levada para um cluster Hadoop (HDFS + YARN) com Spark em Docker Compose, organizada nas camadas Bronze, Silver e Gold no HDFS, modelada como data warehouse, publicada no Supabase (PostgreSQL) e no MongoDB Atlas e consumida por um painel em Streamlit. Por fim, as tecnologias das duas partes são comparadas em testes de desempenho.

**Pergunta central:** para esta base e estas consultas, quando vale a pena usar processamento distribuído, e qual modelo de armazenamento, relacional ou de documentos, serve melhor ao consumo analítico?

> **Situação atual:** Etapas 1 (ambiente e ingestão na Bronze) e 2 (processamento com Spark e camada Silver) concluídas. As próximas são Gold, Supabase e MongoDB Atlas, testes de desempenho, visualizações e painel, e o relatório.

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
│   └── fsck_silver.txt      # saída do hdfs fsck da Silver
├── spark/
│   ├── comum.py             # sessão Spark, caminhos do HDFS e utilidades
│   ├── esquemas.py          # schemas explícitos (StructType) da Bronze
│   └── silver.py            # job Bronze -> Silver (óbitos, nascimentos, população e municípios)
├── src/                     # módulos reaproveitados da Parte 1 (configuração, coleta do FTP, leitor de DBF, IBGE, estilo dos gráficos)
├── referencias_parte1/      # contagens da Parte 1 usadas nas validações (manifesto, log de limpeza, validação)
├── notebooks/
│   ├── 01_ingestao.ipynb    # Etapa 1: ambiente, ingestão, volume, fsck e contas em nuvem
│   └── 02_silver.ipynb      # Etapa 2: schema explícito x inferência, Silver, validação, joins, partição, explain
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

# 4. Notebooks: abrir http://localhost:8888 ou executar pela linha de comando
docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace notebooks/01_ingestao.ipynb
docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=3600 notebooks/02_silver.ipynb

# Parar (os dados do HDFS ficam nos volumes do Docker) ou apagar tudo, inclusive o HDFS
docker compose stop
docker compose down -v
```

O notebook 02 reaproveita a Silver se ela já existir no HDFS (para reconstruir dentro dele, defina `RECONSTRUIR_SILVER=1`).

As credenciais do Supabase e do MongoDB Atlas ficam em `.env` (copie de `.env.example`). O arquivo é lido pelo contêiner `jupyter` e não vai para o Git.

| Interface | Endereço |
|---|---|
| JupyterLab (driver do Spark) | http://localhost:8888 |
| HDFS NameNode | http://localhost:9870 |
| YARN ResourceManager | http://localhost:8088 |
| Spark History Server | http://localhost:18080 |
| Spark UI (aplicação ativa) | http://localhost:4040 |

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

- Bronze lida com **schema explícito** (`spark/esquemas.py`): a inferência padrão perde colunas que surgiram depois de 2010, e a inferência com `mergeSchema` esbarra em `contador` e `CONTADOR`.
- Partição por **ano**, com os registros ordenados por UF dentro de cada arquivo e row groups de 16 MB: o filtro por ano poda partições, e o filtro por UF pula os row groups cujas estatísticas mínimo e máximo não incluem a UF.
- Cada regra está em `logs/silver_log.csv`, com os registros afetados no total e só em 2018 a 2023. Nesse período, o SIM tratado no Spark é **idêntico** ao da Parte 1 em linhas, COVID, idade e sexo ignorados e em cada regra do log.
