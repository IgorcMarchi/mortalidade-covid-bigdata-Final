# Dicionário da camada Gold

Gerado por `spark/gold.py` a partir do schema real das tabelas registradas no banco `dw_mortalidade` do Hive Metastore. Caminho no HDFS: `/datalake/gold/<tabela>`.


## dim_tempo

- **Tipo:** dimensão
- **Grão:** um dia de 2010-01-01 a 2023-12-31, mais o membro -1
- **Linhas:** 5.114
- **Descrição:** Calendário do óbito. Chave no formato AAAAMMDD.

| Coluna | Tipo | Papel | Descrição |
|---|---|---|---|
| `sk_tempo` | int | chave primária (substituta) | Chave substituta (AAAAMMDD); -1 para data não informada |
| `data` | date | atributo | Data do óbito |
| `ano` | smallint | atributo | Ano civil |
| `semestre` | tinyint | atributo | Semestre (1 ou 2) |
| `trimestre` | tinyint | atributo | Trimestre (1 a 4) |
| `mes` | tinyint | atributo | Mês (1 a 12) |
| `nome_mes` | string | atributo | Nome do mês |
| `ano_mes` | date | atributo | Primeiro dia do mês (para séries mensais) |
| `dia` | tinyint | atributo | Dia do mês |
| `dia_semana` | tinyint | atributo | Dia da semana (1 = domingo, 7 = sábado) |
| `nome_dia_semana` | string | atributo | Nome do dia da semana |
| `fim_de_semana` | boolean | atributo | Sábado ou domingo |
| `ano_epidemiologico` | smallint | atributo | Ano epidemiológico (semanas de domingo a sábado) |
| `semana_epidemiologica` | tinyint | atributo | Semana epidemiológica (1 a 53), regra do Ministério da Saúde |
| `periodo` | string | atributo | Pré-pandemia (2010 a 2019), Pandemia (2020 a 2022) ou Pós-período crítico (2023) |
| `linha_base_principal` | boolean | atributo | Ano da linha de base principal do excesso (2015 a 2019) |

## dim_local

- **Tipo:** dimensão
- **Grão:** um município do DATASUS (código de 6 dígitos), mais o membro -1
- **Linhas:** 5.660
- **Descrição:** Geografia: município, UF e região. Usada em dois papéis: residência e ocorrência.

| Coluna | Tipo | Papel | Descrição |
|---|---|---|---|
| `sk_local` | int | chave primária (substituta) | Chave substituta (ordem do código do município: as UFs ficam em faixas contíguas) |
| `cod_municipio` | string | atributo | Código do município no DATASUS (6 dígitos) |
| `cod_municipio_ibge` | string | atributo | Código do município no IBGE (7 dígitos) |
| `nome_municipio` | string | atributo | Nome do município |
| `municipio_ignorado` | boolean | atributo | Código de município ignorado (na UF ou no exterior) |
| `cod_uf` | tinyint | atributo | Código IBGE da UF |
| `uf` | string | atributo | Sigla da UF |
| `uf_nome` | string | atributo | Nome da UF |
| `regiao` | string | atributo | Região |
| `mesorregiao` | string | atributo | Mesorregião do IBGE |
| `microrregiao` | string | atributo | Microrregião do IBGE |
| `capital` | boolean | atributo | Capital da UF |
| `amazonia_legal` | boolean | atributo | Pertence à Amazônia Legal |
| `faixa_fronteira` | boolean | atributo | Pertence à faixa de fronteira |
| `latitude` | double | atributo | Latitude da sede |
| `longitude` | double | atributo | Longitude da sede |
| `area_km2` | double | atributo | Área em km² |
| `fonte` | string | atributo | Origem do cadastro: CADMUN e IBGE, só CADMUN ou só IBGE |

## dim_causa

- **Tipo:** dimensão (mudança lenta do tipo 2)
- **Grão:** um código da CID-10 em cada vigência, mais o membro -1
- **Linhas:** 8.048
- **Descrição:** Causa básica do óbito. O código B34.2 tem duas versões: antes de 2020 é outra infecção por coronavírus (Demais causas); a partir de 2020 é COVID-19.

| Coluna | Tipo | Papel | Descrição |
|---|---|---|---|
| `sk_causa` | int | chave primária (substituta) | Chave substituta |
| `cid` | string | atributo | Código da causa básica (CID-10, até 4 caracteres) |
| `descricao` | string | atributo | Descrição da subcategoria |
| `categoria` | string | atributo | Categoria (3 caracteres) |
| `categoria_descricao` | string | atributo | Descrição da categoria |
| `capitulo` | string | atributo | Capítulo da CID-10 |
| `grupo_causa` | string | atributo | Grande grupo de causa da Parte 1 |
| `covid` | boolean | atributo | Causa básica de COVID-19 (B34.2, U07.1, U07.2, U10.9 a partir de 2020) |
| `causa_materna` | boolean | atributo | Causa obstétrica (capítulo XV, O00 a O99, exceto O96 e O97) |
| `vigencia_inicio` | date | atributo | Início da vigência desta versão do código |
| `vigencia_fim` | date | atributo | Fim da vigência desta versão do código |

## dim_perfil

- **Tipo:** minidimensão
- **Grão:** uma combinação observada dos atributos demográficos, mais o membro -1
- **Linhas:** 7.893
- **Descrição:** Perfil demográfico do falecido. Junta atributos de poucos valores, usados juntos nos filtros.

| Coluna | Tipo | Papel | Descrição |
|---|---|---|---|
| `sk_perfil` | int | chave primária (substituta) | Chave substituta |
| `sexo` | string | atributo | Sexo |
| `faixa_etaria` | string | atributo | Faixa etária quinquenal (a mesma da população do IBGE) |
| `faixa_etaria_ampla` | string | atributo | Faixa etária ampla da Parte 1 |
| `raca_cor` | string | atributo | Raça/cor |
| `escolaridade_anos` | string | atributo | Anos de estudo (campo ESC, existe em todos os anos) |
| `estado_civil` | string | atributo | Estado civil |

## dim_ocorrencia

- **Tipo:** minidimensão
- **Grão:** uma combinação observada dos atributos do atendimento, mais o membro -1
- **Linhas:** 297
- **Descrição:** Circunstâncias do óbito e do atendimento.

| Coluna | Tipo | Papel | Descrição |
|---|---|---|---|
| `sk_ocorrencia` | int | chave primária (substituta) | Chave substituta |
| `local_ocorrencia` | string | atributo | Local de ocorrência do óbito |
| `circunstancia_obito` | string | atributo | Circunstância (mortes por causas externas) |
| `assistencia_medica` | string | atributo | Recebeu assistência médica |
| `necropsia` | string | atributo | Houve necropsia |

## fato_obito

- **Tipo:** fato
- **Grão:** um óbito não fetal declarado no SIM (2010 a 2023)
- **Linhas:** 18.878.605
- **Descrição:** Fato transacional dos óbitos. Particionada por ano e ordenada por município de residência.

| Coluna | Tipo | Papel | Descrição |
|---|---|---|---|
| `id_registro` | bigint | dimensão degenerada | Dimensão degenerada: identificador do registro na Silver |
| `sk_tempo` | int | chave estrangeira | Chave da data do óbito (dim_tempo) |
| `sk_local_residencia` | int | chave estrangeira | Chave do município de residência (dim_local, papel residência) |
| `sk_local_ocorrencia` | int | chave estrangeira | Chave do município de ocorrência (dim_local, papel ocorrência) |
| `sk_causa` | int | chave estrangeira | Chave da causa básica (dim_causa) |
| `sk_perfil` | int | chave estrangeira | Chave do perfil demográfico (dim_perfil) |
| `sk_ocorrencia` | int | chave estrangeira | Chave das circunstâncias (dim_ocorrencia) |
| `idade_anos` | smallint | medida não aditiva | Medida não aditiva: idade ao morrer, em anos (média e mediana; nunca somar) |
| `qtd_obitos` | tinyint | medida aditiva | Medida aditiva: 1 por óbito |
| `obito_covid` | tinyint | medida aditiva | Medida aditiva: 1 se a causa básica é COVID-19 |
| `covid_mencionada` | tinyint | medida aditiva | Medida aditiva: 1 se a COVID-19 aparece em qualquer linha da declaração |
| `ano` | int | partição | Ano do óbito (coluna de partição; repete dim_tempo.ano para a poda de partição) |

## agg_populacao

- **Tipo:** tabela de apoio
- **Grão:** ano, UF, sexo e faixa etária quinquenal
- **Linhas:** 14.364
- **Descrição:** Projeção da População do IBGE (Revisão 2024). Medida semiaditiva: soma entre UFs, sexos e faixas, mas não entre anos.

| Coluna | Tipo | Papel | Descrição |
|---|---|---|---|
| `ano` | smallint | coluna | Ano |
| `uf` | string | coluna | Sigla da UF |
| `regiao` | string | coluna | Região |
| `sexo` | string | coluna | Sexo |
| `faixa_etaria` | string | coluna | Faixa etária quinquenal |
| `faixa_etaria_ampla` | string | coluna | Faixa etária ampla |
| `populacao` | bigint | coluna | População projetada em 1º de julho |

## agg_mensal_uf

- **Tipo:** agregada
- **Grão:** ano, mês, UF de residência, sexo e grupo de causa
- **Linhas:** 70.691
- **Descrição:** Série mensal de óbitos. Base dos filtros do painel (período, UF ou região, grupo de causa).

| Coluna | Tipo | Papel | Descrição |
|---|---|---|---|
| `ano` | int | coluna | Ano |
| `mes` | tinyint | coluna | Mês |
| `ano_mes` | date | coluna | Primeiro dia do mês |
| `uf` | string | coluna | Sigla da UF de residência |
| `regiao` | string | coluna | Região de residência |
| `sexo` | string | coluna | Sexo |
| `grupo_causa` | string | coluna | Grande grupo de causa |
| `obitos` | bigint | coluna | Óbitos (aditiva) |
| `obitos_covid` | bigint | coluna | Óbitos com COVID-19 como causa básica (aditiva) |
| `obitos_covid_mencionada` | bigint | coluna | Óbitos com COVID-19 mencionada (aditiva) |
| `soma_idade` | bigint | coluna | Soma das idades conhecidas (só para recalcular a idade média) |
| `obitos_idade_conhecida` | bigint | coluna | Óbitos com idade conhecida (denominador da idade média) |

## agg_excesso

- **Tipo:** agregada
- **Grão:** linha de base, ano, UF, sexo e faixa etária
- **Linhas:** 49.848
- **Descrição:** Observado e esperado para o excesso de mortalidade (método da Parte 1: taxas da linha de base por UF, sexo e faixa, aplicadas à população do ano; na linha de base principal, corrigidas pela tendência das taxas). O P-score é recalculado em qualquer nível: 100 x (observado - esperado) / esperado.

| Coluna | Tipo | Papel | Descrição |
|---|---|---|---|
| `linha_base` | string | coluna | 2015-2019 com tendência (principal), 2015-2019 sem tendência (sensibilidade) ou 2018-2019 (a da Parte 1, para conferência) |
| `ano` | int | coluna | Ano |
| `uf` | string | coluna | Sigla da UF |
| `regiao` | string | coluna | Região |
| `sexo` | string | coluna | Sexo |
| `faixa_etaria` | string | coluna | Faixa etária quinquenal |
| `faixa_etaria_ampla` | string | coluna | Faixa etária ampla |
| `celula_conhecida` | boolean | coluna | Sexo e faixa etária conhecidos (só essas células têm população e esperado) |
| `observado` | bigint | coluna | Óbitos observados (aditiva) |
| `obitos_covid` | bigint | coluna | Óbitos por COVID-19 (aditiva) |
| `populacao` | bigint | coluna | População da célula (vazia nas células com sexo ou idade ignorados) |
| `obitos_base` | bigint | coluna | Óbitos da célula somados nos anos da linha de base |
| `populacao_base` | bigint | coluna | População da célula somada nos anos da linha de base |
| `fator_tendencia` | double | coluna | exp(b x (ano - ano central da base)), com b = tendência anual do log da taxa do sexo e da faixa no Brasil em 2010-2019; 1 nas linhas de base sem tendência |
| `esperado` | double | coluna | Esperado = taxa da linha de base x fator de tendência x população (para análises por sexo ou idade) |
| `var_esperado` | double | coluna | Variância de Poisson do esperado |
| `esperado_ajustado` | double | coluna | Esperado x fator de ignorados da UF (para análises por Brasil, região ou UF) |
| `var_esperado_ajustada` | double | coluna | Variância do esperado ajustado |

## agg_taxa_padronizada

- **Tipo:** agregada
- **Grão:** ano e nível geográfico (Brasil, região ou UF)
- **Linhas:** 462
- **Descrição:** Taxas por 100 mil habitantes. A padronizada usa o método direto, com a população do Brasil em 2020 por sexo e faixa etária. Taxas não são aditivas.

| Coluna | Tipo | Papel | Descrição |
|---|---|---|---|
| `nivel` | string | coluna | Brasil, Região ou UF |
| `regiao` | string | coluna | Região (Brasil no nível nacional) |
| `uf` | string | coluna | Sigla da UF (vazia nos níveis Brasil e Região) |
| `ano` | int | coluna | Ano |
| `obitos` | bigint | coluna | Óbitos (todos, inclusive sexo ou idade ignorados) |
| `obitos_covid` | bigint | coluna | Óbitos por COVID-19 |
| `populacao` | bigint | coluna | População |
| `taxa_bruta_100k` | double | coluna | Óbitos por 100 mil habitantes |
| `taxa_covid_bruta_100k` | double | coluna | Óbitos por COVID-19 por 100 mil habitantes |
| `taxa_padronizada_100k` | double | coluna | Taxa padronizada por idade e sexo, corrigida pelos ignorados |
| `taxa_covid_padronizada_100k` | double | coluna | Taxa de COVID-19 padronizada por idade e sexo |
| `fator_ignorados` | double | coluna | Óbitos totais / óbitos com sexo e idade conhecidos |

## agg_nascimentos_uf_ano

- **Tipo:** agregada
- **Grão:** ano e UF de residência da mãe
- **Linhas:** 378
- **Descrição:** Cruzamento do SIM com o SINASC: denominadores (nascidos vivos) e numeradores das taxas de mortalidade infantil e materna, e indicadores do nascimento.

| Coluna | Tipo | Papel | Descrição |
|---|---|---|---|
| `ano` | smallint | coluna | Ano |
| `uf` | string | coluna | Sigla da UF de residência |
| `regiao` | string | coluna | Região |
| `nascidos_vivos` | bigint | coluna | Nascidos vivos (SINASC) |
| `nascidos_peso_informado` | bigint | coluna | Nascidos vivos com peso informado |
| `nascidos_baixo_peso` | bigint | coluna | Nascidos com menos de 2.500 g |
| `nascidos_gestacao_informada` | bigint | coluna | Nascidos vivos com duração da gestação informada |
| `nascidos_prematuros` | bigint | coluna | Nascidos com menos de 37 semanas |
| `partos_informados` | bigint | coluna | Nascidos vivos com tipo de parto informado |
| `partos_cesareos` | bigint | coluna | Nascidos de parto cesáreo |
| `nascidos_maes_adolescentes` | bigint | coluna | Nascidos de mães com menos de 20 anos |
| `obitos_infantis` | bigint | coluna | Óbitos com menos de 1 ano de idade (SIM) |
| `obitos_maternos` | bigint | coluna | Óbitos de mulheres por causa obstétrica (SIM) |
| `taxa_mortalidade_infantil` | double | coluna | Óbitos infantis por mil nascidos vivos |
| `razao_mortalidade_materna` | double | coluna | Óbitos maternos por 100 mil nascidos vivos |
| `pct_baixo_peso` | double | coluna | Percentual de baixo peso entre os nascidos com peso informado |
| `pct_prematuros` | double | coluna | Percentual de prematuros entre os nascidos com gestação informada |
| `pct_cesareas` | double | coluna | Percentual de cesáreas entre os partos informados |
