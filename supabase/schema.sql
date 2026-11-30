-- =====================================================================================================
-- Esquema estrela da Gold no Supabase (PostgreSQL 17), esquema dw
--
-- Dimensões completas, fato com o recorte (óbitos de residentes no Amazonas e em Sergipe, 2010 a 2023)
-- e as agregadas completas da Gold. Executado por supabase/carga.py, que carrega os dados em seguida
-- (primeiro as dimensões, depois a fato e as agregadas) e só então cria os índices e as visões.
-- Recria o esquema do zero: tudo o que estiver em dw é apagado.
-- =====================================================================================================

DROP SCHEMA IF EXISTS dw CASCADE;
CREATE SCHEMA dw;
COMMENT ON SCHEMA dw IS 'Data warehouse da mortalidade no Brasil (SIM, SINASC e IBGE, 2010 a 2023): esquema estrela da Gold';

-- ----------------------------------------------------------------------------- dimensões
CREATE TABLE dw.dim_tempo (
    sk_tempo              integer PRIMARY KEY,          -- AAAAMMDD; -1 = não informado
    data                  date,
    ano                   smallint,
    semestre              smallint,
    trimestre             smallint,
    mes                   smallint,
    nome_mes              text,
    ano_mes               date,
    dia                   smallint,
    dia_semana            smallint,
    nome_dia_semana       text,
    fim_de_semana         boolean,
    ano_epidemiologico    smallint,
    semana_epidemiologica smallint,
    periodo               text,
    linha_base_principal  boolean
);

CREATE TABLE dw.dim_local (
    sk_local           integer PRIMARY KEY,
    cod_municipio      text,
    cod_municipio_ibge text,
    nome_municipio     text,
    municipio_ignorado boolean,
    cod_uf             smallint,
    uf                 text,
    uf_nome            text,
    regiao             text,
    mesorregiao        text,
    microrregiao       text,
    capital            boolean,
    amazonia_legal     boolean,
    faixa_fronteira    boolean,
    latitude           numeric(9, 6),
    longitude          numeric(9, 6),
    area_km2           numeric(12, 3),
    fonte              text
);

CREATE TABLE dw.dim_causa (
    sk_causa            integer PRIMARY KEY,
    cid                 text,
    descricao           text,
    categoria           text,
    categoria_descricao text,
    capitulo            text,
    grupo_causa         text,
    covid               boolean,
    causa_materna       boolean,
    vigencia_inicio     date,
    vigencia_fim        date
);

CREATE TABLE dw.dim_perfil (
    sk_perfil          integer PRIMARY KEY,
    sexo               text,
    faixa_etaria       text,
    faixa_etaria_ampla text,
    raca_cor           text,
    escolaridade_anos  text,
    estado_civil       text
);

CREATE TABLE dw.dim_ocorrencia (
    sk_ocorrencia       integer PRIMARY KEY,
    local_ocorrencia    text,
    circunstancia_obito text,
    assistencia_medica  text,
    necropsia           text
);

-- ----------------------------------------------------------------------------- fato (recorte)
CREATE TABLE dw.fato_obito (
    id_registro         bigint   PRIMARY KEY,           -- dimensão degenerada
    sk_tempo            integer  NOT NULL REFERENCES dw.dim_tempo (sk_tempo),
    sk_local_residencia integer  NOT NULL REFERENCES dw.dim_local (sk_local),
    sk_local_ocorrencia integer  NOT NULL REFERENCES dw.dim_local (sk_local),
    sk_causa            integer  NOT NULL REFERENCES dw.dim_causa (sk_causa),
    sk_perfil           integer  NOT NULL REFERENCES dw.dim_perfil (sk_perfil),
    sk_ocorrencia       integer  NOT NULL REFERENCES dw.dim_ocorrencia (sk_ocorrencia),
    idade_anos          smallint,                       -- medida não aditiva
    qtd_obitos          smallint NOT NULL,              -- medidas aditivas
    obito_covid         smallint NOT NULL,
    covid_mencionada    smallint NOT NULL,
    ano                 smallint NOT NULL
);
COMMENT ON TABLE dw.fato_obito IS 'Um óbito não fetal. Recorte: residentes no Amazonas e em Sergipe, 2010 a 2023';

-- ----------------------------------------------------------------------------- agregadas (completas)
CREATE TABLE dw.agg_populacao (
    ano                smallint,
    uf                 text,
    regiao             text,
    sexo               text,
    faixa_etaria       text,
    faixa_etaria_ampla text,
    populacao          bigint,
    PRIMARY KEY (ano, uf, sexo, faixa_etaria)
);

CREATE TABLE dw.agg_mensal_uf (
    ano                     smallint,
    mes                     smallint,
    ano_mes                 date,
    uf                      text,
    regiao                  text,
    sexo                    text,
    grupo_causa             text,
    obitos                  bigint,
    obitos_covid            bigint,
    obitos_covid_mencionada bigint,
    soma_idade              bigint,
    obitos_idade_conhecida  bigint,
    PRIMARY KEY (ano, mes, uf, sexo, grupo_causa)
);

CREATE TABLE dw.agg_excesso (
    linha_base            text,
    ano                   smallint,
    uf                    text,
    regiao                text,
    sexo                  text,
    faixa_etaria          text,
    faixa_etaria_ampla    text,
    celula_conhecida      boolean,
    observado             bigint,
    obitos_covid          bigint,
    populacao             bigint,
    obitos_base           bigint,
    populacao_base        bigint,
    fator_tendencia       double precision,
    esperado              double precision,
    var_esperado          double precision,
    esperado_ajustado     double precision,
    var_esperado_ajustada double precision,
    PRIMARY KEY (linha_base, ano, uf, sexo, faixa_etaria)
);

CREATE TABLE dw.agg_taxa_padronizada (
    nivel                       text,
    regiao                      text,
    uf                          text,                   -- vazio nos níveis Brasil e Região
    ano                         smallint,
    obitos                      bigint,
    obitos_covid                bigint,
    populacao                   bigint,
    taxa_bruta_100k             numeric(12, 4),
    taxa_covid_bruta_100k       numeric(12, 4),
    taxa_padronizada_100k       numeric(12, 4),
    taxa_covid_padronizada_100k numeric(12, 4),
    fator_ignorados             numeric(10, 6),
    UNIQUE NULLS NOT DISTINCT (nivel, regiao, uf, ano)
);

CREATE TABLE dw.agg_nascimentos_uf_ano (
    ano                         smallint,
    uf                          text,
    regiao                      text,
    nascidos_vivos              bigint,
    nascidos_peso_informado     bigint,
    nascidos_baixo_peso         bigint,
    nascidos_gestacao_informada bigint,
    nascidos_prematuros         bigint,
    partos_informados           bigint,
    partos_cesareos             bigint,
    nascidos_maes_adolescentes  bigint,
    obitos_infantis             bigint,
    obitos_maternos             bigint,
    taxa_mortalidade_infantil   numeric(10, 2),
    razao_mortalidade_materna   numeric(10, 1),
    pct_baixo_peso              numeric(6, 2),
    pct_prematuros              numeric(6, 2),
    pct_cesareas                numeric(6, 2),
    PRIMARY KEY (ano, uf)
);

-- ----------------------------------------------------------------------------- índices (criados depois da carga)
-- @indices
-- Chaves estrangeiras da fato (o PostgreSQL não indexa FKs sozinho)
CREATE INDEX ix_fato_sk_tempo            ON dw.fato_obito (sk_tempo);
CREATE INDEX ix_fato_sk_local_residencia ON dw.fato_obito (sk_local_residencia);
CREATE INDEX ix_fato_sk_local_ocorrencia ON dw.fato_obito (sk_local_ocorrencia);
CREATE INDEX ix_fato_sk_causa            ON dw.fato_obito (sk_causa);
CREATE INDEX ix_fato_sk_perfil           ON dw.fato_obito (sk_perfil);
CREATE INDEX ix_fato_sk_ocorrencia       ON dw.fato_obito (sk_ocorrencia);
-- Filtros mais usados: ano (e ano com município de residência, para os filtros por UF do painel)
CREATE INDEX ix_fato_ano_residencia      ON dw.fato_obito (ano, sk_local_residencia);
CREATE INDEX ix_dim_local_uf             ON dw.dim_local (uf);
CREATE INDEX ix_dim_tempo_ano            ON dw.dim_tempo (ano);
CREATE INDEX ix_dim_causa_grupo          ON dw.dim_causa (grupo_causa);
-- Agregadas: filtros por período, UF e categoria (os três filtros do painel)
CREATE INDEX ix_mensal_uf_grupo          ON dw.agg_mensal_uf (uf, grupo_causa, ano);
CREATE INDEX ix_excesso_ano_uf           ON dw.agg_excesso (ano, uf);
CREATE INDEX ix_taxa_nivel_ano           ON dw.agg_taxa_padronizada (nivel, ano);
