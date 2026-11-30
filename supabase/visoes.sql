-- =====================================================================================================
-- Visões materializadas equivalentes às agregadas da Gold, calculadas no PostgreSQL a partir da fato
--
-- As agregadas da Gold foram carregadas completas (dw.agg_*). As visões abaixo refazem os mesmos
-- indicadores a partir da fato e das dimensões do Supabase; como a fato tem só o recorte (Amazonas e
-- Sergipe), cada visão precisa ser igual à agregada da Gold filtrada nessas duas UFs. Essa igualdade é
-- conferida no notebook 04. Para atualizar depois de uma nova carga: REFRESH MATERIALIZED VIEW dw.<visão>.
-- =====================================================================================================

-- Equivalente a dw.agg_mensal_uf: óbitos por ano, mês, UF de residência, sexo e grupo de causa
CREATE MATERIALIZED VIEW dw.mv_mensal_uf AS
SELECT f.ano, t.mes, t.ano_mes, l.uf, l.regiao, p.sexo, c.grupo_causa,
       SUM(f.qtd_obitos)::bigint       AS obitos,
       SUM(f.obito_covid)::bigint      AS obitos_covid,
       SUM(f.covid_mencionada)::bigint AS obitos_covid_mencionada,
       SUM(f.idade_anos)::bigint       AS soma_idade,
       COUNT(f.idade_anos)::bigint     AS obitos_idade_conhecida
FROM dw.fato_obito f
JOIN dw.dim_tempo t  ON t.sk_tempo = f.sk_tempo
JOIN dw.dim_local l  ON l.sk_local = f.sk_local_residencia
JOIN dw.dim_perfil p ON p.sk_perfil = f.sk_perfil
JOIN dw.dim_causa c  ON c.sk_causa = f.sk_causa
GROUP BY f.ano, t.mes, t.ano_mes, l.uf, l.regiao, p.sexo, c.grupo_causa;
CREATE UNIQUE INDEX ux_mv_mensal_uf ON dw.mv_mensal_uf (ano, mes, uf, sexo, grupo_causa);

-- Equivalente ao numerador de dw.agg_excesso: óbitos observados por ano, UF, sexo e faixa etária
CREATE MATERIALIZED VIEW dw.mv_observado_celulas AS
SELECT f.ano, l.uf, l.regiao, p.sexo, p.faixa_etaria, p.faixa_etaria_ampla,
       SUM(f.qtd_obitos)::bigint  AS observado,
       SUM(f.obito_covid)::bigint AS obitos_covid
FROM dw.fato_obito f
JOIN dw.dim_local l  ON l.sk_local = f.sk_local_residencia
JOIN dw.dim_perfil p ON p.sk_perfil = f.sk_perfil
GROUP BY f.ano, l.uf, l.regiao, p.sexo, p.faixa_etaria, p.faixa_etaria_ampla;
CREATE UNIQUE INDEX ux_mv_observado_celulas ON dw.mv_observado_celulas (ano, uf, sexo, faixa_etaria);

-- Equivalente às taxas brutas de dw.agg_taxa_padronizada (nível UF): óbitos, população e taxa por 100 mil
CREATE MATERIALIZED VIEW dw.mv_taxa_uf_ano AS
WITH obitos AS (
    SELECT f.ano, l.uf, SUM(f.qtd_obitos) AS obitos, SUM(f.obito_covid) AS obitos_covid
    FROM dw.fato_obito f
    JOIN dw.dim_local l ON l.sk_local = f.sk_local_residencia
    GROUP BY f.ano, l.uf
), populacao AS (
    SELECT ano, uf, SUM(populacao) AS populacao FROM dw.agg_populacao GROUP BY ano, uf
)
SELECT o.ano, o.uf,
       o.obitos::bigint                                         AS obitos,
       o.obitos_covid::bigint                                   AS obitos_covid,
       p.populacao::bigint                                      AS populacao,
       ROUND(100000.0 * o.obitos / p.populacao, 4)              AS taxa_bruta_100k,
       ROUND(100000.0 * o.obitos_covid / p.populacao, 4)        AS taxa_covid_bruta_100k
FROM obitos o
JOIN populacao p ON p.ano = o.ano AND p.uf = o.uf;
CREATE UNIQUE INDEX ux_mv_taxa_uf_ano ON dw.mv_taxa_uf_ano (ano, uf);

-- Equivalente a dw.agg_nascimentos_uf_ano: óbitos infantis e maternos (fato) sobre os nascidos vivos
CREATE MATERIALIZED VIEW dw.mv_mortalidade_infantil_materna AS
WITH obitos AS (
    SELECT f.ano, l.uf,
           SUM(CASE WHEN f.idade_anos = 0 THEN f.qtd_obitos ELSE 0 END)                         AS obitos_infantis,
           SUM(CASE WHEN c.causa_materna AND p.sexo = 'Feminino' THEN f.qtd_obitos ELSE 0 END)   AS obitos_maternos
    FROM dw.fato_obito f
    JOIN dw.dim_local l  ON l.sk_local = f.sk_local_residencia
    JOIN dw.dim_causa c  ON c.sk_causa = f.sk_causa
    JOIN dw.dim_perfil p ON p.sk_perfil = f.sk_perfil
    GROUP BY f.ano, l.uf
)
SELECT o.ano, o.uf, n.nascidos_vivos,
       o.obitos_infantis::bigint                                         AS obitos_infantis,
       o.obitos_maternos::bigint                                         AS obitos_maternos,
       ROUND(1000.0 * o.obitos_infantis / n.nascidos_vivos, 2)           AS taxa_mortalidade_infantil,
       ROUND(100000.0 * o.obitos_maternos / n.nascidos_vivos, 1)         AS razao_mortalidade_materna
FROM obitos o
JOIN dw.agg_nascimentos_uf_ano n ON n.ano = o.ano AND n.uf = o.uf;
CREATE UNIQUE INDEX ux_mv_mortalidade_infantil_materna ON dw.mv_mortalidade_infantil_materna (ano, uf);
