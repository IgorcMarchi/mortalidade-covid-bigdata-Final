-- =====================================================================================================
-- As 5 consultas da fato (C2, C3, C7, C9 e C10) reescritas sobre a Silver de óbitos (Spark SQL), para o
-- experimento E5 (Silver contra Gold). Mesmas perguntas e mesmas colunas de warehouse/consultas.sql.
--
-- Na Silver tudo está numa tabela larga (47 colunas, com textos repetidos em cada linha): não há joins
-- com dimensões, mas cada consulta lê colunas de texto em vez de chaves inteiras. A C9 precisa juntar a
-- tabela de municípios para saber se o município é "ignorado" (na Gold isso está na dim_local).
-- Tabelas: obitos e municipios (visões temporárias sobre /datalake/silver).
-- =====================================================================================================

-- C2 | Ranking dos anos pelo total de óbitos e variação em relação ao ano anterior | Silver
SELECT ano,
       COUNT(*)                                      AS obitos,
       RANK() OVER (ORDER BY COUNT(*) DESC)          AS posicao,
       ROUND(100.0 * (COUNT(*) - LAG(COUNT(*)) OVER (ORDER BY ano))
             / LAG(COUNT(*)) OVER (ORDER BY ano), 2) AS variacao_pct_ano_anterior
FROM obitos
GROUP BY ano
ORDER BY ano;

-- C3 | Participação da COVID-19 no total de óbitos (causa básica e menção na declaração) | Silver
SELECT ano,
       COUNT(*)                                                              AS obitos,
       SUM(CAST(covid_causa_basica AS INT))                                  AS obitos_covid,
       ROUND(100.0 * SUM(CAST(covid_causa_basica AS INT)) / COUNT(*), 2)     AS pct_covid_causa_basica,
       SUM(CAST(covid_mencionada AS INT))                                    AS obitos_covid_mencionada,
       ROUND(100.0 * SUM(CAST(covid_mencionada AS INT)) / COUNT(*), 2)       AS pct_covid_mencionada
FROM obitos
WHERE ano >= 2020
GROUP BY ano
ORDER BY ano;

-- C7 | Série mensal de 2010 a 2023: média móvel de 12 meses e os meses de pico | Silver
WITH mensal AS (
    SELECT ano_mes, ano, mes, COUNT(*) AS obitos, SUM(CAST(covid_causa_basica AS INT)) AS obitos_covid
    FROM obitos
    GROUP BY ano_mes, ano, mes
)
SELECT ano_mes, ano, mes, obitos, obitos_covid,
       ROUND(AVG(obitos) OVER (ORDER BY ano_mes ROWS BETWEEN 11 PRECEDING AND CURRENT ROW), 0) AS media_movel_12m,
       RANK() OVER (ORDER BY obitos DESC)                                                      AS posicao_pico
FROM mensal
ORDER BY ano_mes;

-- C9 | A pandemia mudou o local do óbito e o óbito fora do município de residência? | Silver
SELECT o.periodo,
       o.local_ocorrencia,
       COUNT(*)                                                                         AS obitos,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY o.periodo), 2)         AS pct_no_periodo,
       ROUND(100.0 * SUM(CASE WHEN substring(o.cod_mun_ocorrencia, 1, 6) <> substring(o.cod_mun_residencia, 1, 6)
                               AND mr.situacao <> 'IGNOR' AND mo.situacao <> 'IGNOR'
                              THEN 1 ELSE 0 END) / COUNT(*), 2)                         AS pct_fora_municipio_residencia
FROM obitos o
LEFT JOIN municipios mr ON mr.cod_municipio = substring(o.cod_mun_residencia, 1, 6)
LEFT JOIN municipios mo ON mo.cod_municipio = substring(o.cod_mun_ocorrencia, 1, 6)
GROUP BY o.periodo, o.local_ocorrencia
ORDER BY o.periodo, obitos DESC;

-- C10 | COVID-19 por raça/cor e escolaridade (2020-2022): participação e idade média ao morrer | Silver
SELECT CASE WHEN GROUPING(raca_cor) = 0 THEN 'Raça/cor' ELSE 'Escolaridade' END              AS dimensao,
       COALESCE(raca_cor, escolaridade_anos)                                                  AS categoria,
       COUNT(*)                                                                               AS obitos,
       SUM(CAST(covid_causa_basica AS INT))                                                   AS obitos_covid,
       ROUND(100.0 * SUM(CAST(covid_causa_basica AS INT)) / COUNT(*), 2)                      AS pct_covid_nos_obitos,
       ROUND(AVG(CASE WHEN covid_causa_basica THEN idade_anos END), 1)                        AS idade_media_covid,
       ROUND(AVG(CASE WHEN NOT covid_causa_basica THEN idade_anos END), 1)                    AS idade_media_outras_causas
FROM obitos
WHERE ano BETWEEN 2020 AND 2022
GROUP BY GROUPING SETS ((raca_cor), (escolaridade_anos))
ORDER BY dimensao DESC, categoria;
