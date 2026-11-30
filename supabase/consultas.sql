-- =====================================================================================================
-- As 10 consultas analíticas portadas para o PostgreSQL (Supabase, esquema dw)
--
-- Mesmas perguntas e mesmas colunas de warehouse/consultas.sql (Spark SQL). Diferenças do porte:
--   * ROUND(valor, casas) só existe para numeric no PostgreSQL: valores double precision recebem ::numeric;
--   * as tabelas são qualificadas pelo esquema (SET search_path abaixo);
--   * o resto (CTEs, janelas, GROUPING SETS, CASE) é SQL padrão e não mudou.
-- C1, C4, C5, C6 e C8 usam as agregadas completas: os números são os mesmos da Gold inteira.
-- C2, C3, C7, C9 e C10 usam a fato, que no Supabase tem o recorte (Amazonas e Sergipe, 2010 a 2023).
-- Cada bloco começa com "-- Cn | título | origem" e termina em ponto e vírgula.
-- =====================================================================================================
SET search_path TO dw;

-- C1 | Excesso de mortalidade no Brasil por ano, com intervalo de 95% (linha de base 2015-2019 com tendência) | Parte 1, pergunta 1
SELECT ano,
       SUM(observado)                                                                   AS observado,
       ROUND(SUM(esperado_ajustado)::numeric, 0)                                        AS esperado,
       ROUND((SUM(observado) - SUM(esperado_ajustado))::numeric, 0)                     AS excesso,
       ROUND((100 * (SUM(observado) - SUM(esperado_ajustado)) / SUM(esperado_ajustado))::numeric, 2) AS p_score,
       ROUND((100 * (SUM(observado) - SUM(esperado_ajustado)
                     - 1.959964 * SQRT(SUM(observado) + SUM(var_esperado_ajustada))) / SUM(esperado_ajustado))::numeric, 2) AS p_score_ic95_inf,
       ROUND((100 * (SUM(observado) - SUM(esperado_ajustado)
                     + 1.959964 * SQRT(SUM(observado) + SUM(var_esperado_ajustada))) / SUM(esperado_ajustado))::numeric, 2) AS p_score_ic95_sup
FROM agg_excesso
WHERE linha_base = '2015-2019 com tendência'
GROUP BY ano
ORDER BY ano;

-- C2 | Ranking dos anos pelo total de óbitos e variação em relação ao ano anterior | Parte 1, pergunta 2
SELECT t.ano,
       SUM(f.qtd_obitos)                                       AS obitos,
       RANK() OVER (ORDER BY SUM(f.qtd_obitos) DESC)           AS posicao,
       ROUND(100.0 * (SUM(f.qtd_obitos) - LAG(SUM(f.qtd_obitos)) OVER (ORDER BY t.ano))
             / LAG(SUM(f.qtd_obitos)) OVER (ORDER BY t.ano), 2) AS variacao_pct_ano_anterior
FROM fato_obito f
JOIN dim_tempo t ON t.sk_tempo = f.sk_tempo
GROUP BY t.ano
ORDER BY t.ano;

-- C3 | Participação da COVID-19 no total de óbitos (causa básica e menção na declaração) | Parte 1, pergunta 3
SELECT t.ano,
       SUM(f.qtd_obitos)                                              AS obitos,
       SUM(f.obito_covid)                                             AS obitos_covid,
       ROUND(100.0 * SUM(f.obito_covid) / SUM(f.qtd_obitos), 2)       AS pct_covid_causa_basica,
       SUM(f.covid_mencionada)                                        AS obitos_covid_mencionada,
       ROUND(100.0 * SUM(f.covid_mencionada) / SUM(f.qtd_obitos), 2)  AS pct_covid_mencionada
FROM fato_obito f
JOIN dim_tempo t ON t.sk_tempo = f.sk_tempo
WHERE t.ano >= 2020
GROUP BY t.ano
ORDER BY t.ano;

-- C4 | UFs e regiões com os maiores P-scores na pandemia (2020-2022), com ranking nacional e regional | Parte 1, pergunta 4
WITH por_uf AS (
    SELECT uf, regiao, SUM(observado) AS obs, SUM(esperado_ajustado) AS esp
    FROM agg_excesso
    WHERE linha_base = '2015-2019 com tendência' AND ano BETWEEN 2020 AND 2022
    GROUP BY uf, regiao
)
SELECT uf, regiao,
       obs                                                                        AS observado,
       ROUND(esp::numeric, 0)                                                     AS esperado,
       ROUND((100 * (obs - esp) / esp)::numeric, 2)                               AS p_score,
       RANK() OVER (ORDER BY (obs - esp) / esp DESC)                              AS posicao_brasil,
       RANK() OVER (PARTITION BY regiao ORDER BY (obs - esp) / esp DESC)          AS posicao_regiao,
       ROUND((100 * SUM(obs - esp) OVER (PARTITION BY regiao) / SUM(esp) OVER (PARTITION BY regiao))::numeric, 2) AS p_score_regiao
FROM por_uf
ORDER BY posicao_brasil;

-- C5 | Excesso de mortalidade por faixa etária na pandemia (2020-2022) | Parte 1, pergunta 5
SELECT faixa_etaria_ampla,
       SUM(observado)                                                          AS observado,
       ROUND(SUM(esperado)::numeric, 0)                                        AS esperado,
       ROUND((SUM(observado) - SUM(esperado))::numeric, 0)                     AS excesso,
       ROUND((100 * (SUM(observado) - SUM(esperado)) / SUM(esperado))::numeric, 2) AS p_score,
       SUM(obitos_covid)                                                       AS obitos_covid
FROM agg_excesso
WHERE linha_base = '2015-2019 com tendência' AND ano BETWEEN 2020 AND 2022 AND celula_conhecida
GROUP BY faixa_etaria_ampla
ORDER BY faixa_etaria_ampla;

-- C6 | Em 2023 a mortalidade voltou ao nível esperado? P-score com intervalo e taxa padronizada contra 2019 | Parte 1, pergunta 6
WITH exc AS (
    SELECT regiao, SUM(observado) AS obs, SUM(esperado_ajustado) AS esp, SUM(var_esperado_ajustada) AS var_esp
    FROM agg_excesso
    WHERE linha_base = '2015-2019 com tendência' AND ano = 2023
    GROUP BY regiao
    UNION ALL
    SELECT 'Brasil', SUM(observado), SUM(esperado_ajustado), SUM(var_esperado_ajustada)
    FROM agg_excesso
    WHERE linha_base = '2015-2019 com tendência' AND ano = 2023
),
tp AS (
    SELECT regiao,
           MAX(CASE WHEN ano = 2023 THEN taxa_padronizada_100k END) AS tp_2023,
           MAX(CASE WHEN ano = 2019 THEN taxa_padronizada_100k END) AS tp_2019
    FROM agg_taxa_padronizada
    WHERE nivel IN ('Brasil', 'Região')
    GROUP BY regiao
)
SELECT e.regiao,
       e.obs                                                                                 AS observado_2023,
       ROUND(e.esp::numeric, 0)                                                              AS esperado_2023,
       ROUND((100 * (e.obs - e.esp) / e.esp)::numeric, 2)                                    AS p_score,
       ROUND((100 * (e.obs - e.esp - 1.959964 * SQRT(e.obs + e.var_esp)) / e.esp)::numeric, 2) AS p_score_ic95_inf,
       ROUND((100 * (e.obs - e.esp + 1.959964 * SQRT(e.obs + e.var_esp)) / e.esp)::numeric, 2) AS p_score_ic95_sup,
       CASE WHEN e.obs - e.esp - 1.959964 * SQRT(e.obs + e.var_esp) > 0 THEN 'acima do esperado'
            WHEN e.obs - e.esp + 1.959964 * SQRT(e.obs + e.var_esp) < 0 THEN 'abaixo do esperado'
            ELSE 'dentro do esperado' END                                                    AS situacao,
       ROUND(tp.tp_2023, 1)                                                                  AS taxa_padronizada_2023,
       ROUND(tp.tp_2019, 1)                                                                  AS taxa_padronizada_2019,
       ROUND(100 * (tp.tp_2023 / tp.tp_2019 - 1), 2)                                         AS variacao_pct_taxa_padronizada_vs_2019
FROM exc e
JOIN tp ON tp.regiao = e.regiao
ORDER BY CASE WHEN e.regiao = 'Brasil' THEN 0 ELSE 1 END, e.regiao;

-- C7 | Série mensal de 2010 a 2023: média móvel de 12 meses e os meses de pico (as ondas) | nova
WITH mensal AS (
    SELECT t.ano_mes, t.ano, t.mes,
           SUM(f.qtd_obitos)  AS obitos,
           SUM(f.obito_covid) AS obitos_covid
    FROM fato_obito f
    JOIN dim_tempo t ON t.sk_tempo = f.sk_tempo
    GROUP BY t.ano_mes, t.ano, t.mes
)
SELECT ano_mes, ano, mes, obitos, obitos_covid,
       ROUND(AVG(obitos) OVER (ORDER BY ano_mes ROWS BETWEEN 11 PRECEDING AND CURRENT ROW), 0) AS media_movel_12m,
       RANK() OVER (ORDER BY obitos DESC)                                                      AS posicao_pico
FROM mensal
ORDER BY ano_mes;

-- C8 | Mortalidade materna e infantil por região e ano (SIM cruzado com o SINASC) | nova
SELECT ano, regiao,
       SUM(nascidos_vivos)                                                AS nascidos_vivos,
       SUM(obitos_maternos)                                               AS obitos_maternos,
       ROUND(100000.0 * SUM(obitos_maternos) / SUM(nascidos_vivos), 1)    AS razao_mortalidade_materna,
       SUM(obitos_infantis)                                               AS obitos_infantis,
       ROUND(1000.0 * SUM(obitos_infantis) / SUM(nascidos_vivos), 2)      AS taxa_mortalidade_infantil
FROM agg_nascimentos_uf_ano
WHERE regiao IS NOT NULL
GROUP BY ano, regiao
ORDER BY regiao, ano;

-- C9 | A pandemia mudou o local do óbito e o óbito fora do município de residência? | nova
SELECT t.periodo,
       o.local_ocorrencia,
       SUM(f.qtd_obitos)                                                                    AS obitos,
       ROUND(100.0 * SUM(f.qtd_obitos) / SUM(SUM(f.qtd_obitos)) OVER (PARTITION BY t.periodo), 2) AS pct_no_periodo,
       ROUND(100.0 * SUM(CASE WHEN f.sk_local_ocorrencia <> f.sk_local_residencia
                               AND NOT lr.municipio_ignorado AND NOT lo.municipio_ignorado
                              THEN f.qtd_obitos ELSE 0 END) / SUM(f.qtd_obitos), 2)         AS pct_fora_municipio_residencia
FROM fato_obito f
JOIN dim_tempo t       ON t.sk_tempo = f.sk_tempo
JOIN dim_ocorrencia o  ON o.sk_ocorrencia = f.sk_ocorrencia
JOIN dim_local lr      ON lr.sk_local = f.sk_local_residencia
JOIN dim_local lo      ON lo.sk_local = f.sk_local_ocorrencia
GROUP BY t.periodo, o.local_ocorrencia
ORDER BY t.periodo, obitos DESC;

-- C10 | COVID-19 por raça/cor e escolaridade (2020-2022): participação e idade média ao morrer | nova
SELECT CASE WHEN GROUPING(p.raca_cor) = 0 THEN 'Raça/cor' ELSE 'Escolaridade' END       AS dimensao,
       COALESCE(p.raca_cor, p.escolaridade_anos)                                         AS categoria,
       SUM(f.qtd_obitos)                                                                 AS obitos,
       SUM(f.obito_covid)                                                                AS obitos_covid,
       ROUND(100.0 * SUM(f.obito_covid) / SUM(f.qtd_obitos), 2)                          AS pct_covid_nos_obitos,
       ROUND(AVG(CASE WHEN f.obito_covid = 1 THEN f.idade_anos END), 1)                  AS idade_media_covid,
       ROUND(AVG(CASE WHEN f.obito_covid = 0 THEN f.idade_anos END), 1)                  AS idade_media_outras_causas
FROM fato_obito f
JOIN dim_tempo t  ON t.sk_tempo = f.sk_tempo
JOIN dim_perfil p ON p.sk_perfil = f.sk_perfil
WHERE t.ano BETWEEN 2020 AND 2022
GROUP BY GROUPING SETS ((p.raca_cor), (p.escolaridade_anos))
ORDER BY dimensao DESC, categoria;
