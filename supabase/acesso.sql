-- =====================================================================================================
-- Usuário somente leitura do painel (executado por supabase/carga.py)
--
-- {SENHA} é trocada pela senha gerada na carga e gravada só no .env (SUPABASE_DB_URL_LEITURA).
-- Pelo pooler do Supabase, o usuário se conecta como painel_leitura.<referência do projeto>.
-- =====================================================================================================

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'painel_leitura') THEN
        CREATE ROLE painel_leitura LOGIN;
    END IF;
END
$$;
-- Um papel novo já nasce sem SUPERUSER, CREATEDB e CREATEROLE (e só um superusuário pode citar SUPERUSER)
ALTER ROLE painel_leitura WITH LOGIN PASSWORD '{SENHA}';

-- Toda transação desse usuário é somente leitura, e consultas longas são interrompidas
ALTER ROLE painel_leitura SET default_transaction_read_only = on;
ALTER ROLE painel_leitura SET statement_timeout = '60s';

-- Só leitura no esquema dw: uso do esquema e SELECT em tabelas e visões (inclusive as materializadas)
REVOKE ALL ON SCHEMA public FROM painel_leitura;
GRANT USAGE ON SCHEMA dw TO painel_leitura;
GRANT SELECT ON ALL TABLES IN SCHEMA dw TO painel_leitura;
ALTER DEFAULT PRIVILEGES IN SCHEMA dw GRANT SELECT ON TABLES TO painel_leitura;
