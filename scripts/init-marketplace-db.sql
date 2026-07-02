-- Executado automaticamente pelo container do PostgreSQL
-- (/docker-entrypoint-initdb.d) apenas na primeira inicialização do volume.
--
-- Cria o banco ANALÍTICO do marketplace (separado do metadado do Airflow) e as
-- 3 tabelas de destino. As tabelas são criadas AQUI (e não pelas tasks) para
-- evitar corrida de CREATE TABLE quando as 3 cargas rodam em paralelo nos workers.
CREATE DATABASE marketplace;

\connect marketplace

CREATE TABLE IF NOT EXISTS users (
    id          INTEGER     PRIMARY KEY,
    data        JSONB       NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS products (
    id          INTEGER     PRIMARY KEY,
    data        JSONB       NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS carts (
    id          INTEGER     PRIMARY KEY,
    data        JSONB       NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
