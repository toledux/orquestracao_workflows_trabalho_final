-- Banco separado para metadados do Prefect
CREATE DATABASE prefect;

-- Camada Bronze: metadados de paises (bruto)
CREATE TABLE IF NOT EXISTS bronze_worldbank_countries (
    country_iso3    TEXT PRIMARY KEY,
    payload         JSONB NOT NULL,
    run_id          TEXT NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Camada Bronze: indicadores macroeconomicos (bruto exatamente como retornado pela API v2)
CREATE TABLE IF NOT EXISTS bronze_worldbank_raw (
    country_iso3    TEXT NOT NULL,
    indicator_code  TEXT NOT NULL,
    year            INTEGER NOT NULL,
    payload         JSONB NOT NULL,
    run_id          TEXT NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (country_iso3, indicator_code, year)
);

-- Camada Silver: indicadores limpos, tipados, sem nulos e enriquecidos com metadados do pais
CREATE TABLE IF NOT EXISTS silver_macro_indicators (
    country_iso3    TEXT NOT NULL,
    country_name    TEXT NOT NULL,
    region          TEXT,
    income_level    TEXT,
    indicator_code  TEXT NOT NULL,
    indicator_name  TEXT NOT NULL,
    year            INTEGER NOT NULL,
    value           DOUBLE PRECISION NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (country_iso3, indicator_code, year)
);

-- Camada Gold: metricas analiticas derivadas por pais (YoY % para niveis e p.p. para taxas)
CREATE TABLE IF NOT EXISTS gold_macro_metrics (
    country_iso3        TEXT NOT NULL,
    country_name        TEXT NOT NULL,
    region              TEXT,
    income_level        TEXT,
    indicator_code      TEXT NOT NULL,
    indicator_name      TEXT NOT NULL,
    year                INTEGER NOT NULL,
    value               DOUBLE PRECISION NOT NULL,
    yoy_change_pct      DOUBLE PRECISION,
    yoy_change_pp       DOUBLE PRECISION,
    computed_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (country_iso3, indicator_code, year)
);

-- Camada Gold: resumo agregado por regiao, indicador e ano
CREATE TABLE IF NOT EXISTS gold_regional_summary (
    region              TEXT NOT NULL,
    indicator_code      TEXT NOT NULL,
    indicator_name      TEXT NOT NULL,
    year                INTEGER NOT NULL,
    countries_count     INTEGER NOT NULL,
    avg_value           DOUBLE PRECISION,
    min_value           DOUBLE PRECISION,
    max_value           DOUBLE PRECISION,
    avg_yoy_change_pct  DOUBLE PRECISION,
    avg_yoy_change_pp   DOUBLE PRECISION,
    computed_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (region, indicator_code, year)
);

-- Tabela de auditoria e observabilidade de execucoes
CREATE TABLE IF NOT EXISTS pipeline_audit_log (
    id              SERIAL PRIMARY KEY,
    run_id          TEXT NOT NULL,
    flow_name       TEXT NOT NULL,
    stage           TEXT NOT NULL,
    date_range      TEXT NOT NULL,
    status          TEXT NOT NULL,
    records_count   INTEGER NOT NULL DEFAULT 0,
    details         TEXT,
    logged_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
