-- ============================================================
-- Monitoring Layer
-- ============================================================
--
-- pipeline_metrics:
-- Armazena informações sobre a execução das etapas
-- da pipeline (Landing, Bronze, Silver e Gold).
--
-- data_quality_metrics:
-- Armazena indicadores de qualidade dos dados
-- calculados durante a camada Silver.
--
-- ============================================================

-- ============================================================
-- Monitoring Tables
-- ============================================================

CREATE TABLE IF NOT EXISTS ifood_case.pipeline_metrics (

    execution_time TIMESTAMP,

    stage STRING,

    records_read BIGINT,

    records_written BIGINT,

    status STRING,

    execution_time_seconds DOUBLE

);

-- ============================================================
-- Data Quality Metrics
-- ============================================================

CREATE TABLE IF NOT EXISTS ifood_case.data_quality_metrics (

    execution_time TIMESTAMP,

    rule_name STRING,

    failed_records BIGINT,

    success_rate DOUBLE

);

