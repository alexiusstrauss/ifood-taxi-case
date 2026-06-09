# Arquitetura da Solução

## Visão Geral

A solução foi desenvolvida utilizando Databricks Community Edition, PySpark e SQL, seguindo o padrão de arquitetura Medalhão (Medallion Architecture).

O fluxo é composto por ingestão, tratamento, qualidade, consumo analítico e monitoramento dos dados.

## Fluxo de Dados

text Arquivos Parquet         ↓      Landing         ↓       Bronze         ↓       Silver         ↓        Gold         ↓  Analytics Views         ↓    Dashboards 

## Camadas

### Landing

Armazena os arquivos parquet originais utilizados no desafio.

### Bronze

Camada responsável pela padronização inicial dos dados.

Tabela:

- bronze_yellow_taxi

### Silver

Camada responsável pela aplicação das regras de qualidade.

Tabela:

- silver_yellow_taxi

Validações aplicadas:

- Datas obrigatórias
- Valores monetários válidos
- Distâncias válidas
- Quantidade de passageiros válida

### Gold

Camada de consumo analítico.

Tabela:

- gold_fact_taxi_trip

## Analytics

Views criadas para consumo de negócio:

- vw_monthly_revenue
- vw_trip_metrics_by_hour
- vw_payment_analysis
- vw_top_routes

## Monitoramento

Tabelas de observabilidade:

- pipeline_metrics
- data_quality_metrics

## Orquestração

A execução da pipeline é realizada pelo notebook:

- orchestration/pipeline_runner

Fluxo executado:

1. Ingestion
2. Bronze
3. Silver
4. Gold
5. Analytics

## Dashboards

Foram criados dois dashboards:

### Business Analytics Dashboard

Indicadores de negócio:

- Receita
- Volume de viagens
- Formas de pagamento
- Rotas

### Platform Health Dashboard

Indicadores operacionais:

- Qualidade dos dados
- Volumetria por camada
- Execução da pipeline
- Taxa de sucesso
