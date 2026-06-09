# iFood - Data Engineering Technical Challenge

## Objetivo

Este projeto foi desenvolvido como solução para o desafio técnico de Engenharia de Dados utilizando Databricks, PySpark e SQL.

O objetivo é realizar a ingestão dos dados de Yellow Taxi NYC, aplicar transformações e regras de qualidade, disponibilizar os dados para consumo analítico e responder às perguntas de negócio propostas no desafio.

---

# Tecnologias Utilizadas

- Databricks Community Edition
- PySpark
- Spark SQL
- Delta Lake
- GitHub

---

Para facilitar a execução do MVP na Databricks Community Edition, os arquivos Parquet usados no desafio foram incluídos neste repositório.

Se preferir rodar em outro ambiente, a pipeline aceita apontar para dados externos (por exemplo, um bucket S3). Ajuste os caminhos e parâmetros nos notebooks em `orchestration/pipeline_runner` conforme necessário.

# Arquitetura da Solução

A solução foi implementada seguindo o padrão Medallion Architecture.

text Arquivos Parquet         ↓      Landing         ↓       Bronze         ↓       Silver         ↓        Gold         ↓  Analytics Views         ↓    Dashboards 

## Landing

Armazena os arquivos parquet originais utilizados no desafio.

## Bronze

Responsável pela padronização inicial dos dados ingeridos.

Tabela:

- landing_yellow_taxi
- bronze_yellow_taxi

## Silver

Responsável pela aplicação das regras de qualidade dos dados.

Tabela:

- silver_yellow_taxi

Validações aplicadas:

- Pickup datetime obrigatório
- Dropoff datetime obrigatório
- Passenger count maior que zero
- Trip distance maior que zero
- Total amount maior ou igual a zero

## Gold

Camada responsável por disponibilizar os dados tratados para consumo analítico.

Tabela:

- gold_fact_taxi_trip

Esta tabela serve como fonte para a camada de Analytics, onde são criadas views especializadas para consultas de negócio e visualizações em dashboards.

---

# Qualidade dos Dados

A camada Silver implementa validações para garantir a confiabilidade dos dados consumidos.

## Resultado da execução

| Métrica | Valor |
|----------|----------|
| Registros Originais | 16.186.386 |
| Registros Válidos | 15.611.222 |
| Registros Removidos | 575.164 |
| Taxa de Sucesso | 96,45% |

---

# Monitoramento

Foram implementadas tabelas de observabilidade da plataforma.

## pipeline_metrics

Monitora:

- Stage executado
- Registros lidos
- Registros gravados
- Status da execução
- Tempo de execução

## data_quality_metrics

Monitora:

- Regra aplicada
- Registros removidos
- Taxa de sucesso

---

# Camada Analítica

Foram criadas views para facilitar o consumo dos dados.

## Views

- `vw_monthly_revenue`: Receita mensal, quantidade de viagens e ticket médio.
- `vw_trip_metrics_by_hour`: Volume de viagens e duração média por hora.
- `vw_avg_passengers_may_by_hour`: Média de passageiros por hora considerando apenas o mês de Maio de 2023.
- `vw_payment_analysis`: Receita por forma de pagamento.
- `vw_top_routes`: Principais rotas por volume de viagens e receita.
- `vw_pipeline_health`: Indicadores operacionais da pipeline.
- `vw_data_quality_summary`: Indicadores de qualidade dos dados.

---

# Dashboards

## Business Analytics Dashboard

Dashboard executivo contendo:

- Total Revenue
- Total Trips
- Monthly Revenue
- Trips by Hour
- Revenue by Payment Type
- Top Routes

## Platform Health Dashboard

Dashboard operacional contendo:

- Success Rate
- Pipeline Volume by Layer
- Pipeline Executions
- Data Quality Summary

---

# Business Analytics Dashboard

![Business Dashboard](screenshots/evidencias-databricks-06.png)

# Platform Health Dashboard

![Platform Dashboard](screenshots/evidencias-databricks-09.png)

# Orquestração

A execução completa da pipeline é orquestrada pelo notebook:

orchestration/pipeline_runner

Como executar (Databricks):
- Abra o notebook `orchestration/pipeline_runner` no seu workspace Databricks.
- Ajuste os parâmetros (caminhos, mount points ou variáveis) conforme seu ambiente.
- Execute as células na ordem ou utilize a célula de controle para rodar todas as etapas automaticamente.

Fluxo da pipeline:

Ingestão → Bronze → Silver → Gold → Analytics

Observações:
- As etapas registram métricas em tabelas de monitoramento para observabilidade da execução.
- Para execução local, aponte os caminhos do notebook para a pasta `landing/` contendo os arquivos Parquet inclusos neste repositório.

---

# Estrutura do Projeto

Segue a estrutura do repositório:

```
ifood-taxi-case/
├── analytics/
├── documentation/
│   ├── adr/
│   ├── architecture.md
│   ├── catalog.md
│   └── diagrams/
├── monitoring/
├── orchestration/
├── pipeline/
├── sql/
├── views/
├── screenshots/
└── README.md
```

---

# Respostas ao Desafio

Abaixo estão as respostas das duas perguntas do desafio, organizadas de forma objetiva e fácil de consultar.

## Pergunta 1

### Qual a média de valor total (total_amount) recebido em um mês considerando todos os yellow táxis da frota?

Fonte: `vw_monthly_revenue`

Consulta utilizada:

```sql
SELECT
    pickup_month,
    avg_ticket
FROM workspace.ifood_case.vw_monthly_revenue
WHERE pickup_month BETWEEN 1 AND 5
ORDER BY pickup_month;
```

### Resultado

| Mês | Média de total_amount |
|------|------:|
| Janeiro | 27.40 |
| Fevereiro | 27.31 |
| Março | 28.23 |
| Abril | 28.72 |
| Maio | 29.38 |

## Pergunta 2

### Qual a média de passageiros por hora do dia no mês de Maio considerando todos os táxis da frota?

Fonte: `vw_avg_passengers_may_by_hour`

Consulta utilizada:

```sql
SELECT *
FROM workspace.ifood_case.vw_avg_passengers_may_by_hour
ORDER BY pickup_hour;
```

### Resultado

| Hora | Média de passageiros |
|------|------:|
| 00 | 1.41 |
| 01 | 1.42 |
| 02 | 1.44 |
| 03 | 1.44 |
| 04 | 1.39 |
| 05 | 1.27 |
| 06 | 1.23 |
| 07 | 1.25 |
| 08 | 1.27 |
| 09 | 1.28 |
| 10 | 1.32 |
| 11 | 1.33 |
| 12 | 1.35 |
| 13 | 1.36 |
| 14 | 1.36 |
| 15 | 1.37 |
| 16 | 1.37 |
| 17 | 1.37 |
| 18 | 1.36 |
| 19 | 1.37 |
| 20 | 1.38 |
| 21 | 1.40 |
| 22 | 1.41 |
| 23 | 1.41 |

### Insights

- A média de passageiros permaneceu estável ao longo do dia, entre 1,23 e 1,44 passageiros por viagem.
- Os maiores valores ocorreram na madrugada, principalmente entre 02h e 03h.
- O menor valor foi observado às 06h, com média de 1,23 passageiros por viagem.

---

# Evidências

As evidências de execução da solução estão disponíveis na pasta:

text screenshots/ 

Contendo:

- Pipeline Runner
- Business Dashboard
- Platform Dashboard
- Estrutura das tabelas
- Arquitetura da solução

---

# Melhorias Futuras

Em um ambiente produtivo, as seguintes evoluções seriam consideradas:

- Databricks Jobs para agendamento
- Apache Airflow para orquestração
- Testes automatizados de qualidade
- Integração CI/CD
- Monitoramento avançado e alertas

---

# Autor

Alexius Strauss

Solução desenvolvida para o desafio técnico de Engenharia de Dados da iFood.