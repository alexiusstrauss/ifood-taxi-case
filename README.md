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

Camada analítica utilizada para consumo.

Tabela:

- gold_fact_taxi_trip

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

# Perguntas de Negócio

Abaixo estão as perguntas de negócio respondidas pela solução, junto com as views utilizadas.

1. **Qual a média de `total_amount` recebido por mês?**
	- Fonte: view `vw_monthly_revenue`
	- Uso: apresentada no dashboard *Business Analytics*

2. **Qual a média de passageiros por hora durante Maio de 2023?**
	- Fonte: view `vw_trip_metrics_by_hour`
	- Uso: apresentada no dashboard *Business Analytics*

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

Alexius Strauss - Avaliaçao técnica Ifood