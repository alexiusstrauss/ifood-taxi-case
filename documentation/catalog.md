# Catálogo de Dados

## Database

sql ifood_case 

---

# Tabelas

## landing_yellow_taxi

Camada de aterrissagem contendo os dados originais dos arquivos parquet.

---

## bronze_yellow_taxi

Camada Bronze responsável pela padronização inicial dos dados.

---

## silver_yellow_taxi

Camada Silver responsável pela aplicação das regras de qualidade.

Principais validações:

- Datas obrigatórias
- Distância válida
- Valor monetário válido
- Quantidade de passageiros válida

---

## gold_fact_taxi_trip

Tabela analítica principal utilizada para consumo de negócio.

Contém os dados tratados e enriquecidos da camada Gold.

---

## pipeline_metrics

Tabela utilizada para monitoramento da execução da pipeline.

Informações registradas:

- Stage
- Registros lidos
- Registros gravados
- Status
- Tempo de execução

---

## data_quality_metrics

Tabela utilizada para monitoramento da qualidade dos dados.

Informações registradas:

- Regra aplicada
- Registros removidos
- Taxa de sucesso

---

# Views Analíticas

## vw_monthly_revenue

Receita, quantidade de viagens e ticket médio por mês.

---

## vw_trip_metrics_by_hour

Volume de viagens e duração média por hora.

---

## vw_payment_analysis

Análise de receita por forma de pagamento.

---

## vw_top_routes

Principais rotas por volume de viagens e receita.

---

## vw_pipeline_health

Resumo operacional da execução da pipeline.

---

## vw_data_quality_summary

Resumo dos indicadores de qualidade dos dados.
