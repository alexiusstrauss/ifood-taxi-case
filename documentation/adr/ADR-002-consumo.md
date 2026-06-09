# ADR-002 - Camada de Consumo

## Status

Aprovado

## Contexto

Os dados precisam ser consumidos por consultas analíticas e dashboards.

## Decisão

A camada Gold foi utilizada como fonte de dados para criação de Views Analíticas.

Views criadas:

- vw_monthly_revenue
- vw_trip_metrics_by_hour
- vw_payment_analysis
- vw_top_routes

## Benefícios

- Reutilização de consultas
- Separação entre transformação e consumo
- Facilidade para criação de dashboards
