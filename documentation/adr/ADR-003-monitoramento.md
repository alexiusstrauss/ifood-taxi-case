# ADR-003 - Monitoramento

## Status

Aprovado

## Contexto

A solução deve permitir acompanhamento da execução da pipeline e da qualidade dos dados.

## Decisão

Foram criadas tabelas de monitoramento:

- pipeline_metrics
- data_quality_metrics

Indicadores monitorados:

- Registros processados
- Registros removidos
- Taxa de sucesso das validações
- Status da execução

## Benefícios

- Observabilidade da pipeline
- Facilidade de troubleshooting
- Evidências de qualidade dos dados
