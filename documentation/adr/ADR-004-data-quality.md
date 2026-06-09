# ADR-004 - Estratégia de Qualidade dos Dados

## Status

Aprovado

## Contexto

Os dados de origem apresentam inconsistências e registros inválidos que podem impactar análises e indicadores de negócio.

Foi necessário definir critérios mínimos de qualidade antes da disponibilização dos dados para consumo.

## Decisão

As validações foram implementadas na camada Silver.

Foram removidos registros que apresentavam:

- tpep_pickup_datetime nulo
- tpep_dropoff_datetime nulo
- passenger_count menor ou igual a zero
- trip_distance menor ou igual a zero
- total_amount menor que zero

Os registros válidos seguem para a camada Gold.

## Resultado

Registros de entrada:

- 16.186.386

Registros aprovados:

- 15.611.222

Registros removidos:

- 575.164

Taxa de sucesso:

- 96,45%

## Benefícios

- Maior confiabilidade das análises
- Redução de inconsistências
- Melhoria na qualidade dos dashboards
