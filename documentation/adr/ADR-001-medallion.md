# ADR-001 - Arquitetura Medalhão

## Status

Aprovado

## Contexto

O desafio exige ingestão, tratamento e disponibilização dos dados para consumo analítico.

## Decisão

Foi adotada a arquitetura Medalhão:

Landing → Bronze → Silver → Gold

### Landing

Armazena os arquivos parquet originais.

### Bronze

Padroniza os dados ingeridos sem alterações de negócio.

### Silver

Aplica regras de qualidade e remove registros inválidos.

### Gold

Disponibiliza os dados tratados para análises e dashboards.

## Benefícios

- Separação de responsabilidades
- Melhor governança dos dados
- Facilidade de manutenção
- Escalabilidade da solução
