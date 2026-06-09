# Pipeline Flow (ETL/ELT)

```mermaid
flowchart LR
  subgraph Ingest
    A[Read Parquet files] --> B[Validate schema]
  end

  B --> C[Write Landing]
  C --> D[Bronze - basic cleanses]
  D --> E[Silver - data quality rules]
  E --> F[Gold - aggregates and business models]

  F --> G[Create views]
  G --> H[Publish dashboards]

  E --> M[Data quality metrics]
  D --> N[Pipeline metrics]

  classDef proc fill:#fff3e0,stroke:#ff8f00
  class B,C,D,E,F proc
```