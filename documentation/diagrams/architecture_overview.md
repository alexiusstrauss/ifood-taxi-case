# Architecture Overview

```mermaid
flowchart LR
  subgraph Sources
    A[Yellow Taxi Parquet] -->|ingest| B(Landing)
    C[Externas / APIs] -->|ingest| B
  end

  B --> D[Bronze]
  D --> E[Silver]
  E --> F[Gold]

  F --> G[Analytics Views]
  G --> H[Dashboards]

  subgraph Platform
    P[Databricks / Spark]
    Q[Delta Lake]
    R[Orchestration]
  end

  B -. uses .-> P
  D -. stores .-> Q
  E -. processes .-> P
  R -. triggers .-> P

  style P fill:#f9f,stroke:#333,stroke-width:1px
  style Q fill:#ffe082,stroke:#333,stroke-width:1px
```
```
