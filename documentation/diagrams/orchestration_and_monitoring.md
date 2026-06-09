# Orchestration & Monitoring

```mermaid
flowchart LR
  S[Scheduler] --> J[Notebooks / Jobs]
  J --> R[Pipeline Runner]
  R --> DB[Databricks and Spark]
  R --> MT[Metrics Tables]
  MT --> MO[Monitoring Dashboards]
  MT --> AL[Alerting]

  subgraph Observability
    MT
    MO
    AL
  end

  style MO fill:#e8f5e9,stroke:#2e7d32
```