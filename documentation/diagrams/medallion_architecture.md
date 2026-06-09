# Medallion Architecture (Detalhado)

```mermaid
flowchart TB
  subgraph Medallion
    L[Landing]
    B[Bronze: raw + schema]
    S[Silver: cleansed + validations]
    G[Gold: business-ready]
  end

  L --> B --> S --> G

  B ---|schema enforcement| S
  S ---|aggregate / enrich| G

  classDef layer fill:#e0f7fa,stroke:#006064
  class L,B,S,G layer
```
```