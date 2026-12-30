# Train Delay Prediction – Streaming Pipeline

A real-time data pipeline that streams train events through Kafka into Databricks and processes them in Bronze, Silver and Gold layers to support delay prediction.

## Architecture

```mermaid
flowchart TB
    subgraph SRC["Event sources"]
        T["Train running events"]
        P["Planned: station, signal,<br/>platform, loco pilot events"]
    end
    subgraph OCI["Oracle Cloud"]
        K["Apache Kafka broker<br/>(self-managed)"]
    end
    subgraph DBX["Databricks - Lakeflow / Delta Live Tables"]
        B["Bronze<br/>raw Kafka events"]
        S["Silver<br/>parsed events table"]
        G["Gold<br/>train event datasets"]
        M["Train delay prediction"]
        SEC["Secret scope: kafka"]
    end
    subgraph OUT["Consumers"]
        A["Planned: real-time alerts for<br/>loco pilots and station masters"]
    end
    T --> K
    P -.-> K
    K -->|streaming read| B
    SEC -.->|credentials| B
    B --> S --> G --> M
    M -.-> A
    classDef planned stroke-dasharray:5 5,fill:#f5f5f5,color:#333
    class P,A planned
```

Dashed boxes show planned work.

## Tech stack

| Layer | Technology |
|---|---|
| Streaming | Apache Kafka (self-managed on Oracle Cloud) |
| Processing | Databricks Lakeflow / Delta Live Tables, PySpark |
| Secrets | Databricks secret scopes |
| Schema | `workspace.train_delay` |

## Data flow

1. **Bronze:** raw events read from Kafka.
2. **Silver:** events parsed and stored as a table.
3. **Gold:** train event datasets used for delay prediction.

## Setup

1. Run a Kafka broker that your Databricks workspace can reach.
2. Create the secret scope and add the password:
   ```bash
   databricks secrets create-scope kafka
   databricks secrets put-secret kafka password
   ```
3. Create a Databricks pipeline with the Bronze, Silver and Gold source files.
4. Set the target to catalog `workspace`, schema `train_delay`.
5. Start the pipeline and send events to Kafka.

## Roadmap

- Station, signal and platform occupancy events
- Loco pilot notifications
- Real-time alerts for loco pilots and station masters
