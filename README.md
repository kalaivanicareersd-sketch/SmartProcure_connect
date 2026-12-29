






# SmartProcure Connect — Iceberg-Native Streaming Architecture

Real-time grocery price monitoring, event ingestion, and lakehouse storage powered by **Redpanda Connect**, **Redpanda Schema Registry**, and **Redpanda Iceberg-Enabled Topics** writing directly to **MinIO** + **PostgreSQL Iceberg REST Catalog**.

---

## Redesigned Architecture (Iceberg-Enabled Topics)

In this design, **Redpanda Connect** handles **ingestion, normalization, and Avro encoding only** — there is **no separate Iceberg sink connector**. Redpanda's built-in datalake translator natively converts Iceberg-enabled topics into Parquet tables in MinIO and commits snapshots to the REST catalog.

```mermaid
flowchart LR
    PG[(PostgreSQL\nSmartProcure)] -->|Initial seed| SRV[8 Platform Servers\n8001-8008]
    RD[(Redis\n6379)] <-->|Live price/stock| SRV

    SRV -->|5m poll| POLL[Redpanda Connect\npoll_8_platforms]
    UE_IN[User Events\nPOST :8010/events] --> UE_CONN[Redpanda Connect\ningest_user_events]
    UN_IN[Notifications\nPOST :8011/notifications] --> UN_CONN[Redpanda Connect\ningest_user_notifications]

    POLL & UE_CONN & UN_CONN -->|Avro + 5-byte Schema ID| SR[Schema Registry\n:18081]
    POLL -->|Valid| T1[(product-observations\niceberg: value_schema_id_prefix)]
    UE_CONN -->|Valid| T2[(user-events\niceberg: value_schema_id_prefix)]
    UN_CONN -->|Valid| T3[(user-notification-events\niceberg: value_schema_id_prefix)]
    POLL & UE_CONN & UN_CONN -->|Invalid| DLQ[(normalization-sku-dlq)]

    T1 & T2 & T3 -->|Native Parquet flush| MINIO[(MinIO\ns3://grocery-warehouse)]
    T1 & T2 & T3 -->|Commit snapshots| REST[Iceberg REST Catalog\n:8281 / iceberg_catalog DB]
    MINIO & REST --> SPARK[Spark SQL / Analytics\ngrocery.redpanda.*]
```

### Component Responsibilities

| Layer | Component | Responsibility |
|---|---|---|
| **Source Simulation** | `servers/platform_1..8_*.yaml` (`8001–8008`) | Seeds catalog once from PostgreSQL into Redis; serves 8 distinct platform JSON schemas with live price/stock updates. |
| **Ingestion & Normalization** | `connect/poll_8_platforms.yaml`, `ingest_user_events.yaml`, `ingest_user_notifications.yaml` | Polls/receives events, normalizes to canonical schemas, validates required fields, Avro-encodes via Schema Registry, and routes invalid payloads to `normalization-sku-dlq`. |
| **Streaming + Iceberg Storage** | Redpanda (`redpanda-0/1/2`) | **Iceberg-enabled topics** (`product-observations`, `user-events`, `user-notification-events`) natively write Parquet to MinIO + REST Catalog. **Stream-only topics** (`product-price-cdc`, `user-notifications`, `normalization-sku-dlq`, `user-notifications-dlq`) are consumed in real time only. |
| **Catalog & Storage** | `grocery-iceberg-rest` (`8281`) + `grocery-minio` (`9100`) | Tracks Iceberg table metadata in PostgreSQL (`iceberg_catalog`) and stores Parquet data/metadata in MinIO. |
| **Query Layer** | `grocery-spark` | Queries `grocery.redpanda.`product-observations``, `user-events`, and `user-notifications` directly without intermediate ETL. |

---

## Setup & Run

1. **Start Redis & Redpanda cluster**:
   ```bash
   cd /home/aximsoft/SmartProcure_connect
   docker compose up -d
   ```
2. **Create Iceberg-enabled topics & register Avro schemas** (one-time):
   ```bash
   ./setup_redpanda.sh
   ```
3. **Start the 8 platform servers & Connect pipelines**:
   See [RUN_COMMANDS.txt](RUN_COMMANDS.txt) for the individual `rpk connect run -e .env ...` commands.
5. **Query from Spark**:
   ```bash
   docker exec -it grocery-spark spark-sql \
     --conf spark.sql.catalogImplementation=in-memory \
     -e "SHOW TABLES IN grocery.redpanda;"
   ```
