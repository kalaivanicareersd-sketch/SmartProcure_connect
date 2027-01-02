# SmartProcure Connect — Iceberg-Native Streaming Architecture

Real-time grocery price monitoring, alert evaluation, notification delivery, user-event ingestion, and lakehouse storage powered by **Redpanda**, **Redpanda Connect** (`4.125.0`), **Schema Registry**, **Redis**, **PostgreSQL**, and **Redpanda Iceberg-Enabled Topics** writing directly to **MinIO** + **Iceberg REST Catalog**.

---

## Architecture

**Redpanda Connect** handles ingestion, normalization, PostgreSQL sync, alert evaluation, notification delivery, and Avro encoding. Redpanda's built-in datalake translator natively converts Iceberg-enabled topics into Parquet tables in MinIO and commits snapshots to the REST catalog — there is **no separate Iceberg sink connector**.

```mermaid
flowchart LR
    PG[("PostgreSQL\nSmartProcure")] -->|Initial seed / updates| SRV["8 Supplier Servers\n8001-8008 (per-product Redis)"]
    RD[("Redis\n6379")] <-->|Per-product cache & poll cooldown| SRV

    SRV -->|"5m-12m opt-in poll"| POLL["poll-8-platforms\n(--profile polling, :4110)"]
    UE_IN["User Events\nPOST :8010/events"] --> UE_CONN["ingest-user-events\n(:4111)"]

    POLL --> T1[("product-observations\niceberg")]
    UE_CONN --> T2[("user-events\niceberg")]

    T1 --> PS["price-sync (:4113)"]
    PS -->|Upsert latest state| PG
    PS --> T3[("product-price-cdc\nstream-only")]
    T3 --> AE["alert-evaluator (:4115)"]
    AE -->|Match alerts / reserve ID| PG
    AE --> T4[("user-notification-events\nstream-only")]
    T4 --> ND["notification-delivery (:4116)"]
    ND -->|Idempotent insert| PG
    ND --> T5[("notification-status-events\niceberg")]

    POLL & UE_CONN --> DLQ1[("normalization-sku-dlq")]
    ND --> DLQ2[("user-notification-events-dlq")]

    T1 & T2 & T5 -->|Native Parquet flush| MINIO[("MinIO\ns3://grocery-warehouse")]
    T1 & T2 & T5 -->|Commit snapshots| REST["Iceberg REST Catalog\n:8281"]
    MINIO & REST --> SPARK["Spark SQL\ngrocery.redpanda.*"]
```

### Services & Ports (Centralized in `docker-compose.yml`)

| Service | Container | HTTP / Admin Port | Mode / Notes |
|---|---|---|---|
| `redpanda-0/1/2` | `redpanda-0/1/2` | `19092/29092/39092`, SR `18081`, Admin `19644` | Overridable via `REDPANDA_*_EXTERNAL_PORT` in `.env` |
| `console` | `redpanda-console` | `8085` | Redpanda Console UI |
| `redis` | `smartprocure-redis` | `127.0.0.1:6379` | Named volume `redis-data`, AOF enabled |
| `redpanda-init` | one-shot init | — | Configures MinIO & Iceberg REST catalog on cluster |
| `price-sync` | `smartprocure-price-sync` | `127.0.0.1:4113` | `connect/stream_postgres_price_sync.yaml` |
| `alert-evaluator` | `smartprocure-alert-evaluator` | `127.0.0.1:4115` | `connect/alert_evaluator.yaml` |
| `notification-delivery` | `smartprocure-notification-delivery` | `127.0.0.1:4116` | `connect/notification_delivery.yaml` |
| `platform-1..8-*` | `smartprocure-platform-1..8-*` | `8001–8008` / Admin `4101–4108` | Host networking, per-product Redis keys |
| `ingest-user-events` | `smartprocure-ingest-user-events` | `8010` / Admin `4111` | `POST /events` (single JSON or array) |
| `poll-8-platforms` | `smartprocure-poll-8-platforms` | Admin `4110` | Opt-in via `--profile polling`, host networking |

### Topics & Avro Schemas (`schemas/*.avsc`)

- **Iceberg-enabled topics** (`value_schema_id_prefix`, `target.lag.ms=15000`): `product-observations` (8p), `user-events` (3p), `notification-status-events` (3p)
- **Stream-only topics**: `product-price-cdc` (3p), `user-notification-events` (3p)
- **DLQ topics**: `normalization-sku-dlq` (1p), `user-notification-events-dlq` (1p)

---

## Reproducible Setup (New Developer Laptop)

### Prerequisites
- Linux host with Docker Engine + Docker Compose v2 (required for `network_mode: host` on supplier servers and polling).
- External Docker network `grocery-lakehouse` running with `grocery-minio`, `grocery-iceberg-rest` (`:8181` internal / `:8281` host), and `grocery-spark`.
- PostgreSQL `SmartProcure` database reachable from both the host and `grocery-lakehouse` network (`pg_hba.conf`), with dedicated credentials for `price-sync`, `alert-evaluator`, and `notification-delivery`.
- Python 3 (for [scripts/migrate_supplier_redis_keys.py](scripts/migrate_supplier_redis_keys.py) and history generators).

### Startup Sequence
1. **Configure `.env`** (never commit `.env` or `.env.*`):
   ```bash
   cp .env.example .env
   # Fill in PG*, PRICE_SYNC_*, ALERT_EVAL_*, NOTIF_DELIVERY_*, MINIO_ROOT_USER, MINIO_ROOT_PASSWORD.
   # Override REDPANDA_*_EXTERNAL_PORT only if host ports conflict.
   ```
2. **Validate Compose & start core infrastructure**:
   ```bash
   docker compose config --quiet
   docker compose up -d redis redpanda-0 redpanda-1 redpanda-2 console redpanda-init
   docker exec redpanda-0 rpk cluster health
   ```
3. **Create topics & register Avro schemas (one-time)**:
   ```bash
   ./setup_redpanda.sh
   ```
4. **Start consumer pipelines first and wait for `/ready`**:
   ```bash
   docker compose up -d price-sync alert-evaluator notification-delivery
   curl -sf http://127.0.0.1:4113/ready && echo " price-sync ready"
   curl -sf http://127.0.0.1:4115/ready && echo " alert-evaluator ready"
   curl -sf http://127.0.0.1:4116/ready && echo " notification-delivery ready"
   ```
5. **Start the 8 supplier servers & user-events ingestion**:
   ```bash
   docker compose up -d \
     platform-1-blinkit platform-2-zepto platform-3-swiggy-instamart \
     platform-4-bigbasket platform-5-jiomart platform-6-amazon-fresh \
     platform-7-flipkart-minutes platform-8-dmart-ready ingest-user-events
   ```
   *(If upgrading an existing deployment that still has legacy single-key `smartprocure:platform:<id>:products` keys in Redis, run the non-destructive migration first — see below and [RUN_COMMANDS.txt](RUN_COMMANDS.txt).)*
6. **Optional: run 90-day historical backfill** — see Section 6 of [RUN_COMMANDS.txt](RUN_COMMANDS.txt).
7. **Start live polling (opt-in)**:
   ```bash
   docker compose --profile polling up -d --no-deps poll-8-platforms
   ```

See [RUN_COMMANDS.txt](RUN_COMMANDS.txt) for exact verification, Redis migration, backfill, live polling, stop, and rollback commands.

---

## Per-Product Redis Storage & Migration

Supplier servers store each product's pincode-level state under `smartprocure:platform:<platform_id>:product:<product_id>` (rather than one 7–8 MB JSON key per platform). This reduced warm average latency from **~603 ms to ~3–7 ms** and cut full 8-platform polling time from **~14 min to ~24 s** with virtually identical Redis memory (~`60.15 MiB` vs `60.00 MiB` across all `4,100` products / `73,800` rows). Nonexistent `product_id` lookups are never cached.

To migrate existing single-key catalog states **without reinitializing prices, stock, or timestamps**:
```bash
# Dry-run first (no writes)
python3 scripts/migrate_supplier_redis_keys.py

# Apply using SET ... NX (never overwrites existing per-product keys or deletes :products)
python3 scripts/migrate_supplier_redis_keys.py --apply
```

---

## Known Limitations & Licensing

- **Redpanda Enterprise / Iceberg licensing:** `redpanda:v25.3.1` enables enterprise features (`datalake_iceberg`, `core_balancing_continuous`, `cloud_storage`, `partition_auto_balancing_continuous`) under Redpanda's built-in 30-day evaluation license (`free_trial` — `Redpanda Built-In Evaluation Period`). On the current cluster this trial expires **Jan 29 2027**; check status anytime with `docker exec redpanda-0 rpk cluster license info`. Long-running or production deployments require a valid Redpanda Enterprise license.
- **Polling cooldown vs. Blinkit interval:** `connect/poll_8_platforms.yaml` uses `ttl: 270s` for `smartprocure:poll_cooldown:*` keys so Blinkit's `5m` (`300s`) cycle clears cooldown ~30 s before the next trigger. Do not raise the TTL back to `300s` or Blinkit will skip alternating cycles.
- **SKU-only lookup fallback:** Requests with `?sku=...` and no `product_id` fall back to the legacy `<prefix>:products` key (`~7–8 MiB`), whereas `?product_id=...` uses the per-product key (`~15 KiB`). Keep the `:products` keys if you need SKU-only lookups or fast rollback.
- **Host networking:** `platform-1..8` and `poll-8-platforms` use `network_mode: host` (native on Linux; Docker Desktop on macOS/Windows needs adapted host addresses).
- **Config reloads:** Redpanda Connect does not hot-reload mounted YAML files; recreate/restart the affected Compose service after editing `connect/*.yaml` or `servers/*.yaml`.
- **`ingest_user_events.yaml` semantics:** `sync_response` returns HTTP `202` in the processor branch *before* Kafka broker acknowledgment. Decimal `quantity` encodes non-negative cents into the lower 4 unsigned bytes zero-padded to 16 bytes (max `42,949,672.95`).
- **Redis overcommit warning:** On Linux hosts without `vm.overcommit_memory=1`, Redis logs a startup warning about background saves under low memory.
- **Supplier initialization & price bounds:** On cache miss, supplier simulators seed random initial prices (`50.00–400.00`) and stock (`30–200`) rather than reading historical/database prices, and clamp simulated price changes within `±25%` of `initial_price`.
- **Availability status mapping:** Simulators recompute `availability_status_id` strictly from simulated `available_quantity` (`<= 0 → 3` out of stock, `<= 10 → 2` low stock, `> 10 → 1` in stock), overriding any other initial status value from PostgreSQL.
