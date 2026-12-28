# SmartProcure Connect

8 independent **Redpanda Connect (`rpk connect`)** `http_server` instances (zero Python) mimicking all 8 SmartProcure grocery platforms, backed by **PostgreSQL** and **Redis**.

---

## Platforms

| ID | Type ID | Platform | Port | Config |
|----|---------|----------|------|--------|
| 1 | 1 | Blinkit | 8001 | `servers/platform_1_blinkit.yaml` |
| 2 | 1 | Zepto | 8002 | `servers/platform_2_zepto.yaml` |
| 3 | 1 | Swiggy Instamart | 8003 | `servers/platform_3_swiggy_instamart.yaml` |
| 4 | 2 | BigBasket | 8004 | `servers/platform_4_bigbasket.yaml` |
| 5 | 2 | JioMart | 8005 | `servers/platform_5_jiomart.yaml` |
| 6 | 2 | Amazon Fresh | 8006 | `servers/platform_6_amazon_fresh.yaml` |
| 7 | 1 | Flipkart Minutes | 8007 | `servers/platform_7_flipkart_minutes.yaml` |
| 8 | 2 | DMart Ready | 8008 | `servers/platform_8_dmart_ready.yaml` |

## How Each Server Works

1. On `GET` request, checks **Redis** (`smartprocure:platform:{id}:products`).
2. On first request (cache miss), fetches all product, brand, category, unit/size, and location details from **PostgreSQL** (`SmartProcure`) and stores initial prices & stock in Redis.
3. On every request, reads the current state from Redis, applies price increases/decreases (±3% step, bounded to ±25% of initial price) and stock updates, persists the new values back to Redis, and returns the full JSON array.

## Environment Variables

Copy `.env.example` to `.env` (already ignored by git) and set your PostgreSQL & Redis credentials:

```bash
cp .env.example .env
```

`start_servers.sh` automatically loads `.env` if present.

## Run

```bash
chmod +x start_servers.sh
./start_servers.sh
```

Or run a single platform server:

```bash
PGPASSWORD=postgres rpk connect run servers/platform_1_blinkit.yaml
```
