# SmartProcure Connect

Live 8-platform HTTP servers and **Redpanda Connect** ingestion pipeline for **SmartProcure** real-time grocery price & availability monitoring.

---

## Overview

- **Platform HTTP Servers (`8001–8008`)**: Simulates 8 grocery platforms (Blinkit, Zepto, Swiggy Instamart, BigBasket, JioMart, Amazon Fresh, Flipkart Minutes, DMart Ready) backed by PostgreSQL, MinIO, and Redis.
- **Redpanda Connect**: Polls `/observations` across all 8 platform servers and publishes normalized `product_observations` events to Redpanda (with DLQ fallback).

## Prerequisites

- Python 3.12+
- PostgreSQL 16 (`SmartProcure` database)
- Redis 7 (`127.0.0.1:6379`)
- MinIO (`127.0.0.1:9100`)
- Redpanda + `rpk` (`127.0.0.1:9092`)

## Setup

```bash
python3.12 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```
