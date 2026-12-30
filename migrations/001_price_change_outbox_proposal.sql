-- =============================================================================
-- PROPOSAL ONLY — DO NOT EXECUTE AUTOMATICALLY
-- SmartProcure Transactional Outbox Migration for Lossless Price-Change Events
-- =============================================================================
-- Purpose:
--   Eliminate the dual-write gap between updating public.listing_availability
--   and publishing to the Redpanda topic `product-price-cdc` WITHOUT Redis or
--   Debezium CDC.
--
-- Why this is needed:
--   In connect/stream_postgres_price_sync.yaml, PostgreSQL commits the row
--   update first, then Redpanda Connect publishes to `product-price-cdc`.
--   If Connect crashes or Redpanda is unavailable between commit and publish
--   ACK, a replay of the observation sees `new_observed_at <= prev_observed_at`
--   and skips emitting the price-change event.
--
-- Solution:
--   Update `listing_availability` AND append the derived change event to
--   `public.price_change_outbox` inside the SAME PostgreSQL transaction.
--   A separate Redpanda Connect outbox relay pipeline polls PENDING rows using
--   `FOR UPDATE SKIP LOCKED`, Avro-encodes them with `product-price-cdc-value`,
--   publishes to `product-price-cdc` (with deterministic `event_id`), and marks
--   them PUBLISHED only after Kafka ACKs.
-- =============================================================================

BEGIN;

-- 1. Optional observation deduplication log (guards against identical event_id
--    replays even if two distinct events share the same timestamp).
CREATE TABLE IF NOT EXISTS public.processed_observation_events (
  event_id        TEXT PRIMARY KEY,
  listing_id      BIGINT NOT NULL,
  pincode_id      BIGINT NOT NULL,
  observed_at     TIMESTAMPTZ NOT NULL,
  processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Transactional outbox matching schemas/product-price-cdc.avsc 1-for-1.
CREATE TABLE IF NOT EXISTS public.price_change_outbox (
  event_id                         TEXT PRIMARY KEY,
  listing_id                       BIGINT NOT NULL,
  pincode_id                       BIGINT NOT NULL,
  operation                        TEXT NOT NULL CHECK (operation IN ('c', 'u', 'd')),
  event_timestamp                  TIMESTAMPTZ NOT NULL,
  previous_price                   NUMERIC(12,2),
  current_price                    NUMERIC(12,2),
  previous_availability_status_id  INTEGER,
  current_availability_status_id   INTEGER,
  observed_at                      TIMESTAMPTZ,
  updated_at                       TIMESTAMPTZ,
  status                           TEXT NOT NULL DEFAULT 'PENDING'
                                     CHECK (status IN ('PENDING', 'PUBLISHED')),
  attempts                         INTEGER NOT NULL DEFAULT 0,
  last_error                       TEXT,
  created_at                       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  published_at                     TIMESTAMPTZ
);

-- Partial index keeps outbox polling fast as historical published rows grow.
CREATE INDEX IF NOT EXISTS idx_price_change_outbox_pending
  ON public.price_change_outbox (created_at, event_id)
  WHERE status = 'PENDING';

-- 3. Atomic apply function: row lock + dedup + stale guard + diff + outbox write
--    in ONE PostgreSQL transaction.
CREATE OR REPLACE FUNCTION public.apply_price_observation(
  p_obs_event_id   TEXT,
  p_listing_id     BIGINT,
  p_pincode_id     BIGINT,
  p_new_price      NUMERIC(12,2),
  p_new_status     INTEGER,
  p_observed_at_us BIGINT
)
RETURNS TEXT
LANGUAGE plpgsql
AS $$
DECLARE
  v_obs_ts        TIMESTAMPTZ := TIMESTAMPTZ 'epoch' + (p_observed_at_us * INTERVAL '1 microsecond');
  v_now           TIMESTAMPTZ := NOW();
  v_prev_price    NUMERIC(12,2);
  v_prev_status   INTEGER;
  v_prev_obs_at   TIMESTAMPTZ;
  v_event_id      TEXT;
  v_op            TEXT;
  v_inserted_obs  INTEGER;
BEGIN
  -- 3a. Exact observation event_id deduplication.
  INSERT INTO public.processed_observation_events (event_id, listing_id, pincode_id, observed_at)
  VALUES (p_obs_event_id, p_listing_id, p_pincode_id, v_obs_ts)
  ON CONFLICT (event_id) DO NOTHING;
  GET DIAGNOSTICS v_inserted_obs = ROW_COUNT;
  IF v_inserted_obs = 0 THEN
    RETURN 'duplicate_event';
  END IF;

  -- 3b. Serialize concurrent updates for the same (listing_id, pincode_id).
  SELECT la.latest_price, la.availability_status_id, la.observed_at
    INTO v_prev_price, v_prev_status, v_prev_obs_at
  FROM public.listing_availability la
  WHERE la.listing_id = p_listing_id
    AND la.pincode_id = p_pincode_id
  FOR UPDATE;

  IF NOT FOUND THEN
    RETURN 'missing_row';
  END IF;

  -- 3c. Reject stale or equal-timestamp observations.
  IF v_prev_obs_at IS NOT NULL AND v_obs_ts <= v_prev_obs_at THEN
    RETURN 'stale_observation';
  END IF;

  -- 3d. Skip no-op observations where neither price nor availability changed.
  IF v_prev_price IS NOT DISTINCT FROM p_new_price
     AND v_prev_status IS NOT DISTINCT FROM p_new_status THEN
    RETURN 'unchanged';
  END IF;

  v_op := CASE
            WHEN v_prev_price IS NULL AND v_prev_status IS NULL THEN 'c'
            ELSE 'u'
          END;

  UPDATE public.listing_availability
     SET latest_price = p_new_price,
         availability_status_id = p_new_status,
         observed_at = v_obs_ts,
         updated_at = v_now
   WHERE listing_id = p_listing_id
     AND pincode_id = p_pincode_id;

  -- Deterministic SHA-256 event_id matching Connect pipeline convention.
  v_event_id := encode(
    sha256(convert_to('price-change|' || p_obs_event_id || '|' || p_listing_id || ':' || p_pincode_id, 'UTF8')),
    'hex'
  );

  INSERT INTO public.price_change_outbox (
    event_id,
    listing_id,
    pincode_id,
    operation,
    event_timestamp,
    previous_price,
    current_price,
    previous_availability_status_id,
    current_availability_status_id,
    observed_at,
    updated_at
  )
  VALUES (
    v_event_id,
    p_listing_id,
    p_pincode_id,
    v_op,
    v_now,
    v_prev_price,
    p_new_price,
    v_prev_status,
    p_new_status,
    v_obs_ts,
    v_now
  )
  ON CONFLICT (event_id) DO NOTHING;

  RETURN 'enqueued';
END;
$$;

COMMIT;

-- =============================================================================
-- Retention & Cleanup (schedule periodically outside peak traffic)
-- =============================================================================
-- DELETE FROM public.price_change_outbox
--  WHERE status = 'PUBLISHED' AND published_at < NOW() - INTERVAL '14 days';
-- DELETE FROM public.processed_observation_events
--  WHERE processed_at < NOW() - INTERVAL '14 days';

-- =============================================================================
-- Least-Privilege Role Grant Template (replace <role> before applying)
-- =============================================================================
-- GRANT SELECT, UPDATE ON public.listing_availability TO <sync_role>;
-- GRANT INSERT, SELECT ON public.processed_observation_events TO <sync_role>;
-- GRANT INSERT, SELECT, UPDATE ON public.price_change_outbox TO <sync_role>;
-- GRANT EXECUTE ON FUNCTION public.apply_price_observation(TEXT, BIGINT, BIGINT, NUMERIC, INTEGER, BIGINT) TO <sync_role>;
-- GRANT SELECT, UPDATE ON public.price_change_outbox TO <relay_role>;

-- =============================================================================
-- Relay Query Pattern (for future connect/relay_price_outbox.yaml)
-- =============================================================================
-- Claim & return batch:
--   SELECT event_id, listing_id, pincode_id, operation,
--          (EXTRACT(EPOCH FROM event_timestamp)::numeric * 1000000)::bigint AS event_timestamp_us,
--          previous_price::text, current_price::text,
--          previous_availability_status_id, current_availability_status_id,
--          (EXTRACT(EPOCH FROM observed_at)::numeric * 1000000)::bigint AS observed_at_us,
--          (EXTRACT(EPOCH FROM updated_at)::numeric * 1000000)::bigint AS updated_at_us
--   FROM public.price_change_outbox
--   WHERE status = 'PENDING'
--   ORDER BY created_at, event_id
--   LIMIT 100
--   FOR UPDATE SKIP LOCKED;
--
-- After Kafka ACK:
--   UPDATE public.price_change_outbox
--      SET status = 'PUBLISHED', published_at = NOW(), last_error = NULL
--    WHERE event_id = $1;

-- =============================================================================
-- Rollback (if reverting proposal)
-- =============================================================================
-- DROP FUNCTION IF EXISTS public.apply_price_observation(TEXT, BIGINT, BIGINT, NUMERIC, INTEGER, BIGINT);
-- DROP TABLE IF EXISTS public.price_change_outbox;
-- DROP TABLE IF EXISTS public.processed_observation_events;
