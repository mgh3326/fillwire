-- public.market_events as auto_trader app/models/market_events.py declares it
-- (origin/main 128fbad). Used only by the CI PostgreSQL test until the hk 7488
-- schema export carries this table (hk 7715); TestColumnsMatchSnapshotWhenExported
-- then checks the writer against the export.
CREATE TABLE public.market_events (
  id BIGSERIAL PRIMARY KEY,
  event_uuid uuid NOT NULL UNIQUE DEFAULT gen_random_uuid(),
  category text NOT NULL,
  market text NOT NULL,
  country text,
  currency text,
  symbol text,
  company_name text,
  title text,
  event_date date NOT NULL,
  release_time_utc timestamp with time zone,
  release_time_local timestamp without time zone,
  source_timezone text,
  time_hint text,
  importance integer,
  status text NOT NULL DEFAULT 'scheduled',
  source text NOT NULL,
  source_event_id text,
  source_url text,
  fiscal_year integer,
  fiscal_quarter integer,
  raw_payload_json jsonb,
  provider_created_at timestamp with time zone,
  provider_created_raw text,
  provider_updated_at timestamp with time zone,
  provider_updated_raw text,
  first_received_at timestamp with time zone,
  published_at timestamp with time zone,
  published_date date,
  published_offset text,
  published_precision text,
  revised_at timestamp with time zone,
  effective_at timestamp with time zone,
  relevance text,
  relevance_state text,
  relevance_basis text,
  instrument_type text,
  group_key text,
  redistributable boolean,
  symbols text[],
  backfilled boolean,
  fetched_at timestamp with time zone,
  created_at timestamp with time zone NOT NULL DEFAULT now(),
  updated_at timestamp with time zone NOT NULL DEFAULT now(),
  CONSTRAINT publication CHECK (
    (published_precision IS NULL AND published_at IS NULL AND published_date IS NULL AND published_offset IS NULL)
    OR (published_precision IS NOT NULL AND (
      (published_precision = 'date' AND published_at IS NULL AND published_date IS NOT NULL)
      OR (published_precision IN ('second', 'minute', 'datetime') AND published_at IS NOT NULL AND published_date IS NULL)
    ))
  ),
  CONSTRAINT instrument_type CHECK (instrument_type IN ('equity_kr', 'equity_us', 'crypto', 'index', 'fx')),
  CONSTRAINT relevance CHECK (relevance IN ('direct', 'sector', 'market')),
  CONSTRAINT relevance_state CHECK (relevance_state IN ('known', 'unknown')),
  CONSTRAINT relevance_basis CHECK (relevance_basis IN ('recorded', 'inferred'))
);
CREATE UNIQUE INDEX uq_market_events_source_event_id
  ON public.market_events (source, category, market, source_event_id)
  WHERE source_event_id IS NOT NULL;
CREATE UNIQUE INDEX uq_market_events_natural_key
  ON public.market_events (source, category, market, coalesce(symbol, ''), event_date,
    coalesce(fiscal_year, 0), coalesce(fiscal_quarter, 0))
  WHERE source_event_id IS NULL;
