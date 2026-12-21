-- public.market_event_revisions as auto_trader app/models/market_events.py and
-- migration 20261125_hk6513_benzinga declare it. Used by the CI PostgreSQL test.
CREATE TABLE public.market_event_revisions (
  id bigserial PRIMARY KEY,
  source text NOT NULL,
  category text NOT NULL,
  market text NOT NULL,
  source_event_id text NOT NULL,
  revision_seq integer NOT NULL,
  content_hash text NOT NULL,
  provider_created_at timestamp with time zone,
  provider_updated_at timestamp with time zone,
  observed_at timestamp with time zone NOT NULL,
  changed_fields jsonb,
  source_revision_id text,
  raw_payload_json jsonb,
  created_at timestamp with time zone NOT NULL DEFAULT now(),
  CONSTRAINT ck_market_event_revisions_source_event_id_not_empty CHECK (source_event_id <> ''),
  CONSTRAINT uq_market_event_revisions_seq UNIQUE (source, category, market, source_event_id, revision_seq)
);
CREATE INDEX ix_market_event_revisions_key
  ON public.market_event_revisions (source, category, market, source_event_id);
