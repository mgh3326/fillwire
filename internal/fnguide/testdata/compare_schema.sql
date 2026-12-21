-- Minimal projection of the Auto Trader FnGuide tables: only the columns the
-- compare queries (internal/fnguide/compare.go) read, with the same types.
CREATE TABLE public.collection_observations (
  id bigserial PRIMARY KEY,
  source text NOT NULL, dataset text NOT NULL, page text NOT NULL, symbol text NOT NULL,
  observed_date date NOT NULL, status text, reason text, row_count integer,
  company_name text, source_url text, backfilled boolean DEFAULT false,
  source_snapshot_id text, source_committed_at timestamptz
);
CREATE TABLE public.financial_statement_values (
  id bigserial PRIMARY KEY,
  source text NOT NULL, market text, symbol text NOT NULL, category text, account_code text,
  account_name text, account_group text, qualifier text, period_end date, period_scope text,
  revision_seq integer, period_label text, value numeric, value_reason text, unit text,
  digit integer, line_level integer, parent_account_code text, line_seq integer,
  observed_date date, backfilled boolean DEFAULT false
);
CREATE TABLE public.financial_statement_confirmations (
  observation_id bigint NOT NULL, value_id bigint NOT NULL, legacy_cell_proven boolean DEFAULT false
);
CREATE TABLE public.consensus_estimates (
  source text NOT NULL, market text, symbol text NOT NULL, metric text, lookback text,
  revision_seq integer, observed_date date, source_label text, value numeric, value_reason text,
  unit text, digit integer, backfilled boolean DEFAULT false
);
CREATE TABLE public.analyst_reports (
  source text NOT NULL, symbol text NOT NULL, report_hash text NOT NULL, report_date date,
  broker text, analyst text, title text, source_report_id text, backfilled boolean DEFAULT false
);
GRANT USAGE ON SCHEMA public TO at_marketdata_writer;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO at_marketdata_writer;
