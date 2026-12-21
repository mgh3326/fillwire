-- public.kr_symbol_trading_flags as auto_trader alembic
-- 20261125_hk6503_kr_trading_flags declares it (origin/main 037ced1). Used by
-- the CI PostgreSQL test; the schema carries the columns, keys and CHECK
-- constraints of the migration.
CREATE TABLE public.kr_symbol_trading_flags (
  symbol varchar(6) NOT NULL,
  category varchar(20) NOT NULL,
  state varchar(20) NOT NULL,
  raw_code varchar(20),
  reason_code varchar(20),
  effective_date date,
  source varchar(20) NOT NULL,
  observed_at timestamp with time zone NOT NULL,
  updated_at timestamp with time zone NOT NULL DEFAULT now(),
  PRIMARY KEY (symbol, category),
  CONSTRAINT ck_kr_symbol_trading_flags_symbol_format CHECK (symbol ~ '^[0-9A-Z]{6}$'),
  CONSTRAINT ck_kr_symbol_trading_flags_category CHECK (category IN ('management','market_alert','delisting_trade','trading_halt')),
  CONSTRAINT ck_kr_symbol_trading_flags_source CHECK (source IN ('kis_master','naver_intraday')),
  CONSTRAINT ck_kr_symbol_trading_flags_state_by_category CHECK (
    (category = 'management' AND state IN ('designated','none','unmapped'))
    OR (category = 'market_alert' AND state IN ('none','caution','warning','risk','unmapped'))
    OR (category = 'delisting_trade' AND state IN ('in_progress','none','unmapped'))
    OR (category = 'trading_halt' AND state IN ('halted','none','unmapped'))
  )
);
