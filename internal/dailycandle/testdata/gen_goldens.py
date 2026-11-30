"""Regenerate goldens.json from auto_trader's own daily-candle converters.

Run against an auto_trader source tree (goldens.json was generated from
origin/main e6f8cd27b8dad5f0c5b61d4ad971673b9ba15db2) with its virtualenv;
PYTHONPATH must name that tree so an editable install of another checkout is
not imported, and the settings need dummy values (no network, no database).
DUMMY_SECRET_KEY must be any 32+ character string with upper case, lower case
and digits (auto_trader's settings validator); it is never a real secret:

    git -C <auto_trader> archive <rev> app | tar -x -C <src>
    cd <src> && PYTHONPATH=<src> SECRET_KEY="$DUMMY_SECRET_KEY" \
      DATABASE_URL=postgresql+asyncpg://x@localhost/x KIS_APP_KEY=x KIS_APP_SECRET=x \
      OPENDART_API_KEY=x UPBIT_ACCESS_KEY=x UPBIT_SECRET_KEY=x \
      <auto_trader>/.venv/bin/python <fillwire>/internal/dailycandle/testdata/gen_goldens.py \
      <fillwire>/internal/dailycandle/testdata

upbit_days_krw_btc.json is a recorded public Upbit answer (2026-11-30). The
KIS and Toss fixtures follow the documented response shapes (no credentials
were used), and yahoo_chart_brk_b.json the v8 chart shape (Yahoo answered 429
to recording from the build host).

Each case feeds one fixture through the Python path the sync service uses
(frame builder -> frame_to_rows -> the KR cutoff or the closed-bucket filter)
and records every row as the text numeric_bind binds: repr(float(x)).
"""

from __future__ import annotations

import asyncio
import json
import sys
from datetime import UTC, date, datetime
from pathlib import Path

import pandas as pd

from app.services.brokers.kis.domestic_market_data import DomesticMarketDataMixin
from app.services.brokers.kis.overseas_market_data import OverseasMarketDataMixin
from app.services.brokers.toss.dto import parse_candles
from app.services.brokers.yahoo import client as yahoo_client
from app.services.brokers.upbit import client as upbit_client
from app.services.daily_candles import yahoo_us_fallback
from app.services.daily_candles.converters import frame_to_rows
from app.services.daily_candles.sync_service import _drop_bars_not_yet_final
from app.services.daily_candles.toss_daily_fetcher import fetch_kr_daily_toss

ROOT = Path(sys.argv[1])
HORIZON = 10
KR_RUN_DATE = date(2026, 11, 30)
UPBIT_NOW = datetime(2026, 11, 30, 3, 0, tzinfo=UTC)  # 12:00 KST
YAHOO_OPEN_NOW = datetime(2026, 11, 30, 15, 0, tzinfo=UTC)  # 10:00 ET, session open
YAHOO_CLOSED_NOW = datetime(2026, 11, 30, 22, 0, tzinfo=UTC)  # 17:00 ET


def load(name: str):
    return json.loads((ROOT / name).read_text())


def text(value) -> str | None:
    return None if value is None else repr(float(value))


def dump(rows) -> list[dict]:
    return [
        {
            "date": row.time_utc.astimezone(UTC).date().isoformat(),
            "time": row.time_utc.astimezone(UTC).isoformat(),
            "open": text(row.open),
            "high": text(row.high),
            "low": text(row.low),
            "close": text(row.close),
            "adj_close": text(row.adj_close),
            "volume": text(row.volume),
            "value": text(row.value),
            "source": row.source,
        }
        for row in rows
    ]


class _Pages:
    def __init__(self, pages):
        self._pages = iter(pages)

    async def candles(self, symbol, *, interval, count, before=None, adjusted=None):
        return parse_candles(next(self._pages)["result"])


async def main() -> None:
    goldens: dict[str, list[dict]] = {}

    kr = load("kis_kr_daily_005930.json")["output2"]
    frame = DomesticMarketDataMixin._build_domestic_daily_frame(kr, HORIZON)
    rows = frame_to_rows(frame, symbol="005930", partition="KRX", source="kis")
    kept, dropped = _drop_bars_not_yet_final(rows, run_date=KR_RUN_DATE)
    goldens["kis_kr_fetched"] = dump(rows)
    goldens["kis_kr_kept"] = dump(kept)

    us = load("kis_us_daily_aapl.json")["output2"]
    frame = OverseasMarketDataMixin._build_overseas_daily_frame(us, HORIZON)
    goldens["kis_us"] = dump(frame_to_rows(frame, symbol="AAPL", partition="NASD", source="kis"))

    pages = [load("toss_daily_005930_page1.json"), load("toss_daily_005930_page2.json")]
    frame = await fetch_kr_daily_toss(client=_Pages(pages), symbol="005930", n=HORIZON)
    rows = frame_to_rows(frame, symbol="005930", partition="KRX", source="toss")
    goldens["toss_kr_fetched"] = dump(rows)
    goldens["toss_kr_kept"] = dump(_drop_bars_not_yet_final(rows, run_date=KR_RUN_DATE)[0])

    frame = await fetch_kr_daily_toss(client=_Pages([load("toss_daily_aapl.json")]), symbol="AAPL", n=HORIZON)
    goldens["toss_us"] = dump(frame_to_rows(frame, symbol="AAPL", partition="NASD", source="toss_fallback"))

    upbit_rows = load("upbit_days_krw_btc.json")

    async def _request_json(url, params):
        return upbit_rows

    upbit_client._request_json = _request_json
    raw = await upbit_client._fetch_candles_raw(market="KRW-BTC", count=HORIZON, interval="day")
    frame = upbit_client._filter_closed_buckets(raw, "day", now=UPBIT_NOW)
    goldens["upbit"] = dump(frame_to_rows(frame, symbol="KRW-BTC", partition="upbit_krw", source="upbit"))

    # yf.download's frame: the session date in exchange time and the quote
    # arrays; a row without prices is dropped by yfinance.
    chart = load("yahoo_chart_brk_b.json")["chart"]["result"][0]
    quote = chart["indicators"]["quote"][0]
    records = [
        {
            "date": pd.Timestamp(stamp, unit="s", tz="UTC").tz_convert("America/New_York").date(),
            "open": quote["open"][index],
            "high": quote["high"][index],
            "low": quote["low"][index],
            "close": quote["close"][index],
            "volume": quote["volume"][index],
        }
        for index, stamp in enumerate(chart["timestamp"])
        if quote["close"][index] is not None
    ]
    for label, now in (("yahoo_open", YAHOO_OPEN_NOW), ("yahoo_closed", YAHOO_CLOSED_NOW)):
        frame = pd.DataFrame(records).tail(HORIZON).reset_index(drop=True)
        filtered = yahoo_client._filter_closed_buckets_nyse(frame, "day", now=now)

        async def _fetch_ohlcv(*, ticker, days, period, empty_ok, _frame=filtered):
            return _frame

        yahoo_us_fallback.yahoo_service.fetch_ohlcv = _fetch_ohlcv
        fallback = await yahoo_us_fallback.fetch_us_daily_yahoo_fallback(symbol="BRK.B", n=HORIZON)
        goldens[label] = [
            {
                "date": row.time_utc.astimezone(UTC).date().isoformat(),
                "time": row.time_utc.astimezone(UTC).isoformat(),
                "open": text(row.open),
                "high": text(row.high),
                "low": text(row.low),
                "close": text(row.close),
                "adj_close": text(row.adj_close),
                "volume": text(row.volume),
                "value": text(row.value),
                "source": "yahoo_fallback",
            }
            for row in fallback
        ]

    reprs = [0.0, -0.0, 1.0, 57.6, 0.1 + 0.2, 1e16, 9999999999999998.0, 1e15, 123456789012345.6,
             0.0001, 0.00001, 1.5e-7, 2.5e21, 81470000.0, 191.44768836, 15618117302.90073, 879012345678.0,
             -3.25, 5e-324, 1.7976931348623157e308]
    goldens["repr"] = [{"value": value.hex(), "text": repr(value)} for value in reprs]

    (ROOT / "goldens.json").write_text(json.dumps(goldens, indent=1, sort_keys=True) + "\n")


if __name__ == "__main__":
    asyncio.run(main())
