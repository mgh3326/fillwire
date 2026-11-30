"""Regenerate usdm_goldens.json from auto_trader's own Binance USD-M collector.

usdm_goldens.json was generated from auto_trader 1794ede52e7de1e578d15d393e4b07a2e7634651
(scripts/collect_binance_usdm_daily.py, hk 7584). Run it as gen_goldens.py is
run (PYTHONPATH naming an archived tree of that revision, dummy settings, no
network, no database):

    git -C <auto_trader> archive <rev> app | tar -x -C <src>
    cd <src> && PYTHONPATH=<src> SECRET_KEY="$DUMMY_SECRET_KEY" \\
      DATABASE_URL=postgresql+asyncpg://x@localhost/x KIS_APP_KEY=x KIS_APP_SECRET=x \\
      OPENDART_API_KEY=x UPBIT_ACCESS_KEY=x UPBIT_SECRET_KEY=x \\
      <auto_trader>/.venv/bin/python <fillwire>/internal/dailycandle/testdata/gen_usdm_goldens.py \\
      <fillwire>/internal/dailycandle/testdata

The usdm_*.json fixtures follow the documented Binance USD-M response shapes
(exchangeInfo, ticker/24hr, klines); no request was sent to Binance.

The collector's own collect_usdm_daily runs against an httpx MockTransport
that serves the fixtures, then its own store_usdm_daily runs against a
recording session. The goldens are every statement and bind parameter that
session received: the instrument seed and lookup, and the daily-candle
repository's insert batch after numeric_bind. Numeric parameters are recorded
as their decimal text and the scale PostgreSQL stores for them.
"""

from __future__ import annotations

import asyncio
import json
import sys
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import httpx

from app.services.brokers.binance import usdm_daily_klines
from app.services.candidate_scoring.usdm_daily import store_usdm_daily

ROOT = Path(sys.argv[1])
NOW = datetime(2026, 11, 30, 12, tzinfo=UTC)
LIMIT = 5

KLINES = {
    "BTCUSDT": "usdm_klines_btcusdt.json",
    "1000PEPEUSDT": "usdm_klines_1000pepeusdt.json",
    "ETHUSDT": "usdm_klines_empty.json",
    "ADAUSDT": "usdm_klines_empty.json",
    "LINKUSDT": "usdm_klines_empty.json",
    "DOGEUSDT": "usdm_klines_empty.json",
}
# Served as an error answer (XRPUSDT) or a malformed row (SOLUSDT).
FAILING = {"XRPUSDT": 503}
MALFORMED = {"SOLUSDT": [[1795651200000, "1.0", "1.0", "1.0", "1.0"]]}
IDS = {"BTCUSDT": 502, "1000PEPEUSDT": 501}


def load(name: str):
    return json.loads((ROOT / name).read_text())


requests: list[dict] = []


def handler(request: httpx.Request) -> httpx.Response:
    requests.append({"method": request.method, "host": request.url.host, "path": request.url.path,
                     "query": dict(request.url.params)})
    path = request.url.path
    if path == "/fapi/v1/exchangeInfo":
        return httpx.Response(200, json=load("usdm_exchange_info.json"))
    if path == "/fapi/v1/ticker/24hr":
        return httpx.Response(200, json=load("usdm_ticker_24hr.json"))
    if path == "/fapi/v1/klines":
        symbol = request.url.params["symbol"]
        if symbol in FAILING:
            return httpx.Response(FAILING[symbol], json={"code": -1001, "msg": "Internal error"})
        if symbol in MALFORMED:
            return httpx.Response(200, json=MALFORMED[symbol])
        return httpx.Response(200, json=load(KLINES[symbol]))
    return httpx.Response(404)


def mock_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(
        base_url=usdm_daily_klines.DEMO_BASE_URL,
        transport=httpx.MockTransport(handler),
        follow_redirects=False,
        event_hooks={"request": [usdm_daily_klines._enforce_demo_host]},
    )


usdm_daily_klines._build_demo_client = mock_client


def scalar(value):
    if isinstance(value, Decimal):
        exponent = value.as_tuple().exponent
        return {"numeric": str(value), "scale": max(0, -exponent)}
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat()
    return value


class _Result:
    def __init__(self, value=None):
        self._value = value
        self.rowcount = 0

    def scalar_one(self):
        return self._value


class RecordingSession:
    def __init__(self) -> None:
        self.statements: list[dict] = []

    async def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        if isinstance(params, list):
            # The repository's batch: drop the per-run fields that differ by
            # run (batch_id, fetch_started_at); fillwire's insert has neither.
            recorded = [
                {key: scalar(value) for key, value in entry.items() if key not in ("batch_id", "fetch_started_at")}
                for entry in params
            ]
        else:
            recorded = {key: scalar(value) for key, value in (params or {}).items()}
        self.statements.append({"sql": sql, "params": recorded})
        if sql.startswith("SELECT id FROM public.crypto_instruments"):
            return _Result(IDS[params["symbol"]])
        return _Result()


def summary(result) -> dict:
    return {
        "selected": result["selected"],
        "discovered": result["discovered"],
        "errors": dict(sorted(result["errors"].items())),
        "bars": {symbol: [bar.open_time.date().isoformat() for bar in bars]
                 for symbol, bars in sorted(result["bars"].items())},
    }


async def main() -> None:
    goldens: dict = {}

    tradable = usdm_daily_klines.usdm_tradable_symbols(load("usdm_exchange_info.json"))
    goldens["tradable"] = dict(sorted(tradable.items()))

    # The default universe: 3 and 200 largest by 24h quote volume.
    for label, top in (("default_top3", 3), ("default_top200", 200)):
        requests.clear()
        result = await usdm_daily_klines.collect_usdm_daily(
            max_symbols=top, limit=LIMIT, now=NOW, spacing_seconds=0)
        goldens[label] = summary(result)
        goldens[label]["requests"] = list(requests)

    # --symbols: upper-cased, sorted, each checked against exchangeInfo.
    requests.clear()
    explicit = await usdm_daily_klines.collect_usdm_daily(
        max_symbols=200, limit=LIMIT, now=NOW, spacing_seconds=0,
        symbols=["BTCUSDT", "ethusdt", "NOPEUSDT", "OLDUSDT", "1000PEPEUSDT"])
    goldens["explicit"] = summary(explicit)
    goldens["explicit"]["requests"] = list(requests)

    session = RecordingSession()
    submitted = await store_usdm_daily(session, explicit["bars"], fetch_started_at=NOW)
    goldens["store"] = {"submitted": submitted, "statements": session.statements}

    # The in-progress row is dropped before its numbers are read.
    in_progress = load("usdm_klines_btcusdt.json")
    in_progress[-1][1] = "not-a-number"
    bars = usdm_daily_klines.parse_usdm_daily_klines("BTCUSDT", "BTC", in_progress, NOW)
    goldens["in_progress_malformed_dates"] = [bar.open_time.date().isoformat() for bar in bars]

    # Rows the collector refuses (its own test parameters), as kline rows.
    day0 = 1_763_251_200_000
    good = [day0, "100.5", "110.0", "95.25", "105.0", "12.5", day0 + 86_400_000 - 1, "1312.5", 7, "6.0", "630.0", "0"]
    refused = {
        "not_a_list": "not-a-list",
        "bad_time": [["x", "1", "1", "1", "1", "1", 0, "1"]],
        "short_row": [good[:5]],
        "unaligned": [[day0 + 1, "1", "1", "1", "1", "1", day0 + 2, "1"]],
        "nan": [good[:1] + ["nan"] + good[2:]],
        "negative": [good[:1] + ["-1"] + good[2:]],
        "close_before_open": [good[:6] + [day0 - 1] + good[7:]],
        "null_number": [good[:7] + [None] + good[8:]],
    }
    outcomes = {}
    for label, rows in refused.items():
        try:
            usdm_daily_klines.parse_usdm_daily_klines("BTCUSDT", "BTC", rows, NOW)
            outcomes[label] = "accepted"
        except ValueError:
            outcomes[label] = "refused"
    goldens["refused"] = {"cases": refused, "outcomes": outcomes}

    (ROOT / "usdm_goldens.json").write_text(json.dumps(goldens, indent=1, sort_keys=True) + "\n")


if __name__ == "__main__":
    asyncio.run(main())
