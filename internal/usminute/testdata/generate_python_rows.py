#!/usr/bin/env python3
"""Write python_rows.jsonl: the rows auto_trader writes for the KIS fixtures.

Run from an export of auto_trader origin/main (e6f8cd27b) with its venv:

    PYTHONPATH=/path/to/auto_trader python3 generate_python_rows.py <this dir>

* kis_nasd_regular.json goes through the real KISClient.inquire_overseas_minute_chart
  (the HTTP call is replaced by the fixture) and
  session_minutes_collector.bars_from_frame, as the collector's US path does.
* kis_baq_day.json is the KIS day-market page fillwire reads. auto_trader has no
  KIS day reader; its rule for those bars is minute_ingest.decide_bar with venue
  KIS_DAY and the Toss calendar's dayMarket window (hk 7037), so each row's
  kymd/khms (KST) start goes through decide_bar.

Each output line is the writer's shadow shape; retrieved_at is the fixture
receipt and batch_id a fixture collector batch.
"""

from __future__ import annotations

import asyncio
import json
import sys
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from zoneinfo import ZoneInfo

from app.services.brokers.kis.client import KISClient
from app.services.research_candles import minute_ingest
from app.services.research_candles.session_minutes_collector import bars_from_frame

KST = ZoneInfo("Asia/Seoul")

# The fixture receipts: every regular bar is closed; the day page has a
# forming bar (17:59 KST) and one outside the window that is forming too.
REGULAR_OBSERVED = datetime(2026, 11, 28, 1, 0, 30, tzinfo=UTC)
DAY_OBSERVED = datetime(2026, 11, 30, 9, 0, 5, tzinfo=UTC)
BATCH = "session-minutes-us-20261128T010030Z-fixture0"


@dataclass
class Window:
    start: datetime
    end: datetime


@dataclass
class Day:
    day_market: Window | None = None
    pre_market: Window | None = None
    regular_market: Window | None = None
    after_market: Window | None = None


@dataclass
class Calendar:
    days: list[Day]


CALENDAR = Calendar(
    days=[
        Day(
            day_market=Window(
                datetime(2026, 11, 30, 10, 0, tzinfo=KST),
                datetime(2026, 11, 30, 18, 0, tzinfo=KST),
            )
        )
    ]
)


def plain(value: Decimal | None) -> str | None:
    return None if value is None else str(value)


def line(bar, retrieved_at: datetime) -> str:
    return json.dumps(
        {
            "time_utc": bar.time_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "session_date": bar.session_date.isoformat(),
            "symbol": bar.symbol,
            "venue": bar.venue,
            "session_segment": bar.session_segment,
            "source": bar.source,
            "open": plain(bar.open),
            "high": plain(bar.high),
            "low": plain(bar.low),
            "close": plain(bar.close),
            "volume": plain(bar.volume),
            "value": plain(bar.value),
            "retrieved_at": retrieved_at.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "batch_id": BATCH,
        },
        separators=(",", ":"),
    )


async def regular(directory: Path) -> list[str]:
    payload = json.loads((directory / "kis_nasd_regular.json").read_text())
    client = KISClient()
    client._ensure_token = AsyncMock()  # type: ignore[method-assign]
    client._request_with_rate_limit = AsyncMock(return_value=payload)  # type: ignore[method-assign]
    page = await client.inquire_overseas_minute_chart("AAPL", exchange_code="NASD", n=120)
    result = bars_from_frame(
        page.frame, market="us", symbol="AAPL", venue="NASD", observed_before=REGULAR_OBSERVED
    )
    return [line(bar, REGULAR_OBSERVED) for bar in result.bars]


def day(directory: Path) -> list[str]:
    payload = json.loads((directory / "kis_baq_day.json").read_text())
    out = []
    for row in sorted(payload["output2"], key=lambda r: r["kymd"] + r["khms"]):
        start = datetime.strptime(row["kymd"] + row["khms"][:4], "%Y%m%d%H%M").replace(tzinfo=KST)
        decision = minute_ingest.decide_bar(
            market="us",
            symbol="AAPL",
            venue="KIS_DAY",
            time_utc=start,
            open_price=Decimal(row["open"]),
            high_price=Decimal(row["high"]),
            low_price=Decimal(row["low"]),
            close_price=Decimal(row["last"]),
            volume=Decimal(row["evol"]),
            value=Decimal(row["eamt"]),
            received_at=DAY_OBSERVED,
            source="KIS",
            now=DAY_OBSERVED,
            us_calendar=CALENDAR,
        )
        if decision.bar is not None:
            out.append(line(decision.bar, DAY_OBSERVED))
    return out


def main() -> None:
    directory = Path(sys.argv[1])
    lines = asyncio.run(regular(directory)) + day(directory)
    (directory / "python_rows.jsonl").write_text("".join(item + "\n" for item in lines))


if __name__ == "__main__":
    main()
