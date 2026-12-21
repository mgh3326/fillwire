"""Generate KR news/disclosure parity goldens from auto_trader origin/main.

Run with the auto_trader virtualenv and a clean worktree at the recorded source
revision. The dummy environment values allow imports only; this script opens no
database, network connection, or broker client.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from dataclasses import asdict
from datetime import UTC, date, datetime
from html import unescape
from pathlib import Path
from typing import Any

AT_ROOT = Path(sys.argv[1]).resolve()
OUT = Path(sys.argv[2]).resolve()
sys.path.insert(0, str(AT_ROOT))

os.environ["SECRET_KEY"] = "FillwireGoldenDummySecretKey0000000000000000"
os.environ["DATABASE_URL"] = "postgresql+asyncpg://golden:golden@127.0.0.1/golden"
os.environ["KIS_APP_KEY"] = "golden"
os.environ["KIS_APP_SECRET"] = "golden"
os.environ["OPENDART_API_KEY"] = "golden"
os.environ["UPBIT_ACCESS_KEY"] = "golden"
os.environ["UPBIT_SECRET_KEY"] = "golden"

from app.services.kr_news_collector import normalize_mainnews_item, parse_publish_time
from app.services.market_events.naver_disclosures import (
    DartDisclosureMatch,
    collect_symbol_disclosures,
)
from app.services.naver_news_urls import canonicalize_naver_news_url
from app.services.news_entity_matcher import match_kr_universe_symbols
from app.services.symbol_news_relevance import build_relevance_hints
from app.services.symbol_news_store import FeedArticleInput, _upsert_feed_articles


def jsonable(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if hasattr(value, "__dataclass_fields__"):
        return {key: jsonable(item) for key, item in asdict(value).items()}
    if isinstance(value, dict):
        return {str(key): jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [jsonable(item) for item in value]
    return value


class FakeResult:
    def __init__(self, rows=()):
        self._rows = list(rows)
        self.rowcount = 0

    def all(self):
        return self._rows


class UpdateCapture:
    def __init__(self, existing):
        self.existing = existing
        self.changed = []

    async def execute(self, statement):
        if statement.is_select:
            return FakeResult([self.existing])
        if statement.is_update:
            self.changed.append(
                sorted(getattr(column, "key", str(column)) for column in statement._values)
            )
            return FakeResult()
        return FakeResult()

    async def commit(self):
        raise AssertionError("golden generator must not commit")


async def disclosure_golden() -> dict[str, Any]:
    received_at = datetime(2026, 12, 21, 1, 2, tzinfo=UTC)
    pages = {
        1: [
            {
                "disclosureId": "naver-1",
                "title": "  삼성전자 분기 보고서  ",
                "datetime": "2026-12-21T09:00:00",
                "fixture": "golden",
            }
        ],
        2: [],
    }
    events: list[dict[str, Any]] = []

    async def fetch_page(_symbol: str, page: int):
        return pages[page]

    async def insert_event(event):
        events.append(event)
        return True

    stats = await collect_symbol_disclosures(
        symbol="005930",
        fetch_page=fetch_page,
        insert_event=insert_event,
        newest_stored_at=None,
        received_at=lambda: received_at,
        dart_rows=[
            DartDisclosureMatch(
                source="dart",
                symbol="005930",
                event_date=date(2026, 12, 21),
                title="삼성전자 분기 보고서",
                source_event_id="dart-rcept-1",
            )
        ],
        commit=True,
    )
    return {"stats": stats, "event": jsonable(events[0])}


async def update_golden() -> dict[str, Any]:
    stored = (
        42,
        "https://n.news.naver.com/mnews/article/001/100",
        "2026-12-20",
        datetime(2026, 12, 20),
        "date",
        None,
        None,
        "기존 제목",
        "기존 언론",
        None,
    )
    fake = UpdateCapture(stored)
    incoming = FeedArticleInput(
        url="https://n.news.naver.com/mnews/article/001/100",
        title="개선된 제목",
        source="새 언론",
        published_at=datetime(2026, 12, 21, 1, 2, 3, tzinfo=UTC),
        summary="요약",
        published_at_raw="2026-12-21T10:02:03+09:00",
        published_precision="second",
        provider_article_id="001:100",
    )
    await _upsert_feed_articles(
        fake,
        "kr",
        None,
        [incoming],
        feed_source="http_naver_mstock_mainnews",
        canonical_dedupe=True,
        promote_feed_source_on_precision_upgrade=True,
        commit=False,
    )
    return {"changed_columns": fake.changed[0] if fake.changed else []}


async def main() -> None:
    main_row = {
        "oid": "001",
        "aid": "100",
        "tit": "&quot;삼성전자 실적&quot;",
        "ohnm": "연합뉴스",
        "subcontent": "분기 요약",
        "dt": None,
    }
    normalized_main = normalize_mainnews_item(main_row)
    item_raw = {
        "url": "https://stock.naver.com/news/item/100?from=feed&utm_source=x",
        "title": "삼성전자 &quot;사업&quot;",
        "datetime_raw": "20261221100203",
        "source": "연합뉴스",
    }
    item_published = parse_publish_time(item_raw["datetime_raw"])
    item = {
        "url": item_raw["url"],
        "dedupe_url": canonicalize_naver_news_url(item_raw["url"]),
        "title": unescape(item_raw["title"]),
        "source": item_raw["source"],
        "published": jsonable(item_published),
    }
    universe = [("042660", "한화오션"), ("000880", "한화")]
    text = "한화오션 한화오션"
    matches = match_kr_universe_symbols(text, universe)
    goldens = {
        "mainnews": jsonable(normalized_main),
        "item_news": item,
        "publish_times": {
            label: jsonable(parse_publish_time(raw))
            for label, raw in {
                "missing": None,
                "empty": "",
                "minute": "202612211002",
                "unparseable": "soon",
            }.items()
        },
        "matcher": [
            {
                "symbol": match.symbol,
                "canonical_name": match.canonical_name,
                "matched_term": match.matched_term,
            }
            for match in matches
        ],
        "hints": jsonable(
            build_relevance_hints(
                symbol="005930",
                market="kr",
                title="삼성전자 반도체 실적",
                summary="한화오션",
            )
        ),
        "existing_article_update": await update_golden(),
        "disclosure": await disclosure_golden(),
    }
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "at_goldens.json").write_text(
        json.dumps(goldens, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    )


if __name__ == "__main__":
    asyncio.run(main())
