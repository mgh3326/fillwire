#!/usr/bin/env python3
"""Compare a fillwire shadow JSONL to the Auto Trader Python writer in PostgreSQL."""

import argparse
import csv
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import os
import re
import statistics
import subprocess
import sys

VALUES = ("open", "high", "low", "close", "base_volume", "quote_volume")
MARKET = re.compile(r"KRW-[A-Z0-9]{1,20}")


def as_utc(value):
    result = datetime.fromisoformat(value)
    if result.tzinfo is None:
        raise ValueError("timestamps must include a timezone")
    return result.astimezone(timezone.utc)


def minute(value):
    result = as_utc(value)
    if result.second or result.microsecond:
        raise ValueError("expected a minute boundary")
    return result


def python_rows(start, end, markets):
    dsn = os.environ.get("UPBIT_MINUTE_COMPARE_DSN")
    if not dsn:
        raise ValueError("UPBIT_MINUTE_COMPARE_DSN is required")
    # Markets are validated and times are formatted from parsed datetime values.
    selected = ", ".join(f"'{market}'" for market in markets)
    query = f"""
    BEGIN READ ONLY;
    SELECT i.venue_symbol AS market, c.time, c.open, c.high, c.low, c.close,
           c.base_volume, c.quote_volume, c.source_event_at AS received_at,
           c.ingested_at AS published_at
    FROM public.crypto_candles_1m AS c
    JOIN public.crypto_instruments AS i ON i.id = c.instrument_id
    WHERE i.venue = 'upbit' AND i.product = 'spot'
      AND i.venue_symbol IN ({selected})
      AND c.is_closed AND c.source = 'upbit_rest_1m'
      AND c.time >= '{start.isoformat()}' AND c.time < '{end.isoformat()}'
    ORDER BY i.venue_symbol, c.time;
    COMMIT;
    """
    result = subprocess.run(
        ["psql", "-X", "--csv", "--quiet", "--no-password", "-v", "ON_ERROR_STOP=1"],
        input=query,
        capture_output=True,
        text=True,
        env={**os.environ, "PGDATABASE": dsn},
        timeout=60,
        check=False,
    )
    if result.returncode:
        raise ValueError(f"Python candle query failed (psql exit {result.returncode})")
    return csv.DictReader(result.stdout.splitlines())


def shadow_rows(path, start, end, markets):
    rows = {}
    with open(path, encoding="utf-8") as file:
        for line in file:
            row = json.loads(line)
            at = minute(row["time"])
            if row["market"] not in markets or not start <= at < end:
                continue
            key = row["market"], at
            # A restart can append a REST duplicate of a previous WS row.
            if key not in rows or (
                rows[key]["source"] != "upbit_ws_1m" and row["source"] == "upbit_ws_1m"
            ):
                rows[key] = row
    return rows


def compare(shadow, python, markets):
    report = {}
    for market in markets:
        keys = sorted(key for key in shadow.keys() | python.keys() if key[0] == market)
        item = report[market] = {
            "matched_minutes": 0,
            "ohlcv_differences": [],
            "missing_in_shadow": [],
            "missing_in_python": [],
            "latency_after_close_seconds": {},
        }
        latency = {"shadow_ws": [], "shadow_rest": [], "python": [], "shadow_ws_minus_python": []}
        for key in keys:
            at = key[1]
            left, right = shadow.get(key), python.get(key)
            if left is None or right is None:
                field = "missing_in_shadow" if left is None else "missing_in_python"
                item[field].append(at.isoformat())
                continue
            item["matched_minutes"] += 1
            changes = {
                field: {"shadow": left[field], "python": right[field]}
                for field in VALUES
                if Decimal(left[field]) != Decimal(right[field])
            }
            if changes:
                item["ohlcv_differences"].append({"time": at.isoformat(), "values": changes})
            close = at + timedelta(minutes=1)
            shadow_delay = (as_utc(left["published_at"]) - close).total_seconds()
            python_delay = (as_utc(right["published_at"]) - close).total_seconds()
            if left["source"] == "upbit_ws_1m":
                latency["shadow_ws"].append(shadow_delay)
                latency["shadow_ws_minus_python"].append(shadow_delay - python_delay)
            else:
                latency["shadow_rest"].append(shadow_delay)
            latency["python"].append(python_delay)
        for source, samples in latency.items():
            item["latency_after_close_seconds"][source] = (
                {"count": len(samples), "min": min(samples), "median": statistics.median(samples),
                 "max": max(samples)} if samples else {"count": 0}
            )
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("shadow_file")
    parser.add_argument("--from", dest="start", required=True, type=minute)
    parser.add_argument("--until", required=True, type=minute)
    parser.add_argument("--market", required=True, action="append", help="repeat for each shared market")
    args = parser.parse_args()
    markets = sorted(set(args.market))
    if args.start >= args.until or not all(MARKET.fullmatch(market) for market in markets):
        parser.error("provide an increasing time window and valid KRW markets")
    try:
        shadow = shadow_rows(args.shadow_file, args.start, args.until, markets)
        python = {
            (row["market"], minute(row["time"])): row
            for row in python_rows(args.start, args.until, markets)
        }
        report = compare(shadow, python, markets)
    except (OSError, ValueError, ArithmeticError, KeyError, subprocess.TimeoutExpired) as error:
        print(f"compare-upbit-minute: {error}", file=sys.stderr)
        return 2
    print(json.dumps(report, indent=2))
    if any(
        not item["matched_minutes"] or item["missing_in_shadow"]
        or item["missing_in_python"] or item["ohlcv_differences"]
        for item in report.values()
    ):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
