"""Compare one regular XKRX session of dry-run JSONL against a read-only AT export."""

import argparse
from collections import Counter
from datetime import date, datetime, time, timedelta
from decimal import Decimal
import json
from zoneinfo import ZoneInfo

KST = ZoneInfo("Asia/Seoul")
KEYS = {
    "breadth": ("market", "trade_date", "observed_at"),
    "investor_groups": ("market", "trade_date", "investor_code"),
    "deposit_credit": ("bizdate",),
    "investor_intraday": ("venue", "market", "provider_at", "investor_code"),
    "revisions": ("market", "trade_date", "investor_code", "revision_seq"),
}
FLOW = ("net_amount", "buy_amount", "sell_amount", "buy_quantity", "sell_quantity")
NUMERIC = (*FLOW, "customer_deposit", "credit_loan", "credit_loan_diff", "beneficiary_certificate")


def timestamp(value):
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError(f"timestamp requires a UTC offset: {value}")
    return parsed.astimezone(KST)


def normalize(row):
    row = dict(row)
    for field in NUMERIC:
        if row.get(field) is not None:
            row[field] = Decimal(row[field])
    for field in ("first_received_at", "provider_at", "observed_at"):
        if field in row:
            row[field] = timestamp(row[field])
    if row["source"] != "naver":
        raise ValueError("unexpected source in comparison input")
    return row


def load(path):
    with open(path, encoding="utf-8") as file:
        for line in file:
            if line.strip():
                yield json.loads(line, parse_float=Decimal)


def key(table, row):
    return tuple(row[field] for field in KEYS[table])


def replay(captures, baseline):
    known = {}
    for row in baseline["investor_groups"].values():
        known[key("investor_groups", row)] = row, False, 0
    for row in sorted(baseline["revisions"].values(), key=lambda row: row["revision_seq"]):
        group = key("investor_groups", row)
        _, confirmed, _ = known.get(group, (None, False, 0))
        known[group] = row, confirmed or row["basis"] == "confirmed", row["revision_seq"]

    current = {table: dict(rows) for table, rows in baseline.items()}
    for capture in captures:
        slot = timestamp(capture["slot"])
        max_lag = timedelta(minutes=2 if capture["mode"] == "intraday" else 15)
        def observation(raw):
            row = normalize(raw)
            if not slot <= row["first_received_at"] < slot + max_lag:
                raise ValueError(f"invalid first receipt for slot {slot}")
            return row

        for table in KEYS.keys() - {"revisions"}:
            for raw in capture.get(table, ()):
                row = observation(raw)
                identity = key(table, row)
                if identity not in current[table]:
                    current[table][identity] = row
                    if table == "investor_groups":
                        known.setdefault(identity, (row, False, 0))
        for market in capture.get("confirmations", ()):
            is_confirmed = market["basis"] == "confirmed"
            for raw in market["observed"]:
                row = observation(raw)
                group = key("investor_groups", row)
                prior, confirmed, seq = known.get(group, (None, False, 0))
                if confirmed and not is_confirmed:
                    continue
                if prior and all(prior[field] == row[field] for field in FLOW):
                    if confirmed or not is_confirmed:
                        continue
                row.update(revision_seq=seq + 1, basis=market["basis"])
                current["revisions"][key("revisions", row)] = row
                known[group] = row, is_confirmed, seq + 1
    return {table: [row for k, row in rows.items() if k not in baseline[table]]
            for table, rows in current.items()}


def comparable(table, row, start, end, daily_slots):
    row = dict(row)
    received = row.pop("first_received_at")
    if not start <= received < end:
        raise ValueError(f"{table} first receipt outside comparison window: {received}")
    if table == "breadth":
        observed = row.pop("observed_at")
        matching = [slot for slot in daily_slots if slot <= observed < slot + timedelta(minutes=15)]
        if len(matching) != 1 or observed != received:
            raise ValueError(f"invalid breadth observation or receipt: {observed}, {received}")
        row["slot"] = matching[0]
    return tuple(sorted(row.items()))


def compare(day, capture_path, export_path):
    def at(hour, minute=0):
        return datetime.combine(day, time(hour, minute), KST)

    start, end = at(8), at(20, 2)
    daily_slots = (at(15, 40), at(18, 30))
    expected = {("daily", slot) for slot in daily_slots}
    expected.add(("confirm", at(10, 5)))
    expected.update(("intraday", start + timedelta(minutes=i)) for i in range(0, 721, 2))
    captures = list(load(capture_path))
    actual = Counter((c["mode"], timestamp(c["slot"])) for c in captures)
    if actual != Counter(expected):
        raise ValueError(
            f"capture slots differ: {sum((Counter(expected) - actual).values())} missing, "
            f"{sum((actual - Counter(expected)).values())} extra or duplicate"
        )
    if any(c["status"] != "ok" for c in captures):
        raise ValueError("each scheduled capture must succeed")
    captures.sort(key=lambda c: timestamp(c["slot"]))

    baseline = {table: {} for table in KEYS}
    reference = {table: [] for table in KEYS}
    for item in load(export_path):
        table = item["table"]
        row = normalize(item["row"])
        received = row["first_received_at"]
        if received < start:
            baseline[table][key(table, row)] = row
        elif received < end:
            reference[table].append(row)
    replayed = replay(captures, baseline)
    report = {}
    for table in KEYS:
        got, want = [
            Counter(comparable(table, row, start, end, daily_slots) for row in rows)
            for rows in (replayed[table], reference[table])
        ]
        report[table] = {
            "candidate": sum(got.values()),
            "reference": sum(want.values()),
            "candidate_only": sum((got - want).values()),
            "reference_only": sum((want - got).values()),
        }
    parity = all(r["candidate_only"] == r["reference_only"] == 0 for r in report.values())
    return {"session": str(day), "slots": len(captures), "parity": parity, "rows": report}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session", type=date.fromisoformat, required=True)
    parser.add_argument("--captures", required=True)
    parser.add_argument("--at-export", required=True)
    args = parser.parse_args()
    try:
        report = compare(args.session, args.captures, args.at_export)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        parser.error(str(exc))
    print(json.dumps(report, indent=2))
    return 0 if report["parity"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
