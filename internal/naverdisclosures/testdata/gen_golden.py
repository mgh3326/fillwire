"""Generate the fixture from AT 1bb47c5809b without importing its HTTP client."""
import json
import subprocess
import sys
import types
from datetime import date, datetime
from pathlib import Path

root = Path(__file__).parent
source = subprocess.check_output(
    ["git", "-C", sys.argv[1], "show",
     "1bb47c5809b:app/services/market_events/naver_disclosures.py"],
    text=True,
)
# httpx appears only in the adapter, which this offline generator never calls.
sys.modules["httpx"] = types.ModuleType("httpx")
at = types.ModuleType("at_naver_disclosures")
sys.modules[at.__name__] = at
exec(compile(source, "AT naver_disclosures.py", "exec"), at.__dict__)

symbol = "005930"
day = date(2026, 12, 21)
dart = [
    at.DartDisclosureMatch("dart", symbol, day, "분기보고서 (Ａ)", "20261221000123"),
    at.DartDisclosureMatch("dart", symbol, day, "주요사항보고서", "20261221000124"),
    at.DartDisclosureMatch("dart", symbol, day, "주요사항보고서", "20261221000125"),
]
received = datetime.fromisoformat("2026-12-21T01:02:03+00:00")
events = []
for raw in json.loads((root / "naver_disclosure.json").read_text()):
    row = at.parse_disclosure(symbol, raw)
    events.append(at.disclosure_event(
        row, first_received_at=received, dart_rcept_no=at.match_dart_receipt(row, dart),
        raw_payload=raw,
    ))

def encode(value):
    return value.isoformat().replace("+00:00", "Z")

(root / "at_golden.json").write_text(
    json.dumps(events, default=encode, ensure_ascii=False, indent=2) + "\n"
)
