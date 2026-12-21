"""Generate KR trading flag parity fixtures and goldens from auto_trader origin/main.

Run with the auto_trader checkout path and this directory as arguments:

  python3 internal/krtradingflags/testdata/gen_goldens.py /tmp/at-krflags internal/krtradingflags/testdata

The script builds the two KIS master zip fixtures from the public spec's full
field-width tables (the same tables auto_trader tests/services/kr_trading_flags/
test_kis_master.py uses), parses them with auto_trader's
app/services/kr_trading_flags parsers, and writes the golden observations.
It opens no database and no network connection; the httpx stub only lets
naver_status.py import without httpx installed.
"""

from __future__ import annotations

import json
import sys
import types
import zipfile
from pathlib import Path

AT_ROOT = Path(sys.argv[1]).resolve()
OUT = Path(sys.argv[2]).resolve()
sys.path.insert(0, str(AT_ROOT))

try:
    import httpx  # noqa: F401
except ImportError:
    stub = types.ModuleType("httpx")
    stub.Timeout = lambda *a, **k: None
    stub.AsyncClient = object
    sys.modules["httpx"] = stub

from app.services.kr_trading_flags import vocabulary as v  # noqa: E402
from app.services.kr_trading_flags.kis_master import parse_kis_master_line  # noqa: E402
from app.services.kr_trading_flags.naver_status import parse_naver_status_payload  # noqa: E402

# Field widths exactly as in open-trading-api stocks_info/kis_{kospi,kosdaq}_code_mst.py
KOSPI_WIDTHS = (
    2, 1, 4, 4, 4, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
    1, 1, 1, 1, 1, 1, 9, 5, 5, 1, 1, 1, 2, 1, 1, 1, 2, 2, 2, 3, 1, 3, 12, 12,
    8, 15, 21, 2, 7, 1, 1, 1, 1, 1, 9, 9, 9, 5, 9, 8, 9, 3, 1, 1, 1,
)
KOSDAQ_WIDTHS = (
    2, 1, 4, 4, 4, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
    1, 9, 5, 5, 1, 1, 1, 2, 1, 1, 1, 2, 2, 2, 3, 1, 3, 12, 12, 8, 15, 21, 2, 7,
    1, 1, 1, 1, 9, 9, 9, 5, 9, 8, 9, 3, 1, 1, 1,
)
KOSPI_IDX = {"trading_halt": 34, "delisting_trade": 35, "management": 36, "market_alert": 37}
KOSDAQ_IDX = {"trading_halt": 29, "delisting_trade": 30, "management": 31, "market_alert": 32}


def offsets(widths: tuple[int, ...]) -> list[int]:
    out, total = [], 0
    for w in widths:
        out.append(total)
        total += w
    return out


def row(symbol: str, widths: tuple[int, ...], idx: dict[str, int], values: dict[str, str]) -> str:
    head = symbol.ljust(9) + "KR7" + symbol.ljust(9, "0")[:9] + "  " + "테스트종목"
    tail = [" "] * sum(widths)
    starts = offsets(widths)
    for field, text in values.items():
        start = starts[idx[field]]
        width = widths[idx[field]]
        for i, ch in enumerate(text.ljust(width)[:width]):
            tail[start + i] = ch
    return head + "".join(tail)


KOSPI_ROWS = [
    row("224060", KOSPI_WIDTHS, KOSPI_IDX, {"trading_halt": "N", "delisting_trade": "N", "management": "Y", "market_alert": "01"}),
    row("031860", KOSPI_WIDTHS, KOSPI_IDX, {"trading_halt": "Y", "delisting_trade": "N", "management": "N", "market_alert": "00"}),
    row("005930", KOSPI_WIDTHS, KOSPI_IDX, {"trading_halt": " ", "delisting_trade": "X", "management": "Y", "market_alert": "99"}),
    "short",
    row("12", KOSPI_WIDTHS, KOSPI_IDX, {}),
]
KOSDAQ_ROWS = [
    row("068270", KOSDAQ_WIDTHS, KOSDAQ_IDX, {"trading_halt": "N", "delisting_trade": "Y", "management": "N", "market_alert": "03"}),
    row("247540", KOSDAQ_WIDTHS, KOSDAQ_IDX, {"trading_halt": "Y", "delisting_trade": "N", "management": "Y", "market_alert": "02"}),
]


def write_zip(path: Path, member: str, lines: list[str]) -> None:
    payload = "\r\n".join(lines).encode("cp949") + b"\r\n"
    info = zipfile.ZipInfo(member, date_time=(2026, 11, 25, 0, 0, 0))
    info.compress_type = zipfile.ZIP_DEFLATED
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(info, payload)


def jsonable(obs: v.FlagObservation) -> dict[str, object]:
    return {
        "symbol": obs.symbol,
        "category": obs.category,
        "state": obs.state,
        "source": obs.source,
        "raw_code": obs.raw_code,
        "reason_code": obs.reason_code,
        "effective_date": obs.effective_date.isoformat() if obs.effective_date else None,
    }


def main() -> None:
    write_zip(OUT / "kospi_code.mst.zip", "kospi_code.mst", KOSPI_ROWS)
    write_zip(OUT / "kosdaq_code.mst.zip", "kosdaq_code.mst", KOSDAQ_ROWS)

    kis_obs: list[dict[str, object]] = []
    skipped = 0
    for zip_name, exchange in (("kospi_code.mst.zip", "KOSPI"), ("kosdaq_code.mst.zip", "KOSDAQ")):
        with zipfile.ZipFile(OUT / zip_name) as archive:
            member = zip_name.removesuffix(".zip")
            content = archive.read(member).decode("cp949")
        for line in content.splitlines():
            line = line.rstrip("\r\n")
            if not line.strip():
                continue
            parsed = parse_kis_master_line(line, exchange=exchange)
            if parsed is None:
                skipped += 1
                continue
            kis_obs.extend(jsonable(o) for o in parsed)
    kis_obs.sort(key=lambda o: (o["symbol"], o["category"]))
    (OUT / "kis_master_golden.json").write_text(
        json.dumps({"skipped_rows": skipped, "observations": kis_obs}, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )

    payload = json.loads((OUT / "naver_management_sample.json").read_text(encoding="utf-8"))
    naver_obs, naver_skipped = parse_naver_status_payload(payload)
    rows = sorted((jsonable(o) for o in naver_obs), key=lambda o: (o["symbol"], o["category"]))
    (OUT / "naver_golden.json").write_text(
        json.dumps({"skipped_items": naver_skipped, "observations": rows}, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


if __name__ == "__main__":
    main()
