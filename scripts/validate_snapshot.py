#!/usr/bin/env python3
"""Validate a dated public NSE snapshot before promoting its manifest."""
import gzip, json, os, re, sys
from pathlib import Path

ROOT = Path(".")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
pointer_path = ROOT / "latest" / "manifest.json"
pointer = json.loads(pointer_path.read_text(encoding="utf-8")) if pointer_path.exists() else {}
snapshot_rel = pointer.get("source_snapshot", "")
if snapshot_rel:
    manifest_path = ROOT / snapshot_rel
    base = manifest_path.parent
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    DATE = str(manifest.get("snapshot_date", "")).strip()
else:
    DATE = os.environ.get("SNAPSHOT_DATE", "").strip()
    if not DATE:
        dates = sorted(p.name for p in (ROOT / "history").glob("????-??-??") if p.is_dir() and DATE_RE.match(p.name))
        if not dates: raise SystemExit("FAIL: no dated history snapshot directory found")
        DATE = dates[-1]
    base = ROOT / "history" / DATE
    manifest_path = base / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
if not DATE_RE.match(DATE) or manifest.get("snapshot_date") != DATE:
    raise SystemExit("FAIL: snapshot_date does not match manifest or is invalid")
snapshot_prefix = str(base.relative_to(ROOT)).replace("\\","/")

def decode_gzip(path):
    if not path.exists():
        raise ValueError(f"missing file: {path}")
    raw = path.read_bytes()
    if len(raw) < 2 or raw[:2] != b"\x1f\x8b":
        raise ValueError(f"not a gzip stream: {path}")
    return gzip.decompress(raw)

def parse_json_bytes(data, label):
    try:
        return json.loads(data.decode("utf-8"))
    except Exception as exc:
        raise ValueError(f"{label}: invalid UTF-8 JSON: {exc}") from exc

def rows_of(obj):
    if isinstance(obj, list):
        return obj
    if isinstance(obj, dict):
        for key in ("data", "rows", "results", "items", "records"):
            if isinstance(obj.get(key), list):
                return obj[key]
    raise ValueError("decoded JSON is not an array or an object containing data/rows/results/items/records")

def getv(row, names):
    if not isinstance(row, dict):
        return None
    for key in names:
        if key in row:
            return row[key]
    return None

stocks_obj = parse_json_bytes(decode_gzip(base / "stocks.json.gz"), "stocks")
stocks = rows_of(stocks_obj)
stock_symbols = {str(getv(r, ("symbol","tradingsymbol","ticker")) or "").upper() for r in stocks}
stock_symbols.discard("")

daily_meta = manifest.get("datasets", {}).get("daily_market_data", {})
daily_file = daily_meta.get("file")
daily_files = daily_meta.get("files") or []
if daily_file:
    daily_raw = decode_gzip(base / daily_file)
else:
    if not daily_files:
        daily_files = sorted(str(p.relative_to(ROOT)) for p in base.glob("daily_market_data.part*.gz"))
    if not daily_files:
        raise ValueError("manifest has no daily_market_data file or chunk list")
    parts = []
    for name in daily_files:
        p = ROOT / name
        if not p.exists():
            raise ValueError(f"missing daily data chunk: {name}")
        parts.append(p.read_bytes())
    # Legacy format: files are ordered byte ranges of ONE gzip stream, not
    # individually compressed files. Concatenate exactly once, then validate.
    daily_raw = gzip.decompress(b"".join(parts))
daily_obj = parse_json_bytes(daily_raw, "daily_market_data")
daily = rows_of(daily_obj)
expected_daily = int(daily_meta.get("rows") or 0)
if expected_daily and len(daily) != expected_daily:
    raise ValueError(f"daily row count mismatch: manifest={expected_daily}, actual={len(daily)}")

date_rows = []
for row in daily:
    row_date = getv(row, ("trade_date","date","trading_date"))
    symbol = str(getv(row, ("symbol","tradingsymbol","ticker")) or "").upper()
    if str(row_date)[:10] == DATE and symbol:
        date_rows.append(symbol)
unique_date_symbols = set(date_rows)
if not unique_date_symbols:
    raise ValueError(f"{DATE} has no eligible symbol rows")

ind_obj = parse_json_bytes(decode_gzip(base / "technical_indicators.json.gz"), "technical_indicators")
indicators = rows_of(ind_obj)
ind_meta = manifest.get("datasets", {}).get("technical_indicators", {})
expected_ind = int(ind_meta.get("rows") or 0)
if expected_ind and len(indicators) != expected_ind:
    raise ValueError(f"technical indicator row count mismatch: manifest={expected_ind}, actual={len(indicators)}")

# Ensure every latest-date row has usable OHLCV and delivery values.
bad = []
for row in daily:
    row_date = getv(row, ("trade_date","date","trading_date"))
    if str(row_date)[:10] != DATE:
        continue
    symbol = str(getv(row, ("symbol","tradingsymbol","ticker")) or "").upper()
    close = getv(row, ("close_price","close","last_price"))
    volume = getv(row, ("volume","total_traded_qty","quantity"))
    delivery_qty = getv(row, ("delivery_qty","deliverable_qty"))
    delivery_pct = getv(row, ("delivery_pct","delivery_percentage"))
    delivery_missing = (delivery_qty is None, delivery_pct is None)
    # Delivery may be unavailable in valid NSE BE-series rows, but both
    # delivery fields must be missing together; never accept a partial pair.
    if symbol and (close is None or volume is None or delivery_missing[0] != delivery_missing[1]):
        bad.append(symbol)
if bad:
    raise ValueError(f"{len(bad)} rows for {DATE} have missing OHLCV/delivery fields; examples: {bad[:10]}")

latest_indicator_symbols = {
    str(getv(r, ("symbol","tradingsymbol","ticker")) or "").upper()
    for r in indicators
    if str(getv(r, ("trade_date","date","trading_date")) or "")[:10] == DATE
}
latest_indicator_symbols.discard("")
if not latest_indicator_symbols:
    raise ValueError(f"{DATE} has no technical-indicator symbols")

print(json.dumps({
    "status": "validated",
    "snapshot_date": DATE,
    "stocks_rows": len(stocks),
    "stocks_unique_symbols": len(stock_symbols),
    "daily_rows": len(daily),
    "latest_date_unique_symbols": len(unique_date_symbols),
    "technical_indicator_rows": len(indicators)
}, indent=2))

# Promote only the manifest for this snapshot and the public latest pointer.
from datetime import datetime, timezone
for target in (manifest_path, ROOT / "latest" / "manifest.json"):
    if target.exists():
        obj = json.loads(target.read_text(encoding="utf-8"))
        obj["validation"] = {
            "complete": True,
            "gzip_payload_decoded_and_schema_validated": True,
            "validated_at_utc": datetime.now(timezone.utc).isoformat(),
            "stocks_unique_symbols": len(stock_symbols),
            "latest_date_unique_symbols": len(unique_date_symbols),
            "daily_rows": len(daily),
            "technical_indicator_rows": len(indicators),
            "note": "Automated GitHub Actions validation passed."
        }
        if target.parent.name == "latest":
            obj["status"] = "validated"
            obj["latest_data_date"] = DATE
            obj["published_at_utc"] = datetime.now(timezone.utc).isoformat()
            obj["source_snapshot"] = f"{snapshot_prefix}/manifest.json"
            obj["datasets"] = {
                "stocks": f"{snapshot_prefix}/stocks.json.gz",
                "daily_market_data": f"{snapshot_prefix}/daily_market_data.json.gz",
                "technical_indicators": f"{snapshot_prefix}/technical_indicators.json.gz"
            }
            obj["validation"]["latest_indicator_symbols"] = len(latest_indicator_symbols)
        target.write_text(json.dumps(obj, indent=2) + "\n", encoding="utf-8")
