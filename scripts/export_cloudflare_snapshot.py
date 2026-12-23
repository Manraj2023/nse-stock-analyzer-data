#!/usr/bin/env python3
"""Fetch a consistent, paginated read-only snapshot from the Cloudflare Worker."""
import gzip, json, os, pathlib, sys, urllib.error, urllib.parse, urllib.request
from datetime import datetime, timezone

BASE = os.environ["WORKER_URL"].rstrip("/")
TOKEN = os.environ["APP_ACCESS_TOKEN"]
OUT = pathlib.Path(".")
TABLES = ("stocks", "daily_market_data", "technical_indicators")
PAGE_SIZE = 1000

def fetch_page(table, offset):
    query = urllib.parse.urlencode({"table": table, "offset": offset, "limit": PAGE_SIZE})
    req = urllib.request.Request(
        f"{BASE}/api/admin/export-backup?{query}",
        headers={
            "Authorization": f"Bearer {TOKEN}",
            "Accept": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
            "Accept-Language": "en-US,en;q=0.9",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=90) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", "replace")[:500]
        raise RuntimeError(f"Worker export failed for {table} offset {offset}: HTTP {exc.code}: {body}") from exc
    if not payload.get("ok") or payload.get("table") != table:
        raise RuntimeError(f"Unexpected Worker export response for {table} offset {offset}")
    return payload

def export_table(table):
    rows, offset, expected_total = [], 0, None
    while True:
        page = fetch_page(table, offset)
        if expected_total is None:
            expected_total = int(page.get("total") or 0)
        elif int(page.get("total") or 0) != expected_total:
            raise RuntimeError(f"{table} changed during export (total count changed); retry the export")
        batch = page.get("rows")
        if not isinstance(batch, list):
            raise RuntimeError(f"{table} page {offset} has no rows array")
        rows.extend(batch)
        next_offset = page.get("nextOffset")
        if next_offset is None:
            break
        if int(next_offset) <= offset or int(next_offset) != offset + len(batch):
            raise RuntimeError(f"{table} pagination did not advance safely")
        offset = int(next_offset)
    if len(rows) != expected_total:
        raise RuntimeError(f"{table} export incomplete: expected {expected_total}, received {len(rows)}")
    return rows

def write_gzip(path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    with open(path, "wb") as f:
        with gzip.GzipFile(fileobj=f, mode="wb", mtime=0) as gz:
            gz.write(raw)
    # Immediate round-trip check before this file can be committed.
    with gzip.open(path, "rb") as gz:
        check = json.loads(gz.read().decode("utf-8"))
    if check != obj:
        raise RuntimeError(f"gzip round-trip mismatch: {path}")

data = {table: export_table(table) for table in TABLES}
daily = data["daily_market_data"]
dates = [str(r.get("trade_date", ""))[:10] for r in daily if r.get("trade_date")]
if not dates:
    raise RuntimeError("Cloudflare daily_market_data export is empty; refusing to publish")
snapshot_date = max(dates)
stocks = data["stocks"]
indicators = data["technical_indicators"]
base = pathlib.Path("history") / snapshot_date
write_gzip(base / "stocks.json.gz", stocks)
write_gzip(base / "daily_market_data.json.gz", daily)
write_gzip(base / "technical_indicators.json.gz", indicators)

latest_rows = [r for r in daily if str(r.get("trade_date", ""))[:10] == snapshot_date]
unique_symbols = {str(r.get("symbol", "")).upper() for r in latest_rows if r.get("symbol")}
bad_rows = [r for r in latest_rows if r.get("symbol") and (r.get("close_price") is None or r.get("volume") is None)]
if len(unique_symbols) < 600:
    raise RuntimeError(f"Latest date {snapshot_date} contains only {len(unique_symbols)} unique symbols; minimum is 600")
if bad_rows:
    raise RuntimeError(f"Latest date {snapshot_date} contains {len(bad_rows)} rows missing close_price/volume")

manifest = {
    "schema_version": 1,
    "snapshot_date": snapshot_date,
    "source": "Cloudflare Worker authenticated read-only D1 export",
    "exported_at_utc": datetime.now(timezone.utc).isoformat(),
    "datasets": {
        "stocks": {"file": "stocks.json.gz", "rows": len(stocks), "content_encoding": "gzip", "validated_round_trip": True},
        "daily_market_data": {"file": "daily_market_data.json.gz", "rows": len(daily), "content_encoding": "gzip", "validated_round_trip": True},
        "technical_indicators": {"file": "technical_indicators.json.gz", "rows": len(indicators), "content_encoding": "gzip", "validated_round_trip": True},
    },
    "validation": {
        "complete": False,
        "gzip_payload_decoded_and_schema_validated": False,
        "note": "Freshly exported from Cloudflare D1; final schema validation runs in GitHub Actions before publication."
    }
}
(base / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
latest = {
    "schema_version": 1,
    "status": "validation_pending",
    "latest_data_date": snapshot_date,
    "published_at_utc": datetime.now(timezone.utc).isoformat(),
    "source_snapshot": f"history/{snapshot_date}/manifest.json",
    "datasets": {
        "stocks": f"history/{snapshot_date}/stocks.json.gz",
        "daily_market_data": f"history/{snapshot_date}/daily_market_data.json.gz",
        "technical_indicators": f"history/{snapshot_date}/technical_indicators.json.gz"
    },
    "validation": {"complete": False, "gzip_payload_decoded_and_schema_validated": False,
                   "note": "Do not consume as production-ready until the validation job passes."}
}
(pathlib.Path("latest") / "manifest.json").write_text(json.dumps(latest, indent=2) + "\n", encoding="utf-8")
print(json.dumps({"snapshot_date": snapshot_date, "stocks": len(stocks), "daily_market_data": len(daily),
                  "latest_date_symbols": len(unique_symbols), "technical_indicators": len(indicators)}, indent=2))
