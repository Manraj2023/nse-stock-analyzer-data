#!/usr/bin/env python3
"""Publish one completed NSE trading session while retaining the prior public history."""
import gzip, json, os, pathlib, urllib.error, urllib.parse, urllib.request, shutil
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

BASE = os.environ["WORKER_URL"].rstrip("/")
TOKEN = os.environ["APP_ACCESS_TOKEN"]
ROOT = pathlib.Path(".")
PAGE_SIZE = 1000

def fetch_day(table, date):
    query = urllib.parse.urlencode({"table": table, "date": date})
    req = urllib.request.Request(
        f"{BASE}/api/admin/export-backup?{query}",
        headers={
            "Authorization": f"Bearer {TOKEN}",
            "Accept": "application/json",
            "User-Agent": "NSE-Analyzer-Daily-Publisher/2.1",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=120) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", "replace")[:500]
        raise RuntimeError(f"Daily export failed for {table} {date}: HTTP {exc.code}: {body}") from exc
    if not payload.get("ok") or payload.get("table") != table or payload.get("date") != date:
        raise RuntimeError(f"Unexpected daily export response for {table} {date}")
    rows = payload.get("rows")
    if not isinstance(rows, list):
        raise RuntimeError(f"{table} {date} response has no rows array")
    return rows

def rows_of(obj, label):
    if isinstance(obj, list):
        return obj
    if isinstance(obj, dict):
        for key in ("data", "rows", "results", "items", "records"):
            if isinstance(obj.get(key), list):
                return obj[key]
    raise RuntimeError(f"{label} is not an array or supported rows object")

def read_gzip_rows(path, label):
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        return rows_of(json.load(stream), label)

def write_gzip(path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    with open(path, "wb") as f:
        with gzip.GzipFile(fileobj=f, mode="wb", mtime=0) as gz:
            gz.write(raw)
    with gzip.open(path, "rt", encoding="utf-8") as gz:
        if json.load(gz) != obj:
            raise RuntimeError(f"gzip round-trip mismatch: {path}")

def row_key(row):
    return (
        str(row.get("exchange") or "NSE").upper(),
        str(row.get("symbol") or "").upper(),
        str(row.get("trade_date") or "")[:10],
    )

def merge_rows(old_rows, new_rows, label, date):
    merged = {row_key(row): row for row in old_rows if row_key(row)[1] and row_key(row)[2]}
    added = 0
    for row in new_rows:
        if str(row.get("trade_date") or "")[:10] != date:
            raise RuntimeError(f"{label} response included a row outside {date}")
        key = row_key(row)
        if not key[1]:
            raise RuntimeError(f"{label} contains a row without symbol")
        if key not in merged:
            added += 1
        merged[key] = row
    return sorted(merged.values(), key=lambda r: (str(r.get("trade_date") or ""), str(r.get("symbol") or ""))), added

# Use India local date: weekends/holidays with no NSE rows are harmless no-op runs.
snapshot_date = datetime.now(ZoneInfo("Asia/Kolkata")).date().isoformat()
daily_new = fetch_day("daily_market_data", snapshot_date)
if not daily_new:
    print(json.dumps({"status": "no_new_trading_session", "date": snapshot_date,
                      "message": "No NSE rows for today; previous validated publication remains active."}, indent=2))
    raise SystemExit(0)

latest_path = ROOT / "latest" / "manifest.json"
if not latest_path.exists():
    raise RuntimeError("No previous latest/manifest.json; refusing to publish without a validated history baseline.")
latest = json.loads(latest_path.read_text(encoding="utf-8"))
if latest.get("status") != "validated" or latest.get("validation", {}).get("complete") is not True:
    raise RuntimeError("Previous latest manifest is not validated; refusing to replace the app's working data.")
source_snapshot = latest.get("source_snapshot")
if not source_snapshot:
    raise RuntimeError("Latest manifest has no source_snapshot path.")
previous_manifest_path = ROOT / source_snapshot
previous_manifest = json.loads(previous_manifest_path.read_text(encoding="utf-8"))
previous_base = previous_manifest_path.parent
previous_datasets = previous_manifest.get("datasets", {})

def old_file(dataset):
    meta = previous_datasets.get(dataset, {})
    name = meta.get("file")
    if not name:
        raise RuntimeError(f"Previous snapshot is missing {dataset}.file")
    path = previous_base / name
    if not path.exists():
        raise RuntimeError(f"Previous snapshot file is missing: {path}")
    return path

stocks_path = old_file("stocks")
stocks = read_gzip_rows(stocks_path, "stocks")
active_symbols = {str(r.get("symbol") or "").upper() for r in stocks if str(r.get("active", 1)) == "1"}
if len(active_symbols) < 600:
    raise RuntimeError(f"Previous stock universe has only {len(active_symbols)} active symbols.")

daily_old = read_gzip_rows(old_file("daily_market_data"), "daily_market_data")
indicators_old = read_gzip_rows(old_file("technical_indicators"), "technical_indicators")
indicators_new = fetch_day("technical_indicators", snapshot_date)

latest_daily = [r for r in daily_new if str(r.get("trade_date") or "")[:10] == snapshot_date]
latest_symbols = {str(r.get("symbol") or "").upper() for r in latest_daily if r.get("symbol")}
if len(latest_symbols) < 600:
    raise RuntimeError(f"{snapshot_date} has only {len(latest_symbols)} daily symbols; minimum required is 600.")
missing = [r for r in latest_daily if r.get("close_price") is None or r.get("volume") is None
           or r.get("delivery_qty") is None or r.get("delivery_pct") is None]
if missing:
    raise RuntimeError(f"{snapshot_date} has {len(missing)} rows missing OHLCV/delivery fields.")
if not latest_symbols.issubset(active_symbols):
    raise RuntimeError("Today's daily rows include symbols not present in the previously validated stock universe.")

latest_indicator_symbols = {str(r.get("symbol") or "").upper() for r in indicators_new if r.get("symbol")}
if len(latest_indicator_symbols) < 600:
    raise RuntimeError(f"{snapshot_date} has only {len(latest_indicator_symbols)} technical-indicator symbols; minimum required is 600.")

daily_all, daily_added = merge_rows(daily_old, daily_new, "daily_market_data", snapshot_date)
indicators_all, indicators_added = merge_rows(indicators_old, indicators_new, "technical_indicators", snapshot_date)

base = ROOT / "history" / snapshot_date
base.mkdir(parents=True, exist_ok=True)
shutil.copyfile(stocks_path, base / "stocks.json.gz")
write_gzip(base / "daily_market_data.json.gz", daily_all)
write_gzip(base / "technical_indicators.json.gz", indicators_all)

now = datetime.now(timezone.utc).isoformat()
manifest = {
    "schema_version": 1,
    "snapshot_date": snapshot_date,
    "source": "Cloudflare D1 daily-session export merged with last validated public history",
    "exported_at_utc": now,
    "datasets": {
        "stocks": {"file": "stocks.json.gz", "rows": len(stocks), "content_encoding": "gzip", "validated_round_trip": True},
        "daily_market_data": {"file": "daily_market_data.json.gz", "rows": len(daily_all), "content_encoding": "gzip", "validated_round_trip": True,
                              "new_session_rows": len(daily_new), "new_session_symbols": len(latest_symbols)},
        "technical_indicators": {"file": "technical_indicators.json.gz", "rows": len(indicators_all), "content_encoding": "gzip", "validated_round_trip": True,
                                 "new_session_rows": len(indicators_new), "new_session_symbols": len(latest_indicator_symbols)},
    },
    "validation": {"complete": False, "gzip_payload_decoded_and_schema_validated": False,
                   "note": "Candidate only; GitHub Actions validates before latest manifest promotion."}
}
(base / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
latest_candidate = {
    "schema_version": 1,
    "status": "validation_pending",
    "latest_data_date": snapshot_date,
    "published_at_utc": now,
    "source_snapshot": f"history/{snapshot_date}/manifest.json",
    "datasets": {
        "stocks": f"history/{snapshot_date}/stocks.json.gz",
        "daily_market_data": f"history/{snapshot_date}/daily_market_data.json.gz",
        "technical_indicators": f"history/{snapshot_date}/technical_indicators.json.gz",
    },
    "validation": {"complete": False, "gzip_payload_decoded_and_schema_validated": False,
                   "note": "Do not consume until the validation job passes."}
}
latest_path.write_text(json.dumps(latest_candidate, indent=2) + "\n", encoding="utf-8")
print(json.dumps({"status": "candidate_ready", "snapshot_date": snapshot_date,
                  "new_daily_rows": len(daily_new), "new_daily_symbols": len(latest_symbols),
                  "new_indicator_rows": len(indicators_new), "new_indicator_symbols": len(latest_indicator_symbols),
                  "merged_daily_rows": len(daily_all), "merged_indicator_rows": len(indicators_all),
                  "daily_rows_added": daily_added, "indicator_rows_added": indicators_added}, indent=2))
