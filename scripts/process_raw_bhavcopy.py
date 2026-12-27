#!/usr/bin/env python3
"""Process committed NSE sec_bhavdata_full CSV files into an immutable, validated snapshot."""
import csv, gzip, hashlib, io, json, os, re, sys, zipfile
from datetime import datetime, timezone
from pathlib import Path
import pandas as pd
import numpy as np

ROOT=Path(".")
RAW=ROOT/"bhavcopy-raw"
LATEST=ROOT/"latest/manifest.json"
REQ=["SYMBOL","SERIES","DATE1","PREV_CLOSE","OPEN_PRICE","HIGH_PRICE","LOW_PRICE","CLOSE_PRICE","TTL_TRD_QNTY","DELIV_QTY","DELIV_PER"]

def rows_of(obj,label):
    if isinstance(obj,list): return obj
    if isinstance(obj,dict):
        for k in ("data","rows","results","items","records"):
            if isinstance(obj.get(k),list): return obj[k]
    raise ValueError(f"{label}: JSON rows not found")

def read_gz(path):
    with gzip.open(path,"rt",encoding="utf-8") as f: return rows_of(json.load(f),str(path))

def dump_gz(path,obj):
    path.parent.mkdir(parents=True,exist_ok=True)
    raw=json.dumps(obj,ensure_ascii=False,separators=(",",":"),allow_nan=False).encode()
    with path.open("wb") as f:
        with gzip.GzipFile(fileobj=f,mode="wb",mtime=0) as z: z.write(raw)

def num(s):
    return pd.to_numeric(s.astype(str).str.replace(",","",regex=False).str.strip().replace({"-":"","":"", "nan":""}),errors="coerce")

def parse_raw(source, label):
    df=pd.read_csv(io.BytesIO(source),dtype=str)
    df.columns=[str(c).strip().upper() for c in df.columns]
    missing=[c for c in REQ if c not in df.columns]
    if missing: raise ValueError(f"{label}: missing columns {missing}")
    df["SYMBOL"]=df["SYMBOL"].astype(str).str.strip().str.upper()
    df["SERIES"]=df["SERIES"].astype(str).str.strip().str.upper()
    dates=pd.to_datetime(df["DATE1"].astype(str).str.strip(),format="%d-%b-%Y",errors="coerce")
    if dates.isna().any(): dates=pd.to_datetime(df["DATE1"],dayfirst=True,errors="coerce")
    if dates.isna().any(): raise ValueError(f"{label}: invalid DATE1")
    df["__date"]=dates.dt.strftime("%Y-%m-%d")
    if df["__date"].nunique()!=1: raise ValueError(f"{label}: expected exactly one trading date")
    d=df[df.SERIES.isin(["EQ","BE"])].copy()
    if d.empty: raise ValueError(f"{label}: no EQ/BE rows")
    mapping={"open_price":"OPEN_PRICE","high_price":"HIGH_PRICE","low_price":"LOW_PRICE","close_price":"CLOSE_PRICE","prev_close":"PREV_CLOSE","volume":"TTL_TRD_QNTY","delivery_qty":"DELIV_QTY","delivery_pct":"DELIV_PER"}
    for out,col in mapping.items(): d[out]=num(d[col])
    d["symbol"]=d["SYMBOL"]; d["trade_date"]=d["__date"]
    if d.duplicated(["symbol","trade_date"]).any(): raise ValueError(f"{label}: duplicate symbol/date rows")
    # Delivery data can be unavailable in NSE source rows. Accept it only when
    # BOTH fields are unavailable; never coerce a missing delivery value to zero.
    delivery_missing=d[["delivery_qty","delivery_pct"]].isna()
    both_delivery_missing=delivery_missing.all(axis=1)
    one_delivery_missing=delivery_missing.any(axis=1) & ~both_delivery_missing
    if one_delivery_missing.any():
        raise ValueError(f"{label}: only one of DELIV_QTY/DELIV_PER is missing in {int(one_delivery_missing.sum())} EQ rows")
    required_numeric=[k for k in mapping if k not in ("delivery_qty","delivery_pct")]
    if d[required_numeric].isna().any().any():
        bad_fields=d[required_numeric].columns[d[required_numeric].isna().any()].tolist()
        raise ValueError(f"{label}: missing/non-numeric required values in {bad_fields}")
    bad=(d.high_price < d[["open_price","close_price","low_price"]].max(axis=1)) | (d.low_price > d[["open_price","close_price"]].min(axis=1))
    if bad.any(): raise ValueError(f"{label}: invalid OHLC rows={int(bad.sum())}")
    if d.symbol.nunique()<600: raise ValueError(f"{label}: only {d.symbol.nunique()} EQ/BE symbols; minimum is 600")
    date=d.trade_date.iloc[0]
    result=[]
    for r in d.itertuples():
        delivery_missing_row=pd.isna(r.delivery_qty) and pd.isna(r.delivery_pct)
        result.append({"exchange":"NSE","symbol":r.symbol,"trade_date":date,"open_price":float(r.open_price),"high_price":float(r.high_price),"low_price":float(r.low_price),"close_price":float(r.close_price),"prev_close":float(r.prev_close),"volume":int(r.volume),"delivery_qty":None if delivery_missing_row else int(r.delivery_qty),"delivery_pct":None if delivery_missing_row else float(r.delivery_pct),"delivery_value":None,"source_series":str(r.SERIES)})
    return result,date

def indicators(daily):
    out=[]
    df=pd.DataFrame(daily)
    for sym,g in df.groupby("symbol",sort=False):
        g=g.sort_values("trade_date").drop_duplicates("trade_date",keep="last").reset_index(drop=True)
        c=pd.to_numeric(g.close_price,errors="coerce"); h=pd.to_numeric(g.high_price,errors="coerce"); l=pd.to_numeric(g.low_price,errors="coerce")
        delta=c.diff(); gain=delta.clip(lower=0); loss=-delta.clip(upper=0)
        ag=gain.ewm(alpha=1/14,adjust=False,min_periods=14).mean(); al=loss.ewm(alpha=1/14,adjust=False,min_periods=14).mean()
        rsi=100-100/(1+ag/al.replace(0,np.nan)); rsi=rsi.where(al!=0,100)
        e12=c.ewm(span=12,adjust=False,min_periods=12).mean(); e26=c.ewm(span=26,adjust=False,min_periods=26).mean()
        macd=e12-e26; sig=macd.ewm(span=9,adjust=False,min_periods=9).mean()
        up=h.diff(); down=-l.diff(); pdm=up.where((up>down)&(up>0),0.0); mdm=down.where((down>up)&(down>0),0.0)
        tr=pd.concat([h-l,(h-c.shift()).abs(),(l-c.shift()).abs()],axis=1).max(axis=1)
        atr=tr.ewm(alpha=1/14,adjust=False,min_periods=14).mean()
        pdi=100*pdm.ewm(alpha=1/14,adjust=False,min_periods=14).mean()/atr.replace(0,np.nan)
        mdi=100*mdm.ewm(alpha=1/14,adjust=False,min_periods=14).mean()/atr.replace(0,np.nan)
        dx=100*(pdi-mdi).abs()/(pdi+mdi).replace(0,np.nan); adx=dx.ewm(alpha=1/14,adjust=False,min_periods=14).mean()
        cols={"rsi_14":rsi,"sma_20":c.rolling(20,min_periods=20).mean(),"sma_50":c.rolling(50,min_periods=50).mean(),"sma_200":c.rolling(200,min_periods=200).mean(),"ema_9":c.ewm(span=9,adjust=False,min_periods=9).mean(),"ema_21":c.ewm(span=21,adjust=False,min_periods=21).mean(),"macd":macd,"macd_signal":sig,"adx_14":adx}
        for i,row in g.iterrows():
            x={"symbol":str(sym),"trade_date":str(row.trade_date)[:10]}
            for k,s in cols.items():
                v=s.iloc[i]; x[k]=None if pd.isna(v) or not np.isfinite(float(v)) else round(float(v),6)
            out.append(x)
    return sorted(out,key=lambda x:(x["trade_date"],x["symbol"]))

def main():
    if not LATEST.exists(): raise ValueError("latest manifest missing")
    latest=json.loads(LATEST.read_text())
    if latest.get("status")!="validated" or latest.get("validation",{}).get("complete") is not True: raise ValueError("Existing latest snapshot is not validated; refusing to modify")
    ds=latest["datasets"]
    stocks=read_gz(ROOT/ds["stocks"])
    daily=read_gz(ROOT/ds["daily_market_data"])
    raw_paths=sorted(p for p in RAW.rglob("*") if p.is_file() and p.suffix.lower() in (".csv",".zip"))
    if not raw_paths: print("No raw CSV/ZIP files found; nothing to do"); return
    raw_sources=[]
    for p in raw_paths:
        blob=p.read_bytes()
        if p.suffix.lower()==".csv":
            raw_sources.append((str(p).replace("\\","/"),blob))
        else:
            try:
                with zipfile.ZipFile(io.BytesIO(blob)) as zf:
                    for info in sorted(zf.infolist(),key=lambda x:x.filename.lower()):
                        if info.is_dir() or not info.filename.lower().endswith(".csv"): continue
                        if info.filename.startswith("__MACOSX/") or "/__MACOSX/" in info.filename: continue
                        if info.file_size > 100*1024*1024: raise ValueError(f"{p}:{info.filename}: CSV exceeds 100 MB safety limit")
                        raw_sources.append((f"{str(p).replace(chr(92),'/')}!/{info.filename}",zf.read(info)))
            except zipfile.BadZipFile as exc:
                raise ValueError(f"{p}: invalid ZIP archive: {exc}") from exc
    if not raw_sources: raise ValueError("No CSV files found in raw CSV/ZIP uploads")
    incoming=[]; seen_files={}; seen_digests={}; filename_date_mismatches=[]
    def canonical_rows(items):
        fields=("symbol","trade_date","open_price","high_price","low_price","close_price","prev_close","volume","delivery_qty","delivery_pct","source_series")
        return sorted(tuple(item.get(k) for k in fields) for item in items)
    existing_by_date={}
    for item in daily:
        existing_by_date.setdefault(str(item.get("trade_date",""))[:10],[]).append(item)
    for label,blob in raw_sources:
        digest=hashlib.sha256(blob).hexdigest()
        rows,dt=parse_raw(blob,label)
        # Filename is a hint, not the source of truth. DATE1 inside a
        # structurally valid NSE file is authoritative; audit mismatches and
        # re-check against the existing snapshot before deciding to import.
        base=Path(label.split("!/",1)[0]).name
        match=re.fullmatch(r"sec_bhavdata_full_(\\d{2})(\\d{2})(\\d{4})\\.csv",base,re.IGNORECASE)
        expected=None
        if match:
            expected=f"{match.group(3)}-{match.group(2)}-{match.group(1)}"
        mismatch=bool(expected and expected != dt)
        if mismatch:
            filename_date_mismatches.append({"file":label,"filename_date":expected,"content_date":dt})
            old_rows=existing_by_date.get(dt,[])
            # If the complete source payload is already present for that date,
            # do not republish it merely because the filename date was wrong.
            if old_rows and canonical_rows(rows)==canonical_rows(old_rows):
                seen_files[label]={"sha256":digest,"trade_date":dt,"rows":0,"status":"duplicate_existing_snapshot","filename_date":expected}
                print(f"RECHECK_DUPLICATE_EXISTING_SNAPSHOT: {label}; filename_date={expected}; DATE1={dt}; unchanged data, not publishing")
                continue
            print(f"RECHECK_ACCEPTED_CONTENT_DATE: {label}; filename_date={expected}; DATE1={dt}; source rows differ or date absent, validating for merge")
        # Exact byte-for-byte duplicate uploads are harmless: keep the first
        # copy and record the duplicate, rather than counting its rows twice.
        if digest in seen_digests:
            seen_files[label]={"sha256":digest,"trade_date":dt,"rows":0,"duplicate_of":seen_digests[digest],"status":"byte_identical_duplicate"}
            print(f"Skipping byte-identical duplicate raw file: {label} (same content as {seen_digests[digest]})")
            continue
        seen_digests[digest]=label
        incoming.extend(rows); seen_files[label]={"sha256":digest,"trade_date":dt,"rows":len(rows),"status":"accepted_content_date" if mismatch else "accepted"}
    if not incoming:
        raise ValueError("No valid NSE rows found: all raw uploads were invalid, duplicates, or removed")
    inc=pd.DataFrame(incoming)
    if inc.duplicated(["symbol","trade_date"]).any():
        dups=inc[inc.duplicated(["symbol","trade_date"],keep=False)][["symbol","trade_date"]].head(10).to_dict("records")
        raise ValueError(f"Duplicate symbol/date across raw uploads: {dups}")
    keys={(r["symbol"],r["trade_date"]) for r in incoming}
    before=len(daily)
    daily=[r for r in daily if (str(r.get("symbol","")).upper(),str(r.get("trade_date",""))[:10]) not in keys]
    daily.extend(incoming); daily.sort(key=lambda r:(str(r["trade_date"]),str(r["symbol"])))
    smap={str(x.get("symbol","")).upper():dict(x) for x in stocks if x.get("symbol")}
    for sym in {r["symbol"] for r in incoming}:
        if sym not in smap: smap[sym]={"symbol":sym,"company_name":sym,"active":1,"exchange":"NSE"}
    stocks=sorted(smap.values(),key=lambda x:str(x.get("symbol","")))
    inds=indicators(daily)
    latest_date=max(str(r["trade_date"])[:10] for r in daily)
    latest_rows=[r for r in daily if str(r["trade_date"])[:10]==latest_date]
    latest_syms={r["symbol"] for r in latest_rows}
    latest_inds={r["symbol"] for r in inds if r["trade_date"]==latest_date and any(r.get(k) is not None for k in ("rsi_14","sma_20","sma_50","sma_200","ema_9","ema_21","macd","adx_14"))}
    if len(latest_syms)<600 or len(latest_inds)<600: raise ValueError(f"Latest date {latest_date}: symbols={len(latest_syms)}, indicator symbols={len(latest_inds)}; refusing promotion")
    # Full scanner-schema and key consistency checks across the retained history.
    daily_keys=[(str(r.get("symbol","")).upper(),str(r.get("trade_date",""))[:10]) for r in daily]
    if any(not sym or not re.fullmatch(r"\d{4}-\d{2}-\d{2}",dt) for sym,dt in daily_keys):
        raise ValueError("Daily history contains blank symbols or invalid trade dates")
    if len(daily_keys)!=len(set(daily_keys)): raise ValueError("Merged daily history contains duplicate symbol/trade_date keys")
    required=("open_price","high_price","low_price","close_price","prev_close","volume")
    legacy_delivery_unavailable=0
    for row in daily:
        missing=[k for k in required if row.get(k) is None]
        if missing: raise ValueError(f"Daily row missing required scanner fields: {row.get('symbol')} {row.get('trade_date')}: {missing}")
        delivery_missing=[k for k in ("delivery_qty","delivery_pct") if row.get(k) is None]
        if len(delivery_missing)==2:
            # Preserve legacy source gaps as null; never fabricate zero delivery.
            legacy_delivery_unavailable+=1
        elif delivery_missing:
            raise ValueError(f"Incomplete delivery fields: {row.get('symbol')} {row.get('trade_date')}: {delivery_missing}")
        o,h,l,c=(float(row[k]) for k in ("open_price","high_price","low_price","close_price"))
        if h < max(o,l,c) or l > min(o,c): raise ValueError(f"Invalid OHLC: {row.get('symbol')} {row.get('trade_date')}")
    indicator_keys=[(str(r.get("symbol","")).upper(),str(r.get("trade_date",""))[:10]) for r in inds]
    if len(indicator_keys)!=len(set(indicator_keys)): raise ValueError("Technical indicators contain duplicate symbol/trade_date keys")
    if set(indicator_keys)!=set(daily_keys): raise ValueError("Technical indicator keys do not exactly match daily history keys")

    run=os.environ.get("GITHUB_RUN_NUMBER","manual"); attempt=os.environ.get("GITHUB_RUN_ATTEMPT","1")
    folder=f"history/{latest_date}-r{run}-a{attempt}"
    out=ROOT/folder
    if out.exists(): raise ValueError(f"Snapshot path already exists: {folder}")
    dump_gz(out/"stocks.json.gz",stocks); dump_gz(out/"daily_market_data.json.gz",daily); dump_gz(out/"technical_indicators.json.gz",inds)
    # Round-trip and row-count validation before creating the latest pointer.
    for name,expected in [("stocks.json.gz",len(stocks)),("daily_market_data.json.gz",len(daily)),("technical_indicators.json.gz",len(inds))]:
        got=read_gz(out/name)
        if len(got)!=expected: raise ValueError(f"Round-trip row count mismatch for {name}")
    now=datetime.now(timezone.utc).isoformat()
    manifest={"schema_version":1,"snapshot_date":latest_date,"snapshot_id":folder.split("/")[-1],"source":"NSE sec_bhavdata_full raw CSV; idempotent historical merge; PC V4 indicator formulas","uploaded_trade_dates":sorted({x["trade_date"] for x in incoming}),"raw_files":seen_files,"filename_date_mismatches":filename_date_mismatches,"exported_at_utc":now,"datasets":{"stocks":{"file":"stocks.json.gz","rows":len(stocks),"content_encoding":"gzip"},"daily_market_data":{"file":"daily_market_data.json.gz","rows":len(daily),"content_encoding":"gzip"},"technical_indicators":{"file":"technical_indicators.json.gz","rows":len(inds),"content_encoding":"gzip","recalculated_all_dates":True}},"validation":{"complete":True,"gzip_payload_decoded_and_schema_validated":True,"daily_unique_symbol_date_keys":len(set(daily_keys)),"indicator_keys_match_daily":True,"ohlc_and_required_fields_validated":True,"legacy_rows_with_unavailable_delivery_data":legacy_delivery_unavailable,"stocks_unique_symbols":len(smap),"latest_date_unique_symbols":len(latest_syms),"latest_indicator_symbols":len(latest_inds),"daily_rows":len(daily),"technical_indicator_rows":len(inds),"validated_at_utc":now,"note":"All candidate payloads round-trip validated before latest pointer promotion. Filename/DATE1 mismatches are audited and rechecked against existing snapshot content; unchanged duplicates are not republished. Historical rows with both delivery fields unavailable remain null; no delivery values are fabricated."}}
    (out/"manifest.json").write_text(json.dumps(manifest,indent=2)+"\n")
    candidate={"schema_version":1,"status":"validated","latest_data_date":latest_date,"published_at_utc":now,"source_snapshot":f"{folder}/manifest.json","datasets":{"stocks":f"{folder}/stocks.json.gz","daily_market_data":f"{folder}/daily_market_data.json.gz","technical_indicators":f"{folder}/technical_indicators.json.gz"},"validation":manifest["validation"]}
    LATEST.parent.mkdir(parents=True,exist_ok=True); LATEST.write_text(json.dumps(candidate,indent=2)+"\n")
    print(json.dumps({"status":"published_candidate","snapshot":folder,"raw_files":len(seen_files),"uploaded_dates":manifest["uploaded_trade_dates"],"incoming_rows":len(incoming),"history_rows_before":before,"history_rows_after":len(daily),"latest_date_symbols":len(latest_syms),"indicator_rows":len(inds)},indent=2))

if __name__=="__main__": main()
