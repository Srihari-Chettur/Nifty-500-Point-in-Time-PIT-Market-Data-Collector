"""Build the Nifty 500 Point-in-Time (PIT) membership intervals and company list.

Adapts the public-archive pipeline from build_nifty500_pit_dataset.ipynb:
1. Scrapes NSE Indices press releases (niftyindices.com/media) for inclusion/exclusion events.
2. Fetches historical ind_nifty500list.csv / ind_cnx500list.csv snapshots via Wayback Machine.
3. Anchors the latest constituent state on the workspace ind_nifty500list.csv.
4. Handles ISIN migrations across splits/mergers so continuous membership is preserved.
5. Resolves current NSE trading symbols via Wayback EQUITY_L.csv + ind_nifty500list.csv.
"""

from __future__ import annotations

import csv
import glob
import gzip
import html
import logging
import os
import re
import time
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import pandas as pd
import requests
from pypdf import PdfReader

logger = logging.getLogger(__name__)

MEDIA_URL = "https://www.niftyindices.com/media"
HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}

HEADER_ITEM_RE = re.compile(
    r'<li data-publishdate="([^"]+)">\s*<span>([^<]+)</span>\s*<p>\s*<a href="([^"]+)"[^>]*>\s*([^<]+?)\s*</a>',
)
HEADER_RE = re.compile(
    r"(?:^|\n)\s*(?:\(?([a-zA-Z0-9]+)\)?[\.\)]\s*)?((?:NIFTY|Nifty|CNX|S&P\s*CNX)[A-Za-z0-9 &\.\-]{0,40}?)\s*(?:Index)?\s*:?\s*(?=\n)",
    re.MULTILINE,
)
ROW_RE = re.compile(r"^\s*(\d+)\s+(.+?)\s+([A-Z0-9&\-\.]{2,20})\s*$")
ROW_RE_NOSYM = re.compile(r"^\s*(\d+)\s+(.+?)\s*$")


def _parse_release_date(s: str) -> Optional[datetime]:
    try:
        return datetime.strptime(s.strip(), "%B %d, %Y")
    except ValueError:
        return None


def _is_broad_500(title: str) -> bool:
    return any(
        p in title
        for p in [
            "Nifty 500 Index",
            "CNX 500 Index",
            "S&amp;P CNX 500",
            "S&P CNX 500",
            "Nifty500 Index",
        ]
    )


def _is_generic_multi_index(title: str) -> bool:
    t = title.lower()
    return t.startswith("replacements in indices") or t.startswith("change in indices")


def _normalize_index_name(raw: str) -> str:
    s = re.sub(r"\s+", " ", raw).strip().rstrip(".").strip()
    return re.sub(r"\s+index$", "", s, flags=re.IGNORECASE).strip()


def _is_broad_500_name(name: str) -> bool:
    return bool(
        re.fullmatch(
            r"(NIFTY|Nifty|S&P\s*CNX|CNX)\s*500",
            re.sub(r"\s+", " ", name).strip(),
        )
    )


def _extract_rows(block: str, action: str, results: List[Dict[str, str]]) -> None:
    label_re = re.compile(r"being\s+" + action + r"[a-z]*\s*:?", re.IGNORECASE)
    m = label_re.search(block)
    if not m:
        return
    started = False
    for line in block[m.end() :].split("\n"):
        line = line.strip()
        if not line:
            if started:
                break
            continue
        if re.match(r"^Sr\.?\s*No\.?", line, re.IGNORECASE):
            started = True
            continue
        if re.search(r"being\s+(excluded|included)", line, re.IGNORECASE):
            break
        rm = ROW_RE.match(line)
        if rm:
            started = True
            _, company, symbol = rm.groups()
            results.append(
                {
                    "action": action,
                    "company_name": company.strip(),
                    "symbol": symbol.strip(),
                }
            )
            continue
        rm2 = ROW_RE_NOSYM.match(line)
        if rm2 and not re.search(r"being\s+(excluded|included)", line, re.IGNORECASE):
            started = True
            _, company = rm2.groups()
            results.append(
                {"action": action, "company_name": company.strip(), "symbol": ""}
            )
            continue
        if started:
            break


def parse_press_release(text: str, is_dedicated_500: bool) -> List[Dict[str, str]]:
    headers = list(HEADER_RE.finditer(text))
    events: List[Dict[str, str]] = []
    for i, h in enumerate(headers):
        if not _is_broad_500_name(_normalize_index_name(h.group(2))):
            continue
        start = h.end()
        end = headers[i + 1].start() if i + 1 < len(headers) else len(text)
        block = text[start:end]
        _extract_rows(block, "exclude", events)
        _extract_rows(block, "include", events)
    if is_dedicated_500 and not events:
        _extract_rows(text, "exclude", events)
        _extract_rows(text, "include", events)
    return events


def scrape_press_releases(
    cache_dir: Path, cutoff_year: int = 2010, use_cache_only: bool = False
) -> pd.DataFrame:
    """Download and parse Nifty Indices press releases into raw add/exclude events."""
    pr_dir = cache_dir / "press_releases"
    txt_dir = cache_dir / "press_releases_text"
    pr_dir.mkdir(parents=True, exist_ok=True)
    txt_dir.mkdir(parents=True, exist_ok=True)

    if use_cache_only:
        all_events: List[Dict[str, str]] = []
        for txt_path in sorted(txt_dir.glob("*.txt")):
            date_part = txt_path.name[:10]
            if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date_part):
                continue
            text = txt_path.read_text(encoding="utf-8")
            is_dedicated = "nifty 500" in text[:400].lower() or "cnx 500" in text[:400].lower()
            for ev in parse_press_release(text, is_dedicated):
                ev["press_release_date"] = date_part
                all_events.append(ev)
        return pd.DataFrame(
            all_events, columns=["press_release_date", "action", "company_name", "symbol"]
        )

    logger.info("Fetching press release index from %s", MEDIA_URL)
    resp = requests.get(MEDIA_URL, headers=HEADERS, timeout=30)
    resp.raise_for_status()
    html_text = resp.text

    start = html_text.find('id="articleList"')
    end = html_text.find("</ul>", start)
    block = html_text[start:end] if start != -1 and end != -1 else html_text
    items = HEADER_ITEM_RE.findall(block)

    cutoff = datetime(cutoff_year, 1, 1)
    relevant: List[Dict[str, str]] = []
    for _month, date_str, url, title in items:
        d = _parse_release_date(date_str)
        if d is None or d < cutoff:
            continue
        if _is_broad_500(title) or _is_generic_multi_index(title):
            relevant.append(
                {
                    "date": d.strftime("%Y-%m-%d"),
                    "pdf_url": url.strip(),
                    "title": html.unescape(title.strip()),
                }
            )
    relevant.sort(key=lambda r: r["date"])
    logger.info("Found %d relevant press releases since %d", len(relevant), cutoff_year)

    for r in relevant:
        fname = pr_dir / f"{r['date']}_{r['pdf_url'].split('/')[-1]}"
        if not fname.exists():
            full_url = (
                r["pdf_url"]
                if r["pdf_url"].startswith("http")
                else "https://www.niftyindices.com" + r["pdf_url"]
            )
            try:
                pdf_resp = requests.get(full_url, headers=HEADERS, timeout=30)
                if pdf_resp.status_code == 200 and len(pdf_resp.content) > 500:
                    fname.write_bytes(pdf_resp.content)
            except Exception as exc:
                logger.warning("Failed downloading %s: %s", r["pdf_url"], exc)
            time.sleep(0.25)

    for fp in sorted(pr_dir.glob("*.pdf")):
        txt_path = txt_dir / f"{fp.stem}.txt"
        if txt_path.exists():
            continue
        try:
            reader = PdfReader(str(fp))
            text = "\n".join(page.extract_text() or "" for page in reader.pages)
            txt_path.write_text(text, encoding="utf-8")
        except Exception as exc:
            logger.warning("Failed extracting text from %s: %s", fp.name, exc)

    all_events: List[Dict[str, str]] = []
    for r in relevant:
        base = os.path.splitext(f"{r['date']}_{r['pdf_url'].split('/')[-1]}")[0]
        txt_path = txt_dir / f"{base}.txt"
        if not txt_path.exists():
            continue
        text = txt_path.read_text(encoding="utf-8")
        events = parse_press_release(text, _is_broad_500(r["title"]))
        for ev in events:
            ev["press_release_date"] = r["date"]
            all_events.append(ev)

    return pd.DataFrame(
        all_events, columns=["press_release_date", "action", "company_name", "symbol"]
    )


def wayback_cdx_search(url_pattern: str, from_year: int, to_year: int) -> List[Dict[str, str]]:
    cdx_url = "https://web.archive.org/cdx/search/cdx"
    params = {
        "url": url_pattern,
        "output": "json",
        "from": str(from_year),
        "to": str(to_year),
        "limit": 300,
        "filter": "statuscode:200",
    }
    resp = requests.get(cdx_url, params=params, headers=HEADERS, timeout=30)
    resp.raise_for_status()
    rows = resp.json()
    if len(rows) <= 1:
        return []
    header, *data = rows
    return [dict(zip(header, row)) for row in data]


def _download_wayback_snapshot(timestamp: str, original_url: str, out_path: Path) -> None:
    wb_url = f"https://web.archive.org/web/{timestamp}id_/{original_url}"
    resp = requests.get(wb_url, headers=HEADERS, timeout=30)
    resp.raise_for_status()
    content = resp.content
    if content[:2] == b"\x1f\x8b":
        content = gzip.decompress(content)
    out_path.write_bytes(content)


def fetch_wayback_snapshots(
    cache_dir: Path, from_year: int = 2010, use_cache_only: bool = False
) -> List[Path]:
    snap_dir = cache_dir / "constituent_snapshots"
    snap_dir.mkdir(parents=True, exist_ok=True)

    if use_cache_only:
        return sorted(snap_dir.glob("nifty500_*.csv"))

    candidates: List[Dict[str, str]] = []
    for pattern in [
        "nseindia.com/content/indices/ind_cnx500list.csv",
        "nseindia.com/content/indices/ind_nifty500list.csv",
        "niftyindices.com/IndexConstituent/ind_nifty500list.csv",
    ]:
        try:
            candidates.extend(wayback_cdx_search(pattern, from_year, 2030))
        except Exception as exc:
            logger.warning("CDX search failed for %s: %s", pattern, exc)

    logger.info("Found %d Wayback candidate snapshots", len(candidates))
    for c in candidates:
        date_str = datetime.strptime(c["timestamp"], "%Y%m%d%H%M%S").strftime("%Y-%m-%d")
        out_path = snap_dir / f"nifty500_{date_str}.csv"
        if out_path.exists():
            continue
        try:
            _download_wayback_snapshot(c["timestamp"], c["original"], out_path)
            text = out_path.read_text(encoding="utf-8", errors="ignore")
            if "ISIN" not in text or text.count("\n") < 100:
                out_path.unlink(missing_ok=True)
                continue
        except Exception:
            out_path.unlink(missing_ok=True)
            continue
        time.sleep(0.4)

    return sorted(snap_dir.glob("nifty500_*.csv"))


def fetch_nse_equity_master(cache_dir: Path) -> Dict[str, str]:
    """Fetch latest archived NSE EQUITY_L.csv via Wayback Machine for ISIN -> current symbol."""
    out_path = cache_dir / "nse_equity_master.csv"
    if not out_path.exists():
        cands: List[Dict[str, str]] = []
        for pat in [
            "nseindia.com/content/equities/EQUITY_L.csv",
            "nseindia.com/content/equities/equity_l.csv",
        ]:
            try:
                cands.extend(wayback_cdx_search(pat, 2020, 2030))
            except Exception as exc:
                logger.warning("EQUITY_L CDX lookup failed for %s: %s", pat, exc)
        cands.sort(key=lambda c: c["timestamp"], reverse=True)
        for c in cands[:3]:
            try:
                _download_wayback_snapshot(c["timestamp"], c["original"], out_path)
                if "SYMBOL" in out_path.read_text(encoding="utf-8", errors="ignore"):
                    logger.info("Downloaded EQUITY_L.csv snapshot %s", c["timestamp"])
                    break
            except Exception:
                out_path.unlink(missing_ok=True)

    isin_to_symbol: Dict[str, str] = {}
    if out_path.exists():
        with out_path.open(encoding="utf-8-sig", errors="ignore") as f:
            reader = csv.DictReader(f)
            if reader.fieldnames:
                reader.fieldnames = [h.strip() for h in reader.fieldnames]
            for row in reader:
                isin = (row.get("ISIN NUMBER") or "").strip()
                sym = (row.get("SYMBOL") or "").strip()
                if isin and sym:
                    isin_to_symbol[isin] = sym
    return isin_to_symbol


def load_constituent_csv(path: Path) -> Dict[str, Dict[str, str]]:
    lines = path.read_text(encoding="utf-8-sig", errors="ignore").splitlines()
    start = 0
    for i, line in enumerate(lines):
        if line.strip().lower().startswith("company name"):
            start = i
            break
    rows = list(csv.DictReader(lines[start:]))
    out: Dict[str, Dict[str, str]] = {}
    for r in rows:
        isin = (r.get("ISIN Code") or "").strip()
        if isin:
            out[isin] = {
                "isin": isin,
                "symbol": (r.get("Symbol") or "").strip(),
                "company_name": (r.get("Company Name") or "").strip(),
                "series": (r.get("Series") or "").strip(),
            }
    return out


def _norm_symbol(s: str) -> str:
    return re.sub(r"\s+", "", s.strip().upper())


def _norm_name(s: str) -> str:
    s = s.strip().lower()
    s = re.sub(r"\.", "", s)
    s = re.sub(r"\blimited\b", "ltd", s)
    s = re.sub(r"\bltd\b\.?", "ltd", s)
    s = re.sub(r"&", "and", s)
    return re.sub(r"\s+", " ", s).strip()


def build_pit_dataset(
    current_csv: Path,
    cache_dir: Path,
    out_dir: Path,
    target_start_date: str = "2015-01-01",
    use_cache_only: bool = False,
) -> Dict[str, int]:
    """Run full PIT membership & company manifest generation."""
    cache_dir.mkdir(parents=True, exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=True)

    events_df = scrape_press_releases(
        cache_dir, cutoff_year=2010, use_cache_only=use_cache_only
    )
    events_df.to_csv(out_dir / "pit_events_raw.csv", index=False)

    snapshot_files = fetch_wayback_snapshots(
        cache_dir, from_year=2010, use_cache_only=use_cache_only
    )
    snapshots: List[Tuple[datetime, Dict[str, Dict[str, str]]]] = []
    for fp in snapshot_files:
        date_str = fp.name.replace("nifty500_", "").replace(".csv", "")
        snap_data = load_constituent_csv(fp)
        if snap_data:
            snapshots.append((datetime.strptime(date_str, "%Y-%m-%d"), snap_data))

    # Anchor latest snapshot on ind_nifty500list.csv (download if missing on fresh clone)
    if not current_csv.exists() and not use_cache_only:
        try:
            resp = requests.get(
                "https://www.niftyindices.com/IndexConstituent/ind_nifty500list.csv",
                headers=HEADERS,
                timeout=20,
            )
            if resp.status_code == 200 and "ISIN Code" in resp.text:
                current_csv.write_text(resp.text, encoding="utf-8")
                logger.info("Downloaded current Nifty 500 constituent list to %s", current_csv)
        except Exception as exc:
            logger.warning("Could not fetch live ind_nifty500list.csv: %s", exc)

    if current_csv.exists():
        cur_data = load_constituent_csv(current_csv)
        cur_dt = datetime.fromtimestamp(current_csv.stat().st_mtime).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        # Replace if same date already exists in Wayback snapshots
        snapshots = [(d, s) for d, s in snapshots if d != cur_dt]
        snapshots.append((cur_dt, cur_data))

    snapshots.sort(key=lambda x: x[0])
    if not snapshots:
        raise RuntimeError("No usable Nifty 500 snapshots available to build PIT list.")

    # Index press release events by normalized symbol
    events_by_symbol: Dict[str, List[Tuple[datetime, str]]] = {}
    for _, row in events_df.iterrows():
        sym = _norm_symbol(str(row.get("symbol", "")))
        if not sym:
            continue
        d = datetime.strptime(str(row["press_release_date"]), "%Y-%m-%d")
        events_by_symbol.setdefault(sym, []).append((d, str(row["action"])))

    def find_event_date(
        symbol: str, action: str, window_start: datetime, window_end: datetime
    ) -> Optional[datetime]:
        matches = [
            d
            for d, a in events_by_symbol.get(_norm_symbol(symbol), [])
            if a == action and window_start <= d <= window_end
        ]
        return min(matches) if matches else None

    open_intervals: Dict[str, Dict[str, object]] = {}
    closed_intervals: List[Dict[str, object]] = []

    first_date, first_snap = snapshots[0]
    for isin, info in first_snap.items():
        open_intervals[isin] = {
            **info,
            "start_date": first_date,
            "start_confidence": "left_censored",
        }

    for i in range(1, len(snapshots)):
        prev_date, prev_snap = snapshots[i - 1]
        curr_date, curr_snap = snapshots[i]
        prev_isins, curr_isins = set(prev_snap), set(curr_snap)
        exited, entered = prev_isins - curr_isins, curr_isins - prev_isins
        gap_conf = "snapshot_adjacent" if (curr_date - prev_date).days <= 220 else "long_gap"

        exited_by_key: Dict[Tuple[str, str], List[str]] = {}
        for isin in exited:
            info = open_intervals[isin]
            key = (
                _norm_symbol(str(info["symbol"])),
                _norm_name(str(info["company_name"])),
            )
            exited_by_key.setdefault(key, []).append(isin)

        migrations: List[Tuple[str, str]] = []
        for isin in list(entered):
            info = curr_snap[isin]
            key = (_norm_symbol(info["symbol"]), _norm_name(info["company_name"]))
            cands = exited_by_key.get(key, [])
            if cands:
                old_isin = cands.pop(0)
                migrations.append((old_isin, isin))
                exited.discard(old_isin)
                entered.discard(isin)

        for old_isin, new_isin in migrations:
            old_info = open_intervals.pop(old_isin)
            closed_intervals.append(
                {
                    **old_info,
                    "end_date": curr_date,
                    "end_confidence": f"isin_migration_to_{new_isin}",
                }
            )
            open_intervals[new_isin] = {
                **curr_snap[new_isin],
                "start_date": old_info["start_date"],
                "start_confidence": f"isin_migration_from_{old_isin}",
            }

        for isin in exited:
            info = open_intervals.pop(isin)
            ev = find_event_date(str(info["symbol"]), "exclude", prev_date, curr_date)
            end_date = ev if ev else prev_date + (curr_date - prev_date) / 2
            confidence = "press_release_exact" if ev else f"interpolated_{gap_conf}"
            closed_intervals.append(
                {**info, "end_date": end_date, "end_confidence": confidence}
            )

        for isin in entered:
            info = curr_snap[isin]
            ev = find_event_date(info["symbol"], "include", prev_date, curr_date)
            start_date = ev if ev else prev_date + (curr_date - prev_date) / 2
            confidence = "press_release_exact" if ev else f"interpolated_{gap_conf}"
            open_intervals[isin] = {
                **info,
                "start_date": start_date,
                "start_confidence": confidence,
            }

        for isin in prev_isins & curr_isins:
            open_intervals[isin]["symbol"] = curr_snap[isin]["symbol"]
            open_intervals[isin]["company_name"] = curr_snap[isin]["company_name"]
            open_intervals[isin]["series"] = curr_snap[isin]["series"]

    for isin, info in open_intervals.items():
        closed_intervals.append({**info, "end_date": None, "end_confidence": "still_active"})

    intervals_df = pd.DataFrame(closed_intervals)
    intervals_df["start_date"] = pd.to_datetime(intervals_df["start_date"]).dt.strftime(
        "%Y-%m-%d"
    )
    intervals_df["end_date"] = (
        pd.to_datetime(intervals_df["end_date"]).dt.strftime("%Y-%m-%d").fillna("")
    )
    intervals_df = intervals_df[
        [
            "isin",
            "symbol",
            "company_name",
            "series",
            "start_date",
            "start_confidence",
            "end_date",
            "end_confidence",
        ]
    ].sort_values(["symbol", "start_date"])
    intervals_df.to_csv(out_dir / "membership_intervals.csv", index=False)

    # Resolve current symbols via archived EQUITY_L.csv + live ind_nifty500list.csv
    isin_to_current = fetch_nse_equity_master(cache_dir)
    current_series: Dict[str, str] = {}
    if current_csv.exists():
        for isin, info in load_constituent_csv(current_csv).items():
            isin_to_current[isin] = info["symbol"]
            current_series[isin] = info["series"]

    # Chain ISIN migrations
    migration_target: Dict[str, str] = {}
    for _, row in intervals_df.iterrows():
        m = re.match(r"isin_migration_to_(\S+)", str(row["end_confidence"]))
        if m:
            migration_target[str(row["isin"])] = m.group(1)

    def chain_head(isin: str) -> str:
        seen = set()
        while isin in migration_target and isin not in seen:
            seen.add(isin)
            isin = migration_target[isin]
        return isin

    by_isin = intervals_df.groupby("isin")
    chains: Dict[str, List[str]] = {}
    for isin in by_isin.groups:
        chains.setdefault(chain_head(str(isin)), []).append(str(isin))

    pit_rows: List[Dict[str, object]] = []
    for head_isin, chain_isins in chains.items():
        recs = pd.concat([by_isin.get_group(i) for i in chain_isins])
        starts = pd.to_datetime(recs["start_date"])
        non_mig = recs[~recs["end_confidence"].astype(str).str.startswith("isin_migration_to_")]
        real_ends = pd.to_datetime(non_mig["end_date"], errors="coerce")
        still_active = bool(real_ends.isna().any()) if len(real_ends) else True

        max_end_str = "" if still_active else real_ends.max().strftime("%Y-%m-%d")
        # Keep only companies active at any point >= target_start_date
        if not still_active and max_end_str < target_start_date:
            continue

        head_group = by_isin.get_group(head_isin)
        last_symbol = str(head_group.iloc[-1]["symbol"])
        company_name = str(head_group.iloc[-1]["company_name"])
        live_sym = isin_to_current.get(head_isin, "")
        final_sym = live_sym or last_symbol
        if final_sym.startswith("DUMMY"):
            continue

        m_start = starts.min().strftime("%Y-%m-%d")
        dl_start = max(m_start, target_start_date) if m_start else target_start_date

        pit_rows.append(
            {
                "isin": head_isin,
                "prior_isins_in_chain": ";".join(i for i in chain_isins if i != head_isin),
                "current_symbol": final_sym,
                "historical_symbols": ";".join(
                    sorted({str(s) for s in recs["symbol"] if str(s)})
                ),
                "company_name": company_name,
                "series": current_series.get(head_isin, str(head_group.iloc[-1]["series"])),
                "resolved_from_live_master": bool(live_sym),
                "membership_start_date": m_start,
                "membership_end_date": max_end_str,
                "still_active": still_active,
                "download_start_date": dl_start,
                "download_end_date": max_end_str,
                "pit_intervals_count": len(non_mig),
            }
        )

    pit_df = pd.DataFrame(pit_rows).sort_values(["current_symbol", "isin"])
    pit_df.to_csv(out_dir / "pit_company_list.csv", index=False)

    return {
        "snapshots_used": len(snapshots),
        "press_release_events": len(events_df),
        "total_membership_intervals": len(intervals_df),
        "pit_companies_since_2015": len(pit_df),
        "still_active_companies": int(pit_df["still_active"].sum()) if len(pit_df) else 0,
        "resolved_from_live_master": int(pit_df["resolved_from_live_master"].sum())
        if len(pit_df)
        else 0,
    }
