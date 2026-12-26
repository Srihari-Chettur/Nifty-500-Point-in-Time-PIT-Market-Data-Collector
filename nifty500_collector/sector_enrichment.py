"""ISIN-based sectoral enrichment for the Nifty 500 PIT dataset.

Resolution hierarchy (strictly keyed by ISIN):
1. Modern NSE constituent CSVs (2024+ Wayback snapshots, ind_nifty500list.csv,
   Nifty Total Market 750 CSV, Nifty Microcap 250 CSV) -> official 21 NSE sectors.
2. Yahoo Finance ISIN search API (query2.finance.yahoo.com) -> GICS-style
   yahoo_sector / yahoo_industry, mapped cleanly onto the 21 NSE sectors using
   the stock's observed historical NSE legacy industry as a tie-breaker.
3. Official historical NSE legacy Industry (2010-2023 Wayback ind_nifty500list.csv)
   via deterministic 1-to-1 / company-name-disambiguated crosswalk.
"""

from __future__ import annotations

import csv
import io
import json
import logging
import time
from collections import defaultdict
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import pandas as pd
import requests

logger = logging.getLogger(__name__)

HEADERS = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36"}

NIFTY_INDICES_CSVS: Dict[str, str] = {
    "NIFTY_TOTAL_MARKET": "https://www.niftyindices.com/IndexConstituent/ind_niftytotalmarket_list.csv",
    "NIFTY_MICROCAP_250": "https://www.niftyindices.com/IndexConstituent/ind_niftymicrocap250_list.csv",
    "NIFTY_500_MULTICAP": "https://www.niftyindices.com/IndexConstituent/ind_nifty500Multicap502525_list.csv",
}

# Unambiguous 1-to-1 legacy NSE Industry -> modern 21-category NSE Sector
LEGACY_TO_MODERN_1TO1: Dict[str, str] = {
    "AUTOMOBILE": "Automobile and Auto Components",
    "AUTO ANCILLARIES": "Automobile and Auto Components",
    "AUTOMOBILES - 2 AND 3 WHEELERS": "Automobile and Auto Components",
    "AUTOMOBILES - 4 WHEELERS": "Automobile and Auto Components",
    "TYRES": "Automobile and Auto Components",
    "BANKS": "Financial Services",
    "FINANCE": "Financial Services",
    "FINANCE - HOUSING": "Financial Services",
    "FINANCIAL INSTITUTION": "Financial Services",
    "FINANCIAL SERVICES": "Financial Services",
    "CEMENT & CEMENT PRODUCTS": "Construction Materials",
    "CEMENT AND CEMENT PRODUCTS": "Construction Materials",
    "CHEMICALS": "Chemicals",
    "CHEMICALS - INORGANIC": "Chemicals",
    "CHEMICALS - ORGANIC": "Chemicals",
    "CHEMICALS - SPECIALITY": "Chemicals",
    "DYES AND PIGMENTS": "Chemicals",
    "FERTILISERS": "Chemicals",
    "FERTILISERS & PESTICIDES": "Chemicals",
    "PESTICIDES AND AGROCHEMICALS": "Chemicals",
    "PETROCHEMICALS": "Chemicals",
    "PHARMA": "Healthcare",
    "PHARMACEUTICALS": "Healthcare",
    "HEALTHCARE SERVICES": "Healthcare",
    "IT": "Information Technology",
    "COMPUTERS - HARDWARE": "Information Technology",
    "COMPUTERS - SOFTWARE": "Information Technology",
    "MEDIA & ENTERTAINMENT": "Media Entertainment & Publication",
    "PRINTING AND PUBLISHING": "Media Entertainment & Publication",
    "METALS": "Metals & Mining",
    "MINING": "Metals & Mining",
    "ALUMINIUM": "Metals & Mining",
    "STEEL AND STEEL PRODUCTS": "Metals & Mining",
    "OIL & GAS": "Oil Gas & Consumable Fuels",
    "OIL EXPLORATION/PRODUCTION": "Oil Gas & Consumable Fuels",
    "REFINERIES": "Oil Gas & Consumable Fuels",
    "GAS": "Oil Gas & Consumable Fuels",
    "POWER": "Power",
    "TELECOM": "Telecommunication",
    "TELECOMMUNICATION - EQUIPMENT": "Telecommunication",
    "TELECOMMUNICATION - SERVICES": "Telecommunication",
    "CABLES - TELECOM": "Telecommunication",
    "TEXTILES": "Textiles",
    "TEXTILE PRODUCTS": "Textiles",
    "TEXTILES - COTTON": "Textiles",
    "TEXTILES - SYNTHETIC": "Textiles",
    "INDUSTRIAL MANUFACTURING": "Capital Goods",
    "ENGINEERING": "Capital Goods",
    "ELECTRICAL EQUIPMENT": "Capital Goods",
    "COMPRESSORS / PUMPS": "Capital Goods",
    "CASTINGS/FORGINGS": "Capital Goods",
    "DIESEL ENGINES": "Capital Goods",
    "ELECTRODES": "Capital Goods",
    "TRANSMISSION TOWERS": "Capital Goods",
    "CONSUMER DURABLES": "Consumer Durables",
    "GEMS JEWELLERY AND WATCHES": "Consumer Durables",
    "CIGARETTES": "Fast Moving Consumer Goods",
    "FOOD AND FOOD PROCESSING": "Fast Moving Consumer Goods",
    "SUGAR": "Fast Moving Consumer Goods",
    "TEA AND COFFEE": "Fast Moving Consumer Goods",
    "SOLVENT EXTRACTION": "Fast Moving Consumer Goods",
    "DIVERSIFIED": "Diversified",
    "HOTELS": "Consumer Services",
    "TRAVEL AND TRANSPORT": "Services",
    "SHIPPING": "Services",
    "PAPER": "Forest Materials",
    "PAPER AND PAPER PRODUCTS": "Forest Materials",
}

# Yahoo Finance (sector, industry) -> modern 21-category NSE Sector
YAHOO_SECTOR_TO_NSE: Dict[str, str] = {
    "Financial Services": "Financial Services",
    "Healthcare": "Healthcare",
    "Technology": "Information Technology",
    "Real Estate": "Realty",
    "Utilities": "Power",
    "Communication Services": "Telecommunication",
    "Consumer Defensive": "Fast Moving Consumer Goods",
}


def _parse_nse_csv_text(text: str) -> List[Dict[str, str]]:
    lines = text.splitlines()
    start = next(
        (i for i, ln in enumerate(lines) if ln.strip().lower().startswith("company name")),
        0,
    )
    return list(csv.DictReader(lines[start:]))


def collect_local_nse_industry_history(
    snapshots_dir: Path, current_csv: Path
) -> Tuple[Dict[str, Tuple[str, str]], Dict[str, List[Tuple[str, str]]]]:
    """Scan cached NSE constituent snapshots + ind_nifty500list.csv by ISIN.

    Returns:
      - modern_nse: isin -> (modern_industry, source_date) for 2024+ snapshots
      - full_history: isin -> sorted list of (date, industry) across all snapshots
    """
    files: List[Tuple[str, Path]] = []
    if snapshots_dir.exists():
        for fp in sorted(snapshots_dir.glob("nifty500_*.csv")):
            dt = fp.name.replace("nifty500_", "").replace(".csv", "")
            files.append((dt, fp))
    if current_csv.exists():
        files.append(("2026-12-18", current_csv))

    full_history: Dict[str, List[Tuple[str, str]]] = defaultdict(list)
    modern_nse: Dict[str, Tuple[str, str]] = {}

    for dt, fp in files:
        rows = _parse_nse_csv_text(fp.read_text(encoding="utf-8-sig", errors="ignore"))
        for r in rows:
            isin = (r.get("ISIN Code") or "").strip()
            ind = (r.get("Industry") or "").strip()
            if not isin or not ind:
                continue
            full_history[isin].append((dt, ind))
            if dt >= "2024-01-01":
                modern_nse[isin] = (ind, dt)

    return modern_nse, full_history


def fetch_nifty_broad_market_sectors(
    cache_dir: Path, use_cache_only: bool = False
) -> Dict[str, Tuple[str, str]]:
    """Fetch official NSE modern Industry for Nifty Total Market & Microcap 250 by ISIN."""
    cache_dir.mkdir(parents=True, exist_ok=True)
    isin_map: Dict[str, Tuple[str, str]] = {}

    for label, url in NIFTY_INDICES_CSVS.items():
        cache_fp = cache_dir / f"{label.lower()}.csv"
        if not cache_fp.exists() and not use_cache_only:
            try:
                resp = requests.get(url, headers=HEADERS, timeout=20)
                if resp.status_code == 200 and "ISIN Code" in resp.text:
                    cache_fp.write_text(resp.text, encoding="utf-8")
            except Exception as exc:
                logger.warning("Failed fetching %s: %s", url, exc)

        if cache_fp.exists():
            rows = _parse_nse_csv_text(cache_fp.read_text(encoding="utf-8-sig", errors="ignore"))
            for r in rows:
                isin = (r.get("ISIN Code") or "").strip()
                ind = (r.get("Industry") or "").strip()
                if isin and ind and isin not in isin_map:
                    isin_map[isin] = (ind, label)

    return isin_map


def fetch_yahoo_sectors_by_isin(
    isins: List[str],
    cache_path: Path,
    use_cache_only: bool = False,
) -> Dict[str, Dict[str, str]]:
    """Query Yahoo Finance quote search by exact ISIN for missing modern sectors."""
    cached: Dict[str, Dict[str, str]] = {}
    if cache_path.exists():
        cached = json.loads(cache_path.read_text(encoding="utf-8"))

    if not use_cache_only:
        missing = [
            i for i in isins
            if i not in cached and len(i) == 12 and i.startswith("IN")
        ]
        if missing:
            logger.info("Querying Yahoo Finance ISIN search for %d ISINs...", len(missing))
        for idx, isin in enumerate(missing, 1):
            url = f"https://query2.finance.yahoo.com/v1/finance/search?q={isin}"
            try:
                resp = requests.get(url, headers=HEADERS, timeout=12)
                if resp.status_code == 200:
                    quotes = [
                        q
                        for q in resp.json().get("quotes", [])
                        if q.get("quoteType") == "EQUITY"
                        and (
                            str(q.get("symbol", "")).endswith((".NS", ".BO"))
                            or q.get("exchange") in ("NSI", "BSE", "BOM")
                        )
                    ]
                    if quotes:
                        # Prefer NSE (.NS) quote if present, else first equity quote
                        ns_quotes = [q for q in quotes if str(q.get("symbol", "")).endswith(".NS")]
                        q = ns_quotes[0] if ns_quotes else quotes[0]
                        cached[isin] = {
                            "yahoo_symbol": str(q.get("symbol", "")),
                            "yahoo_sector": str(q.get("sectorDisp") or q.get("sector") or ""),
                            "yahoo_industry": str(q.get("industryDisp") or q.get("industry") or ""),
                            "yahoo_name": str(q.get("longname") or q.get("shortname") or ""),
                        }
                    else:
                        cached[isin] = {}
                elif resp.status_code == 429:
                    time.sleep(2.0)
            except requests.exceptions.ConnectionError as exc:
                if "nameresolutionerror" in str(exc).lower() or "failed to resolve" in str(exc).lower():
                    raise RuntimeError(
                        "Network unavailable (DNS resolution failed) while querying Yahoo ISIN search."
                    ) from exc
                logger.warning("Yahoo ISIN lookup failed for %s: %s", isin, exc)
            except Exception as exc:
                logger.warning("Yahoo ISIN lookup failed for %s: %s", isin, exc)
            if idx % 25 == 0:
                cache_path.parent.mkdir(parents=True, exist_ok=True)
                cache_path.write_text(json.dumps(cached, indent=2), encoding="utf-8")
            time.sleep(0.18)

        cache_path.parent.mkdir(parents=True, exist_ok=True)
        cache_path.write_text(json.dumps(cached, indent=2), encoding="utf-8")

    return {k: v for k, v in cached.items() if v}


def map_yahoo_and_legacy_to_nse(
    yahoo_sector: str,
    yahoo_industry: str,
    legacy_industry: str,
    company_name: str,
) -> Tuple[str, str]:
    """Map Yahoo Finance + legacy NSE industry to standardized 21-category NSE sector.

    Returns (nse_sector, confidence).
    """
    yi = yahoo_industry.lower()
    ys = yahoo_sector.strip()
    leg = legacy_industry.upper().strip()
    cname = company_name.lower()

    if ys in YAHOO_SECTOR_TO_NSE:
        nse = YAHOO_SECTOR_TO_NSE[ys]
        if ys == "Communication Services" and any(
            k in yi for k in ("broadcast", "entertain", "media", "publish", "advertising")
        ):
            return "Media Entertainment & Publication", "HIGH"
        if ys == "Consumer Defensive" and "tobacco" not in yi and leg == "TEXTILES":
            return "Textiles", "HIGH"
        return nse, "HIGH"

    if ys == "Consumer Cyclical":
        if any(k in yi for k in ("auto", "tire", "rubber")) or leg == "AUTOMOBILE":
            return "Automobile and Auto Components", "HIGH"
        if any(k in yi for k in ("apparel", "textile", "footwear")):
            return "Textiles" if "textile" in yi or leg == "TEXTILES" else "Consumer Durables", "HIGH"
        if any(k in yi for k in ("restaurant", "lodging", "resort", "travel", "leisure", "retail")):
            return "Consumer Services", "HIGH"
        return "Consumer Durables", "HIGH"

    if ys == "Basic Materials":
        if any(k in yi for k in ("building", "cement", "concrete")) or "CEMENT" in leg:
            return "Construction Materials", "HIGH"
        if any(k in yi for k in ("paper", "lumber", "forest")) or leg == "PAPER":
            return "Forest Materials", "HIGH"
        if any(k in yi for k in ("steel", "aluminum", "copper", "metal", "mining", "coal", "gold")):
            return "Metals & Mining", "HIGH"
        if any(k in yi for k in ("chem", "fertil", "agricult")):
            return "Chemicals", "HIGH"
        return ("Chemicals" if "CHEM" in leg else "Metals & Mining"), "MEDIUM"

    if ys == "Energy":
        return "Oil Gas & Consumable Fuels", "HIGH"

    if ys == "Industrials":
        if any(k in yi for k in ("engineering & construction", "infrastructure")) or leg == "CONSTRUCTION":
            return "Construction", "HIGH"
        if any(k in yi for k in ("airlines", "marine", "shipping", "rail", "logistics", "trucking", "waste", "staffing")):
            return "Services", "HIGH"
        if "conglomerate" in yi or leg == "DIVERSIFIED":
            return "Diversified", "HIGH"
        return "Capital Goods", "HIGH"

    # Tier 3 fallback: legacy NSE industry crosswalk
    if leg in LEGACY_TO_MODERN_1TO1:
        return LEGACY_TO_MODERN_1TO1[leg], "MEDIUM"

    # Broad legacy buckets with keyword disambiguation
    if leg == "CONSTRUCTION":
        if any(k in cname for k in ("realty", "housing", "estate", "propert", "build", "orbit", "parsvnath", "ansal", "lok ", "peninsula")):
            return "Realty", "MEDIUM"
        if any(k in cname for k in ("ceramic", "tiles", "sanitary", "granite")):
            return "Consumer Durables", "MEDIUM"
        return "Construction", "MEDIUM"

    if leg == "CONSUMER GOODS":
        if any(k in cname for k in ("watch", "jewel", "electronic", "appliance", "electric", "fan", "cooler", "tv", "videocon", "ceramic", "titan")):
            return "Consumer Durables", "MEDIUM"
        if any(k in cname for k in ("retail", "shopper", "pantaloon", "hotel", "leisure", "education")):
            return "Consumer Services", "MEDIUM"
        return "Fast Moving Consumer Goods", "MEDIUM"

    if leg == "ENERGY":
        if any(k in cname for k in ("power", "energy", "electric", "hydro", "wind", "solar")):
            return "Power", "MEDIUM"
        return "Oil Gas & Consumable Fuels", "MEDIUM"

    if leg == "SERVICES":
        if any(k in cname for k in ("hotel", "hospitality", "retail", "travel", "tour", "school", "education")):
            return "Consumer Services", "MEDIUM"
        return "Services", "MEDIUM"

    if leg == "MISCELLANEOUS":
        return "Diversified", "LOW"

    return leg or "UNKNOWN", "LOW"


def _split_prior_isins(val: object) -> List[str]:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return []
    s = str(val).strip()
    if not s or s.lower() == "nan":
        return []
    return [x.strip() for x in s.split(";") if x.strip() and x.strip().lower() != "nan"]


def enrich_pit_with_sectors(
    pit_company_csv: Path,
    membership_intervals_csv: Path,
    current_csv: Path,
    cache_dir: Path,
    out_dir: Path,
    use_cache_only: bool = False,
) -> Dict[str, int]:
    """Enrich pit_company_list.csv and membership_intervals.csv with ISIN-keyed sectors."""
    pit_df = pd.read_csv(pit_company_csv)
    iv_df = pd.read_csv(membership_intervals_csv)

    modern_local, full_hist = collect_local_nse_industry_history(
        cache_dir / "constituent_snapshots", current_csv
    )
    broad_market = fetch_nifty_broad_market_sectors(
        cache_dir / "sector_cache", use_cache_only=use_cache_only
    )

    # Identify ISINs lacking modern (2024+) NSE sector so we query Yahoo ISIN search for them
    need_yahoo: List[str] = []
    for _, row in pit_df.iterrows():
        isin = str(row["isin"]).strip()
        if isin not in modern_local and isin not in broad_market:
            need_yahoo.append(isin)
            need_yahoo.extend(_split_prior_isins(row.get("prior_isins_in_chain", "")))

    yahoo_map = fetch_yahoo_sectors_by_isin(
        sorted(set(need_yahoo)),
        cache_dir / "sector_cache" / "yahoo_isin_sectors.json",
        use_cache_only=use_cache_only,
    )

    sector_records: List[Dict[str, str]] = []
    isin_to_enriched: Dict[str, Dict[str, str]] = {}

    for _, row in pit_df.iterrows():
        isin = str(row["isin"]).strip()
        prior = _split_prior_isins(row.get("prior_isins_in_chain", ""))
        chain = [isin] + prior
        cname = str(row.get("company_name", ""))

        # Collect all historical NSE industries across ISIN chain
        hist_entries: List[Tuple[str, str]] = []
        for ci in chain:
            hist_entries.extend(full_hist.get(ci, []))
        hist_entries.sort(key=lambda x: x[0])
        all_obs = ";".join(dict.fromkeys(ind for _, ind in hist_entries))
        latest_legacy = ""
        pre_2024 = [ind for dt, ind in hist_entries if dt < "2024-01-01"]
        if pre_2024:
            latest_legacy = pre_2024[-1]
        elif hist_entries:
            latest_legacy = hist_entries[-1][1]

        # Tier 1a: Modern 2024+ NSE Nifty 500 / ind_nifty500list.csv
        mod_hit = next((modern_local[ci] for ci in chain if ci in modern_local), None)
        broad_hit = next((broad_market[ci] for ci in chain if ci in broad_market), None)
        y_hit = next((yahoo_map[ci] for ci in chain if ci in yahoo_map), None)

        if mod_hit is not None:
            nse_sector, src_dt = mod_hit
            source = f"NSE_PIT_CSV({src_dt})"
            confidence = "HIGH"
        elif broad_hit is not None:
            nse_sector, idx_label = broad_hit
            source = idx_label
            confidence = "HIGH"
        elif y_hit is not None and y_hit.get("yahoo_sector"):
            nse_sector, confidence = map_yahoo_and_legacy_to_nse(
                y_hit.get("yahoo_sector", ""),
                y_hit.get("yahoo_industry", ""),
                latest_legacy,
                cname,
            )
            source = "YAHOO_ISIN_CROSSWALK"
        else:
            nse_sector, confidence = map_yahoo_and_legacy_to_nse(
                "", "", latest_legacy, cname
            )
            source = "NSE_LEGACY_CROSSWALK"

        rec = {
            "isin": isin,
            "current_symbol": str(row["current_symbol"]),
            "company_name": cname,
            "sector": nse_sector,
            "nse_legacy_industry": latest_legacy,
            "yahoo_sector": y_hit.get("yahoo_sector", "") if y_hit else "",
            "yahoo_industry": y_hit.get("yahoo_industry", "") if y_hit else "",
            "sector_source": source,
            "sector_confidence": confidence,
            "all_observed_nse_industries": all_obs,
        }
        sector_records.append(rec)
        for ci in chain:
            isin_to_enriched[ci] = rec

    sector_df = pd.DataFrame(sector_records).sort_values(["current_symbol", "isin"])
    sector_df.to_csv(out_dir / "pit_company_sectors.csv", index=False)

    # Enrich pit_company_list.csv cleanly (idempotent column replacement)
    for col in ("sector", "nse_legacy_industry", "yahoo_sector", "yahoo_industry", "sector_source", "sector_confidence"):
        pit_df[col] = pit_df["isin"].map(lambda x, c=col: isin_to_enriched.get(str(x).strip(), {}).get(c, ""))
    pit_df.to_csv(pit_company_csv, index=False)

    # Enrich membership_intervals.csv cleanly (including pre-2015 exited ISINs via local snapshots)
    def _interval_lookup(row: pd.Series, col: str) -> str:
        isin_key = str(row["isin"]).strip()
        if isin_key in isin_to_enriched:
            return isin_to_enriched[isin_key].get(col, "")
        hist = sorted(full_hist.get(isin_key, []), key=lambda x: x[0])
        legacy = hist[-1][1] if hist else ""
        if col == "sector":
            sec, _ = map_yahoo_and_legacy_to_nse("", "", legacy, str(row.get("company_name", "")))
            return sec
        if col == "sector_source":
            return "NSE_LEGACY_CROSSWALK" if legacy else "UNKNOWN"
        if col == "sector_confidence":
            _, conf = map_yahoo_and_legacy_to_nse("", "", legacy, str(row.get("company_name", "")))
            return conf
        return ""

    for col in ("sector", "sector_source", "sector_confidence"):
        iv_df[col] = iv_df.apply(lambda r, c=col: _interval_lookup(r, c), axis=1)
    iv_df.to_csv(membership_intervals_csv, index=False)

    return {
        "pit_companies_enriched": len(sector_df),
        "unique_sectors": int(sector_df["sector"].nunique()),
        "high_confidence": int((sector_df["sector_confidence"] == "HIGH").sum()),
        "medium_confidence": int((sector_df["sector_confidence"] == "MEDIUM").sum()),
        "low_confidence": int((sector_df["sector_confidence"] == "LOW").sum()),
        "source_counts": sector_df["sector_source"].value_counts().to_dict(),
    }
