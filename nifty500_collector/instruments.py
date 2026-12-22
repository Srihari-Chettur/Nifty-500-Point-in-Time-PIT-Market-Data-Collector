"""Kite Connect NSE instrument identification and mapping."""

from __future__ import annotations

import logging
import re
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd

logger = logging.getLogger(__name__)

ALLOWED_SERIES_SUFFIXES = ("BE", "BZ", "RR", "SM", "BL", "ST", "IQ", "IV")


def _norm_company(name: str) -> str:
    s = name.lower().strip()
    s = re.sub(r"\blimited\b|\bltd\b|\bindia\b|\bcorp(?:oration)?\b|\.", " ", s)
    s = re.sub(r"[^a-z0-9]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def _names_plausibly_match(pit_name: str, kite_name: str, symbol: str) -> bool:
    """Return True if Kite name plausibly matches PIT company name or acronym."""
    p_norm = _norm_company(pit_name)
    k_norm = _norm_company(kite_name)
    if not p_norm or not k_norm:
        return True
    p_tokens = p_norm.split()
    k_tokens = k_norm.split()
    if any(t in k_norm or k_norm in t for t in p_tokens if len(t) >= 3):
        return True
    # Acronym check (e.g., BHEL, FACT, MRPL, NBCC, SIS)
    initials = "".join(t[0] for t in pit_name.lower().split() if t and t[0].isalnum())
    if k_norm in initials or symbol.lower() == k_norm:
        return True
    # Disemvoweled / abbreviated consonants check (e.g., HSG / SHPG / STRNG)
    k_cons = re.sub(r"[aeiou ]+", "", k_norm)
    p_cons = re.sub(r"[aeiou ]+", "", p_norm)
    if len(k_cons) >= 4 and (k_cons[:5] in p_cons or p_cons[:5] in k_cons):
        return True
    return False


def fetch_or_load_nse_instruments(
    kite: Optional[Any],
    cache_path: Path,
    refresh: bool = False,
) -> pd.DataFrame:
    """Load NSE equity/REIT instruments from Kite Connect or local cache."""
    if cache_path.exists() and not refresh:
        logger.info("Loading cached Kite NSE instruments from %s", cache_path)
        return pd.read_csv(cache_path)

    if kite is None:
        raise RuntimeError(
            f"Instrument cache {cache_path} not found and no authenticated Kite client supplied."
        )

    logger.info("Downloading NSE instrument master from Kite Connect...")
    raw = kite.instruments("NSE")
    df = pd.DataFrame(raw)
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(cache_path, index=False)
    logger.info("Saved %d NSE instruments to %s", len(df), cache_path)
    return df


def map_pit_companies_to_kite(
    pit_list_csv: Path,
    nse_instruments_df: pd.DataFrame,
    out_mapping_csv: Path,
) -> pd.DataFrame:
    """Match PIT companies against Kite NSE instrument master without silent substitution."""
    pit_df = pd.read_csv(pit_list_csv)
    eq_df = nse_instruments_df[
        (nse_instruments_df["segment"] == "NSE")
        & (nse_instruments_df["instrument_type"].isin(["EQ", "REIT", "INVIT"]))
    ].copy()
    eq_df["tradingsymbol_upper"] = eq_df["tradingsymbol"].astype(str).str.upper().str.strip()

    by_symbol: Dict[str, List[Dict[str, Any]]] = {}
    for _, row in eq_df.iterrows():
        by_symbol.setdefault(row["tradingsymbol_upper"], []).append(row.to_dict())

    mapped_rows: List[Dict[str, Any]] = []
    for _, prow in pit_df.iterrows():
        cur_sym = str(prow["current_symbol"]).upper().strip()
        hist_syms = [
            s.upper().strip()
            for s in str(prow.get("historical_symbols", "")).split(";")
            if s.strip() and s.upper().strip() != cur_sym
        ]
        pit_name = str(prow.get("company_name", ""))
        resolved_live = bool(prow.get("resolved_from_live_master", False))

        cands = by_symbol.get(cur_sym, [])
        matched_via = "current_symbol"

        if not cands:
            for suffix in ALLOWED_SERIES_SUFFIXES:
                scands = by_symbol.get(f"{cur_sym}-{suffix}", [])
                if scands:
                    cands = scands
                    matched_via = f"series_suffix:{suffix}"
                    break

        if not cands:
            for hsym in hist_syms:
                hcands = by_symbol.get(hsym, [])
                if not hcands:
                    for suffix in ALLOWED_SERIES_SUFFIXES:
                        hcands = by_symbol.get(f"{hsym}-{suffix}", [])
                        if hcands:
                            break
                if hcands:
                    aligned = [
                        c
                        for c in hcands
                        if _names_plausibly_match(pit_name, str(c.get("name", "")), hsym)
                    ]
                    if aligned:
                        cands = aligned
                        matched_via = f"historical_symbol:{hsym}"
                        break

        if len(cands) == 1:
            inst = cands[0]
            kite_name = str(inst.get("name", ""))
            # Flag name mismatch only if NOT ISIN-verified from live master AND names conflict
            name_ok = resolved_live or _names_plausibly_match(pit_name, kite_name, cur_sym)
            status = "MATCHED" if name_ok else "AMBIGUOUS_NAME_MISMATCH"
            mapped_rows.append(
                {
                    "isin": prow["isin"],
                    "pit_symbol": cur_sym,
                    "historical_symbols": prow.get("historical_symbols", ""),
                    "pit_company_name": pit_name,
                    "still_active": bool(prow["still_active"]),
                    "download_start_date": prow["download_start_date"],
                    "download_end_date": prow.get("download_end_date", ""),
                    "kite_tradingsymbol": inst["tradingsymbol"],
                    "instrument_token": int(inst["instrument_token"]),
                    "exchange": inst.get("exchange", "NSE"),
                    "segment": inst.get("segment", "NSE"),
                    "instrument_type": inst.get("instrument_type", "EQ"),
                    "kite_name": kite_name,
                    "match_status": status,
                    "match_note": f"Matched via {matched_via}"
                    + (
                        ""
                        if name_ok
                        else f"; WARNING: '{pit_name}' vs Kite '{kite_name}'"
                    ),
                }
            )
        elif len(cands) > 1:
            mapped_rows.append(
                {
                    "isin": prow["isin"],
                    "pit_symbol": cur_sym,
                    "historical_symbols": prow.get("historical_symbols", ""),
                    "pit_company_name": pit_name,
                    "still_active": bool(prow["still_active"]),
                    "download_start_date": prow["download_start_date"],
                    "download_end_date": prow.get("download_end_date", ""),
                    "kite_tradingsymbol": "",
                    "instrument_token": "",
                    "exchange": "NSE",
                    "segment": "NSE",
                    "instrument_type": "EQ",
                    "kite_name": "",
                    "match_status": "AMBIGUOUS_MULTIPLE_MATCHES",
                    "match_note": f"Found {len(cands)} candidate NSE matches for {cur_sym}",
                }
            )
        else:
            mapped_rows.append(
                {
                    "isin": prow["isin"],
                    "pit_symbol": cur_sym,
                    "historical_symbols": prow.get("historical_symbols", ""),
                    "pit_company_name": pit_name,
                    "still_active": bool(prow["still_active"]),
                    "download_start_date": prow["download_start_date"],
                    "download_end_date": prow.get("download_end_date", ""),
                    "kite_tradingsymbol": "",
                    "instrument_token": "",
                    "exchange": "NSE",
                    "segment": "NSE",
                    "instrument_type": "EQ",
                    "kite_name": "",
                    "match_status": "DELISTED_OR_UNAVAILABLE_ON_KITE",
                    "match_note": "No matching NSE instrument in Kite instrument master",
                }
            )

    out_df = pd.DataFrame(mapped_rows)
    out_mapping_csv.parent.mkdir(parents=True, exist_ok=True)
    out_df.to_csv(out_mapping_csv, index=False)
    return out_df
