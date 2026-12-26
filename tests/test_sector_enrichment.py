"""Unit tests for ISIN-keyed sectoral enrichment."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

import pandas as pd

from nifty500_collector.sector_enrichment import (
    enrich_pit_with_sectors,
    map_yahoo_and_legacy_to_nse,
)


def test_map_yahoo_and_legacy_to_nse() -> None:
    assert map_yahoo_and_legacy_to_nse(
        "Financial Services", "Banks - Regional", "BANKS", "State Bank of India"
    ) == ("Financial Services", "HIGH")
    assert map_yahoo_and_legacy_to_nse(
        "Consumer Cyclical", "Lodging", "HOTELS", "EIH Ltd"
    ) == ("Consumer Services", "HIGH")
    assert map_yahoo_and_legacy_to_nse(
        "Basic Materials", "Building Materials", "CEMENT & CEMENT PRODUCTS", "ACC Ltd"
    ) == ("Construction Materials", "HIGH")
    assert map_yahoo_and_legacy_to_nse(
        "", "", "CONSTRUCTION", "Ansal Properties & Infrastructure"
    ) == ("Realty", "MEDIUM")
    assert map_yahoo_and_legacy_to_nse(
        "", "", "PHARMA", "Elder Pharmaceuticals Ltd"
    ) == ("Healthcare", "MEDIUM")


def test_enrich_pit_with_sectors_offline_hierarchy() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        cache_dir = root / "cache"
        snap_dir = cache_dir / "constituent_snapshots"
        sec_cache = cache_dir / "sector_cache"
        out_dir = root / "outputs"
        snap_dir.mkdir(parents=True)
        sec_cache.mkdir(parents=True)
        out_dir.mkdir(parents=True)

        current_csv = root / "ind_nifty500list.csv"
        pd.DataFrame(
            [
                {
                    "Company Name": "Infosys Ltd.",
                    "Industry": "Information Technology",
                    "Symbol": "INFY",
                    "Series": "EQ",
                    "ISIN Code": "INE009A01021",
                }
            ]
        ).to_csv(current_csv, index=False)

        pd.DataFrame(
            [
                {
                    "Company Name": "Old Energy Corp",
                    "Industry": "POWER",
                    "Symbol": "OLDPWR",
                    "Series": "EQ",
                    "ISIN Code": "INE111A01011",
                },
                {
                    "Company Name": "Old Legacy Pharma",
                    "Industry": "PHARMA",
                    "Symbol": "OLDPHM",
                    "Series": "EQ",
                    "ISIN Code": "INE222A01022",
                },
            ]
        ).to_csv(snap_dir / "nifty500_2015-03-25.csv", index=False)

        # Yahoo ISIN cache covers INE111A01011; include a bogus "nan" key to verify
        # empty/NaN prior_isins_in_chain never falls back to it.
        (sec_cache / "yahoo_isin_sectors.json").write_text(
            json.dumps(
                {
                    "nan": {
                        "yahoo_symbol": "NAN",
                        "yahoo_sector": "Financial Services",
                        "yahoo_industry": "Asset Management",
                        "yahoo_name": "Nuveen Fund",
                    },
                    "INE111A01011": {
                        "yahoo_symbol": "OLDPWR.NS",
                        "yahoo_sector": "Utilities",
                        "yahoo_industry": "Utilities - Independent Power Producers",
                        "yahoo_name": "Old Energy Corp",
                    },
                }
            ),
            encoding="utf-8",
        )

        pit_csv = out_dir / "pit_company_list.csv"
        pd.DataFrame(
            [
                {
                    "isin": "INE009A01021",
                    "prior_isins_in_chain": float("nan"),
                    "current_symbol": "INFY",
                    "historical_symbols": "INFY",
                    "company_name": "Infosys Ltd.",
                    "series": "EQ",
                    "resolved_from_live_master": True,
                    "membership_start_date": "2010-01-02",
                    "membership_end_date": "",
                    "still_active": True,
                    "download_start_date": "2015-01-01",
                    "download_end_date": "",
                    "pit_intervals_count": 1,
                },
                {
                    "isin": "INE111A01011",
                    "prior_isins_in_chain": float("nan"),
                    "current_symbol": "OLDPWR",
                    "historical_symbols": "OLDPWR",
                    "company_name": "Old Energy Corp",
                    "series": "EQ",
                    "resolved_from_live_master": False,
                    "membership_start_date": "2015-03-25",
                    "membership_end_date": "2018-03-31",
                    "still_active": False,
                    "download_start_date": "2015-03-25",
                    "download_end_date": "2018-03-31",
                    "pit_intervals_count": 1,
                },
                {
                    "isin": "INE222A01022",
                    "prior_isins_in_chain": float("nan"),
                    "current_symbol": "OLDPHM",
                    "historical_symbols": "OLDPHM",
                    "company_name": "Old Legacy Pharma",
                    "series": "EQ",
                    "resolved_from_live_master": False,
                    "membership_start_date": "2015-03-25",
                    "membership_end_date": "2017-03-31",
                    "still_active": False,
                    "download_start_date": "2015-03-25",
                    "download_end_date": "2017-03-31",
                    "pit_intervals_count": 1,
                },
            ]
        ).to_csv(pit_csv, index=False)

        iv_csv = out_dir / "membership_intervals.csv"
        pd.DataFrame(
            [
                {"isin": "INE009A01021", "symbol": "INFY", "start_date": "2010-01-02", "end_date": ""},
                {"isin": "INE111A01011", "symbol": "OLDPWR", "start_date": "2015-03-25", "end_date": "2018-03-31"},
                {"isin": "INE222A01022", "symbol": "OLDPHM", "start_date": "2015-03-25", "end_date": "2017-03-31"},
            ]
        ).to_csv(iv_csv, index=False)

        stats = enrich_pit_with_sectors(
            pit_company_csv=pit_csv,
            membership_intervals_csv=iv_csv,
            current_csv=current_csv,
            cache_dir=cache_dir,
            out_dir=out_dir,
            use_cache_only=True,
        )
        assert stats["pit_companies_enriched"] == 3
        assert stats["high_confidence"] == 2
        assert stats["medium_confidence"] == 1

        enriched_pit = pd.read_csv(pit_csv)
        assert list(enriched_pit["sector"]) == [
            "Information Technology",
            "Power",
            "Healthcare",
        ]
        enriched_iv = pd.read_csv(iv_csv)
        assert list(enriched_iv["sector"]) == [
            "Information Technology",
            "Power",
            "Healthcare",
        ]
