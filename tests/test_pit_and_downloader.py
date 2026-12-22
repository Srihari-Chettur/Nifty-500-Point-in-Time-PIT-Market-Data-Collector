"""Unit tests for PIT parsing, Kite instrument mapping, chunked downloader, and validation."""

from __future__ import annotations

import tempfile
from datetime import date
from pathlib import Path

import pandas as pd

from nifty500_collector.db import DownloadStateDB
from nifty500_collector.downloader import (
    RateLimiter,
    build_date_chunks,
    download_universe,
    merge_candles_safely,
)
from nifty500_collector.instruments import map_pit_companies_to_kite
from nifty500_collector.pit_builder import parse_press_release
from nifty500_collector.reporter import write_collection_summary
from nifty500_collector.validator import run_validation_and_missing_analysis


def test_parse_press_release_broad_nifty500_only() -> None:
    text = """
    1) Nifty 500 Index
    The following companies are being excluded:
    Sr. No. Company Name Symbol
    1 Alpha Corp Ltd ALPHA
    The following companies are being included:
    Sr. No. Company Name Symbol
    1 Beta Ltd BETA

    2) Nifty500 Value 50 Index
    The following companies are being excluded:
    1 Gamma Ltd GAMMA
    """
    events = parse_press_release(text, is_dedicated_500=False)
    assert events == [
        {"action": "exclude", "company_name": "Alpha Corp Ltd", "symbol": "ALPHA"},
        {"action": "include", "company_name": "Beta Ltd", "symbol": "BETA"},
    ]


def test_chunk_limits_and_rate_limiter() -> None:
    d_chunks = build_date_chunks(date(2015, 1, 1), date(2026, 12, 19), "day")
    assert all((e - s).days + 1 <= 2000 for s, e in d_chunks)
    assert d_chunks[0][0] == date(2015, 1, 1)
    assert d_chunks[-1][1] == date(2026, 12, 19)

    m_chunks = build_date_chunks(date(2025, 1, 1), date(2025, 12, 31), "5minute")
    assert all((e - s).days + 1 <= 100 for s, e in m_chunks)

    limiter = RateLimiter(3.0)
    assert limiter.min_interval >= 0.34


def test_merge_candles_conflict_detection() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        csv_path = tmp_path / "INFY.csv"
        conflicts_path = tmp_path / "conflicts.csv"

        df1 = pd.DataFrame(
            [
                {
                    "timestamp": "2025-01-02T00:00:00+05:30",
                    "open": 100.0,
                    "high": 105.0,
                    "low": 99.0,
                    "close": 104.0,
                    "volume": 1000,
                    "symbol": "INFY",
                    "interval": "day",
                }
            ]
        )
        rows, conf = merge_candles_safely(csv_path, df1, conflicts_path)
        assert rows == 1 and conf == 0

        # Overlapping timestamp with conflicting close price + one new timestamp
        df2 = pd.DataFrame(
            [
                {
                    "timestamp": "2025-01-02T00:00:00+05:30",
                    "open": 100.0,
                    "high": 105.0,
                    "low": 99.0,
                    "close": 999.0,
                    "volume": 1000,
                    "symbol": "INFY",
                    "interval": "day",
                },
                {
                    "timestamp": "2025-01-03T00:00:00+05:30",
                    "open": 104.0,
                    "high": 106.0,
                    "low": 103.0,
                    "close": 105.0,
                    "volume": 1200,
                    "symbol": "INFY",
                    "interval": "day",
                },
            ]
        )
        rows2, conf2 = merge_candles_safely(csv_path, df2, conflicts_path)
        assert rows2 == 2
        assert conf2 == 1
        assert conflicts_path.exists()
        saved = pd.read_csv(csv_path)
        # Original close=104.0 was preserved rather than overwritten
        assert float(saved.loc[0, "close"]) == 104.0


def test_instrument_mapping_download_resume_and_validation() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        pit_csv = root / "pit.csv"
        mapping_csv = root / "mapping.csv"
        out_dir = root / "outputs"
        data_dir = root / "data"

        pd.DataFrame(
            [
                {
                    "isin": "INE009A01021",
                    "prior_isins_in_chain": "",
                    "current_symbol": "INFY",
                    "historical_symbols": "INFY",
                    "company_name": "Infosys Limited",
                    "series": "EQ",
                    "resolved_from_live_master": True,
                    "membership_start_date": "2015-01-01",
                    "membership_end_date": "",
                    "still_active": True,
                    "download_start_date": "2015-01-01",
                    "download_end_date": "",
                    "pit_intervals_count": 1,
                },
                {
                    "isin": "INE089C01029",
                    "prior_isins_in_chain": "",
                    "current_symbol": "STLTECH",
                    "historical_symbols": "STLTECH",
                    "company_name": "Sterlite Technologies Ltd.",
                    "series": "BE",
                    "resolved_from_live_master": True,
                    "membership_start_date": "2015-01-01",
                    "membership_end_date": "",
                    "still_active": True,
                    "download_start_date": "2015-01-01",
                    "download_end_date": "",
                    "pit_intervals_count": 1,
                },
                {
                    "isin": "INE999Z99999",
                    "prior_isins_in_chain": "",
                    "current_symbol": "OLDCO",
                    "historical_symbols": "OLDCO",
                    "company_name": "Old Delisted Ltd",
                    "series": "EQ",
                    "resolved_from_live_master": False,
                    "membership_start_date": "2015-01-01",
                    "membership_end_date": "2018-03-31",
                    "still_active": False,
                    "download_start_date": "2015-01-01",
                    "download_end_date": "2018-03-31",
                    "pit_intervals_count": 1,
                },
            ]
        ).to_csv(pit_csv, index=False)

        inst_df = pd.DataFrame(
            [
                {
                    "instrument_token": 408065,
                    "tradingsymbol": "INFY",
                    "name": "INFOSYS",
                    "exchange": "NSE",
                    "segment": "NSE",
                    "instrument_type": "EQ",
                },
                {
                    "instrument_token": 2384129,
                    "tradingsymbol": "STLTECH-BE",
                    "name": "STERLITE TECHNOLOGIES",
                    "exchange": "NSE",
                    "segment": "NSE",
                    "instrument_type": "EQ",
                },
            ]
        )

        mapped = map_pit_companies_to_kite(pit_csv, inst_df, mapping_csv)
        assert list(mapped["match_status"]) == [
            "MATCHED",
            "MATCHED",
            "DELISTED_OR_UNAVAILABLE_ON_KITE",
        ]
        assert list(mapped["kite_tradingsymbol"])[:2] == ["INFY", "STLTECH-BE"]

        class FakeKite:
            def __init__(self) -> None:
                self.calls = 0

            def historical_data(
                self, instrument_token, from_date, to_date, interval, continuous=False, oi=False
            ):
                self.calls += 1
                if interval == "day":
                    return [
                        {
                            "date": pd.Timestamp("2025-01-02 00:00:00+05:30").to_pydatetime(),
                            "open": 100.0,
                            "high": 102.0,
                            "low": 99.0,
                            "close": 101.0,
                            "volume": 5000,
                        }
                    ]
                return [
                    {
                        "date": pd.Timestamp("2025-01-02 09:15:00+05:30").to_pydatetime(),
                        "open": 100.0,
                        "high": 101.0,
                        "low": 99.5,
                        "close": 100.5,
                        "volume": 500,
                    },
                    {
                        "date": pd.Timestamp("2025-01-02 15:25:00+05:30").to_pydatetime(),
                        "open": 100.5,
                        "high": 101.5,
                        "low": 100.0,
                        "close": 101.0,
                        "volume": 600,
                    },
                ]

        kite = FakeKite()
        db = DownloadStateDB(data_dir / "download_state.db")
        try:
            st1 = download_universe(
                kite=kite,
                mapping_csv=mapping_csv,
                data_dir=data_dir,
                out_dir=out_dir,
                db=db,
                intervals=("day", "5minute"),
                start_date="2025-01-01",
                end_date="2025-01-05",
            )
            assert st1["chunks_completed"] == 4
            assert kite.calls == 4

            # Second run must skip completed chunks via SQLite checkpoint
            st2 = download_universe(
                kite=kite,
                mapping_csv=mapping_csv,
                data_dir=data_dir,
                out_dir=out_dir,
                db=db,
                intervals=("day", "5minute"),
                start_date="2025-01-01",
                end_date="2025-01-05",
            )
            assert st2["chunks_skipped"] == 4
            assert kite.calls == 4

            val_df, miss_df = run_validation_and_missing_analysis(
                mapping_csv=mapping_csv,
                data_dir=data_dir,
                out_dir=out_dir,
                db=db,
                expected_start_date="2025-01-01",
                expected_end_date="2025-01-05",
            )
            assert val_df.empty
            assert len(miss_df) == 6
            summary = write_collection_summary(
                mapping_csv=mapping_csv,
                missing_report_csv=out_dir / "missing_data_report.csv",
                validation_report_csv=out_dir / "data_validation_report.csv",
                out_dir=out_dir,
            )
            assert summary["matched_on_kite"] == 2
            assert summary["unavailable_on_kite"] == 1
        finally:
            db.close()
