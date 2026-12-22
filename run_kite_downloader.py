"""CLI entry point for Kite Connect instrument mapping, downloading, and validation."""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

from nifty500_collector.config import (
    create_kite_client,
    generate_access_token,
    load_kite_config,
)
from nifty500_collector.db import DownloadStateDB
from nifty500_collector.downloader import download_universe
from nifty500_collector.instruments import (
    fetch_or_load_nse_instruments,
    map_pit_companies_to_kite,
)
from nifty500_collector.reporter import write_collection_summary
from nifty500_collector.validator import run_validation_and_missing_analysis


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Zerodha Kite Connect Nifty 500 Historical Downloader"
    )
    parser.add_argument(
        "--stage",
        choices=["instruments", "download", "validate", "all"],
        default="instruments",
        help="Execution stage. Run 'instruments' first to validate mapping before downloading.",
    )
    parser.add_argument(
        "--generate-token",
        default=None,
        help="Exchange a Kite request_token for an access_token and save to key.env",
    )
    parser.add_argument("--refresh-instruments", action="store_true")
    parser.add_argument("--start-date", default="2015-01-01")
    parser.add_argument("--end-date", default=None)
    parser.add_argument(
        "--intervals",
        nargs="+",
        choices=["day", "5minute"],
        default=["day", "5minute"],
    )
    parser.add_argument(
        "--pit-window-only",
        action="store_true",
        help="Download only [download_start_date, download_end_date] instead of full 2015-present.",
    )
    parser.add_argument("--limit-symbols", type=int, default=None)
    args = parser.parse_args()

    root = Path(__file__).resolve().parent
    out_dir = root / "outputs"
    data_dir = root / "data"
    out_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler(out_dir / "download_execution.log", encoding="utf-8"),
        ],
    )

    if args.generate_token:
        token = generate_access_token(root, args.generate_token, save_to_env=True)
        print(f"Saved KITE_ACCESS_TOKEN (length={len(token)}) to key.env")
        return

    pit_list = out_dir / "pit_company_list.csv"
    mapping_csv = out_dir / "instrument_mapping.csv"
    inst_cache = data_dir / "kite_nse_instruments.csv"

    if args.stage in ("instruments", "all"):
        if not pit_list.exists():
            raise FileNotFoundError(
                f"{pit_list} not found. Run 'python run_pit_builder.py' first."
            )
        cfg = load_kite_config(root)
        kite = create_kite_client(cfg, require_access_token=False)
        inst_df = fetch_or_load_nse_instruments(
            kite=kite, cache_path=inst_cache, refresh=args.refresh_instruments
        )
        map_df = map_pit_companies_to_kite(pit_list, inst_df, mapping_csv)
        print("Instrument mapping summary:")
        print(map_df["match_status"].value_counts().to_dict())

    if args.stage in ("download", "all"):
        cfg = load_kite_config(root)
        kite = create_kite_client(cfg, require_access_token=True)
        db = DownloadStateDB(data_dir / "download_state.db")
        try:
            dl_stats = download_universe(
                kite=kite,
                mapping_csv=mapping_csv,
                data_dir=data_dir,
                out_dir=out_dir,
                db=db,
                intervals=tuple(args.intervals),
                start_date=args.start_date,
                end_date=args.end_date,
                use_full_2015_window=not args.pit_window_only,
                limit_symbols=args.limit_symbols,
            )
            print("Download stats:", json.dumps(dl_stats, indent=2))
        finally:
            db.close()

    if args.stage in ("validate", "all"):
        db = DownloadStateDB(data_dir / "download_state.db")
        try:
            run_validation_and_missing_analysis(
                mapping_csv=mapping_csv,
                data_dir=data_dir,
                out_dir=out_dir,
                db=db,
                expected_start_date=args.start_date,
                expected_end_date=args.end_date,
            )
            summary = write_collection_summary(
                mapping_csv=mapping_csv,
                missing_report_csv=out_dir / "missing_data_report.csv",
                validation_report_csv=out_dir / "data_validation_report.csv",
                out_dir=out_dir,
            )
            print("Collection summary:", json.dumps(summary, indent=2))
        finally:
            db.close()


if __name__ == "__main__":
    main()
