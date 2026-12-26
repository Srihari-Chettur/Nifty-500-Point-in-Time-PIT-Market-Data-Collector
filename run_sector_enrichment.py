"""CLI runner to enrich PIT Nifty 500 datasets with ISIN-based sectoral data."""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

from nifty500_collector.sector_enrichment import enrich_pit_with_sectors


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Add ISIN-keyed NSE sectoral data to PIT datasets"
    )
    parser.add_argument(
        "--use-cache-only",
        action="store_true",
        help="Do not make network calls; use cached Nifty/Yahoo sector files only.",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    root = Path(__file__).resolve().parent
    stats = enrich_pit_with_sectors(
        pit_company_csv=root / "outputs" / "pit_company_list.csv",
        membership_intervals_csv=root / "outputs" / "membership_intervals.csv",
        current_csv=root / "ind_nifty500list.csv",
        cache_dir=root / "data" / "pit_cache",
        out_dir=root / "outputs",
        use_cache_only=args.use_cache_only,
    )
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
