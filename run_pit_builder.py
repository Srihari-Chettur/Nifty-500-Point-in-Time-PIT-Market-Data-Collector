"""CLI runner to build the Nifty 500 Point-in-Time (PIT) company list."""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

from nifty500_collector.pit_builder import build_pit_dataset


def main() -> None:
    parser = argparse.ArgumentParser(description="Build Nifty 500 PIT company list")
    parser.add_argument(
        "--use-cache-only",
        action="store_true",
        help="Rebuild PIT outputs strictly from cached press releases, snapshots, and EQUITY_L.csv",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    root = Path(__file__).resolve().parent
    stats = build_pit_dataset(
        current_csv=root / "ind_nifty500list.csv",
        cache_dir=root / "data" / "pit_cache",
        out_dir=root / "outputs",
        target_start_date="2015-01-01",
        use_cache_only=args.use_cache_only,
    )
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
