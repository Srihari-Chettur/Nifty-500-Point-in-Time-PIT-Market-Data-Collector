"""Summary and execution report generator for Kite historical data collection."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Dict

import pandas as pd


def write_collection_summary(
    mapping_csv: Path,
    missing_report_csv: Path,
    validation_report_csv: Path,
    out_dir: Path,
) -> Dict[str, object]:
    """Generate collection_summary.json and collection_summary.md."""
    out_dir.mkdir(parents=True, exist_ok=True)
    mapping_df = pd.read_csv(mapping_csv).drop_duplicates(subset=["pit_symbol"], keep="first")
    miss_df = pd.read_csv(missing_report_csv)
    val_df = pd.read_csv(validation_report_csv)

    unavailable_cnt = int((mapping_df["match_status"] != "MATCHED").sum())

    interval_stats: Dict[str, Dict[str, object]] = {}
    for interval in ("day", "5minute"):
        sub = miss_df[miss_df["interval"] == interval]
        with_data = sub[sub["total_candles"] > 0]
        complete_cnt = int(sub["appears_complete"].sum()) if len(sub) else 0
        partial_cnt = int(((sub["total_candles"] > 0) & (~sub["appears_complete"])).sum())
        non_empty_starts = [
            str(d) for d in with_data["actual_first_candle_date"].dropna() if str(d)
        ]
        non_empty_ends = [
            str(d) for d in with_data["actual_last_candle_date"].dropna() if str(d)
        ]
        interval_stats[interval] = {
            "stocks_complete": complete_cnt,
            "stocks_partial": partial_cnt,
            "stocks_with_data": len(with_data),
            "earliest_date": min(non_empty_starts) if non_empty_starts else "",
            "latest_date": max(non_empty_ends) if non_empty_ends else "",
            "total_candles": int(sub["total_candles"].sum()),
            "total_api_errors": int(sub["api_errors"].sum()),
        }

    summary = {
        "historical_constituents_identified": len(mapping_df),
        "matched_on_kite": int((mapping_df["match_status"] == "MATCHED").sum()),
        "unavailable_on_kite": unavailable_cnt,
        "intervals": interval_stats,
        "validation_issues_count": len(val_df),
    }

    (out_dir / "collection_summary.json").write_text(
        json.dumps(summary, indent=2), encoding="utf-8"
    )

    lines = [
        "# Nifty 500 Kite Connect Historical Data Collection Summary",
        "",
        f"- **Historical constituents identified**: {summary['historical_constituents_identified']}",
        f"- **Matched on Kite NSE master**: {summary['matched_on_kite']}",
        f"- **Unavailable / delisted / ambiguous on Kite**: {summary['unavailable_on_kite']}",
        f"- **Validation issues logged**: {summary['validation_issues_count']}",
        "",
    ]
    for interval, st in interval_stats.items():
        lines.extend(
            [
                f"## Interval: `{interval}`",
                f"- **Stocks successfully downloaded (complete)**: {st['stocks_complete']}",
                f"- **Stocks partially downloaded**: {st['stocks_partial']}",
                f"- **Earliest available date**: {st['earliest_date'] or 'N/A'}",
                f"- **Latest available date**: {st['latest_date'] or 'N/A'}",
                f"- **Total candles collected**: {st['total_candles']}",
                f"- **API errors logged**: {st['total_api_errors']}",
                "",
            ]
        )

    (out_dir / "collection_summary.md").write_text("\n".join(lines), encoding="utf-8")
    return summary
