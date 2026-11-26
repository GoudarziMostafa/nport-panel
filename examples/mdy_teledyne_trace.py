"""Reproducible worked example: trace MDY (CIK:0000936958) -> Teledyne (CIK 0001094285) in 2020Q1.

Reads the built panel Parquets in ``data/panel/`` and prints both vintages side by side:
- 90-day vintage (``fund_quarter_panel.parquet``, ``stock_passive_exposure.parquet``)
- Quarter-start public holdings paired with subsequently reported flows
  (``fund_quarter_panel_realtime.parquet``, ``stock_passive_exposure_realtime.parquet``)
"""

from __future__ import annotations

import polars as pl

from nport_panel.config import PANEL_DIR

MDY_UID = "CIK:0000936958"
TELEDYNE_CIK = "0001094285"
QUARTER = "2020Q1"


def main() -> int:
    for label, fq_file, se_file in [
        ("90-day vintage (cutoff = q_end + 90d)", "fund_quarter_panel.parquet", "stock_passive_exposure.parquet"),
        (
            "Quarter-start public holdings + subsequently reported flows (cutoff = q_start)",
            "fund_quarter_panel_realtime.parquet",
            "stock_passive_exposure_realtime.parquet",
        ),
    ]:
        fq = pl.read_parquet(PANEL_DIR / fq_file)
        se = pl.read_parquet(PANEL_DIR / se_file)

        mdy = fq.filter((pl.col("fund_uid") == MDY_UID) & (pl.col("quarter") == QUARTER)).row(0, named=True)
        tdy = se.filter((pl.col("issuer_cik") == TELEDYNE_CIK) & (pl.col("quarter") == QUARTER)).row(0, named=True)

        print(f"\n=== {label} ===")
        print(
            f"MDY ({MDY_UID}) | N-CEN={mdy['ncen_accession_number']} (filed {mdy['ncen_filing_date']}) | "
            f"Lagged N-PORT={mdy['lagged_accession_number']} (report {mdy['lagged_report_date']}, "
            f"filed {mdy['lagged_filed_date']}, staleness={mdy['holdings_staleness_days']}d)"
        )
        print(
            f"  Lagged NAV=${mdy['lagged_net_assets']/1e9:,.3f}B | "
            f"Sales=${mdy['sales_q']/1e9:,.3f}B | Redemptions=${mdy['redemption_q']/1e9:,.3f}B | "
            f"Net Flow=${mdy['net_flow_q']/1e9:+,.3f}B | Flow filed <= {mdy['flow_max_filed_date']}"
        )
        if mdy["flow_tna_reconcil_err_pct"] is not None:
            print(f"  TNA law-of-motion error: {mdy['flow_tna_reconcil_err_pct']:.3f}%")
        print(
            f"Teledyne ({TELEDYNE_CIK}) | Lagged Passive Holdings=${tdy['passive_holdings_lag_usd']/1e6:,.2f}M "
            f"({tdy['n_passive_funds']} funds) | Matched Holdings=${tdy['passive_holdings_with_flows_lag_usd']/1e6:,.2f}M "
            f"({tdy['n_passive_funds_with_flows']} funds, {tdy['flow_coverage_value_share']*100:.2f}% value coverage)"
        )
        print(
            f"  Estimated Passive Flow Exposure=${tdy['passive_flow_usd']/1e6:+,.2f}M | "
            f"Ratio (all holders)={tdy['passive_flow_to_holdings_ratio']*100:+.3f}% | "
            f"Ratio (matched)={tdy['passive_flow_to_matched_holdings_ratio']*100:+.3f}% | "
            f"max_flow_filed_date={tdy['max_flow_filed_date']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
