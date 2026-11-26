"""End-to-end clean-room quarterly passive U.S. equity panel builder.

Orchestrates Phases 3 and 4 inputs using modular Polars components:
- ``fund_identity``: canonical ``fund_uid`` and ``class_uid``
- ``clean_base``: sentinel cleanup, filing context joins, clean ``net_flow``
- ``dedup``: strict point-in-time (``filed_date <= as_of_date``) deterministic dedup
- ``eligibility``: cross-quarter as-of N-CEN parser + UIT ETF inclusion + lagged 80% U.S. equity rule
- ``issuer_link``: 100% public 5-tier date-bounded ``(cusip, report_date) -> issuer_cik`` bridge
- ``calendar``: exact calendar-quarter flows, separate class returns, lagged holdings pairing,
  and stock-level passive flow-exposure outputs

Emits both point-in-time vintages into ``data/panel/``:
1. Default (``first_published``, ``cutoff = q_end + 90d``): first-published vintage for quarter ``q``
   outcomes and pre-quarter holdings, strictly excluding later-year amendments/restatements.
2. Real-time (``realtime``, ``cutoff = q_start`` for lagged holdings & N-CEN eligibility;
   ``cutoff = q_end + 90d`` for realized quarter ``q`` flows/returns): strictly pre-quarter
   publicly observable portfolios.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import polars as pl

from nport_panel.calendar import (
    aggregate_series_quarter_returns,
    compound_quarterly_class_returns,
    compute_stock_passive_exposure,
    generate_quarters,
    pair_lagged_holdings,
    rollup_quarterly_flows,
)
from nport_panel.clean_base import (
    build_filings_context,
    clean_filings,
    clean_flows,
    clean_holdings,
    clean_returns,
)
from nport_panel.config import (
    INTERIM_DIR,
    PANEL_DIR,
    SEC_NCEN_DIR,
    ZIPLIME_NPORT_DIR,
    ZIPLIME_SECMASTER_DIR,
)
from nport_panel.dedup import dedup_filings, dedup_flows, dedup_returns
from nport_panel.eligibility import (
    classify_eligibility,
    load_all_ncen,
    rank_ncen_as_of,
)
from nport_panel.issuer_link import (
    build_dated_bridge,
    build_lei_fallback_map,
    load_secmaster_observations,
    resolve_holdings_issuers,
    resolve_holdings_issuers_by_quarter,
)


def _compute_all_filing_equity_shares(
    cleaned_filings: pl.DataFrame,
    nport_dir: Path = ZIPLIME_NPORT_DIR,
) -> pl.DataFrame:
    """Compute U.S. equity share per N-PORT accession by streaming quarter-by-quarter.

    Avoids loading all ~145M holdings rows into RAM at once.
    """
    holdings_root = nport_dir / "data" / "holdings"
    quarter_dirs = sorted(p for p in holdings_root.glob("kind=*") if p.is_dir())
    if not quarter_dirs:
        raise FileNotFoundError(f"No holdings partitions found under {holdings_root}")

    agg_parts: list[pl.DataFrame] = []
    filings_min = cleaned_filings.select("accession_number", "fund_uid", "report_date", "net_assets")

    for qdir in quarter_dirs:
        parquet_files = sorted(qdir.glob("*.parquet"))
        if not parquet_files:
            continue
        lf = pl.scan_parquet(parquet_files).select(
            "accession_number",
            "asset_category",
            "investment_country",
            "value_usd",
        )
        # Filter filings_min to accessions in this partition via inner join on grouped holdings
        is_us_ec = (
            pl.col("asset_category").cast(pl.String).str.strip_chars().str.to_uppercase() == "EC"
        ) & (
            pl.col("investment_country").cast(pl.String).str.strip_chars().str.to_uppercase() == "US"
        )
        part_agg = (
            lf.group_by("accession_number")
            .agg(
                pl.when(is_us_ec)
                .then(pl.col("value_usd").cast(pl.Float64))
                .otherwise(0.0)
                .sum()
                .alias("us_equity_value_usd"),
                pl.col("value_usd").cast(pl.Float64).sum().alias("total_holdings_value_usd"),
                pl.len().cast(pl.Int64).alias("n_holdings"),
                is_us_ec.fill_null(False).sum().cast(pl.Int64).alias("n_us_ec_holdings"),
            )
            .collect()
        )
        agg_parts.append(part_agg)

    all_agg = (
        pl.concat(agg_parts, how="vertical")
        .group_by("accession_number")
        .agg(
            pl.col("us_equity_value_usd").sum(),
            pl.col("total_holdings_value_usd").sum(),
            pl.col("n_holdings").sum(),
            pl.col("n_us_ec_holdings").sum(),
        )
    )

    return (
        filings_min.join(all_agg, on="accession_number", how="left")
        .with_columns(
            pl.col("us_equity_value_usd").fill_null(0.0),
            pl.col("total_holdings_value_usd").fill_null(0.0),
            pl.col("n_holdings").fill_null(0),
            pl.col("n_us_ec_holdings").fill_null(0),
        )
        .with_columns(
            pl.when(pl.col("net_assets").is_not_null() & (pl.col("net_assets") > 0.0))
            .then(pl.col("us_equity_value_usd") / pl.col("net_assets"))
            .otherwise(None)
            .cast(pl.Float64)
            .alias("us_equity_share")
        )
    )


def _compute_as_of_quarterly_flows_and_returns(
    cleaned_flows: pl.DataFrame,
    cleaned_returns: pl.DataFrame,
    quarters: list[dict[str, Any]],
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """Build strict as-of (``filed_date <= q_end + 90d``) quarterly flows, class returns,
    and monthly-compounded TNA reconciliation components per quarter.
    """
    flow_q_parts: list[pl.DataFrame] = []
    class_ret_q_parts: list[pl.DataFrame] = []
    monthly_reconcil_parts: list[pl.DataFrame] = []

    for spec in quarters:
        q_label = spec["quarter"]
        cutoff = spec["cutoff_first_pub"]
        m_ends = spec["month_ends"]

        # Filter to the 3 months of quarter q FIRST (huge speedup!), then strict as-of dedup
        f_slice = cleaned_flows.filter(pl.col("month_end").is_in(m_ends))
        f_dedup = dedup_flows(f_slice, as_of_date=cutoff)
        flow_q_parts.append(rollup_quarterly_flows(f_dedup, [spec]))

        r_slice = cleaned_returns.filter(pl.col("month_end").is_in(m_ends))
        r_dedup = dedup_returns(r_slice, as_of_date=cutoff, class_col="class_uid")
        class_ret_q_parts.append(compound_quarterly_class_returns(r_dedup, [spec], class_col="class_uid"))

        # Monthly median return per (fund_uid, month_end) for exact monthly TNA law of motion
        r_med_m = (
            r_dedup.group_by(["fund_uid", "month_end"])
            .agg(pl.col("total_return_pct").median().alias("med_ret_pct"))
        )
        fm = (
            f_dedup.select("fund_uid", "month_end", "net_flow", "sales_minus_redemption")
            .join(r_med_m, on=["fund_uid", "month_end"], how="inner")
            .with_columns(pl.lit(q_label, dtype=pl.String).alias("quarter"))
        )
        monthly_reconcil_parts.append(fm)

    flows_q = pl.concat(flow_q_parts, how="vertical").sort(["fund_uid", "quarter"])
    class_returns_q = pl.concat(class_ret_q_parts, how="vertical").sort(["fund_uid", "class_uid", "quarter"])
    monthly_reconcil = pl.concat(monthly_reconcil_parts, how="vertical").sort(["fund_uid", "quarter", "month_end"])
    return flows_q, class_returns_q, monthly_reconcil


def _compute_ending_filings_as_of(
    filings_enriched: pl.DataFrame,
    quarters: list[dict[str, Any]],
) -> pl.DataFrame:
    """Select each fund's ending-quarter filing (``report_date == q_end``, ``filed_date <= q_end + 90d``)."""
    parts: list[pl.DataFrame] = []
    for spec in quarters:
        q_label = spec["quarter"]
        q_end = spec["q_end"]
        cutoff = spec["cutoff_first_pub"]
        sub = filings_enriched.filter(pl.col("report_date") == pl.lit(q_end, dtype=pl.Date))
        d = dedup_filings(sub, as_of_date=cutoff)
        if not d.is_empty():
            parts.append(
                d.select(
                    pl.col("fund_uid"),
                    pl.lit(q_label, dtype=pl.String).alias("quarter"),
                    pl.col("accession_number").alias("ending_accession_number"),
                    pl.col("report_date").alias("ending_report_date"),
                    pl.col("filed_date").alias("ending_filed_date"),
                    pl.col("net_assets").alias("ending_net_assets"),
                )
            )
    if not parts:
        return pl.DataFrame(
            schema={
                "fund_uid": pl.String,
                "quarter": pl.String,
                "ending_accession_number": pl.String,
                "ending_report_date": pl.Date,
                "ending_filed_date": pl.Date,
                "ending_net_assets": pl.Float64,
            }
        )
    return pl.concat(parts, how="vertical").sort(["fund_uid", "quarter"])


def _attach_tna_reconciliation(
    panel: pl.DataFrame,
    monthly_reconcil: pl.DataFrame,
) -> pl.DataFrame:
    """Compute monthly-compounded TNA law-of-motion reconciliation error for calendar-FYE fund-quarters.

    For fund-quarters where ``is_calendar_fye`` is True, ``has_full_3m_flows`` is True,
    ``lagged_net_assets > 0``, and ``ending_net_assets`` is observed at ``q_end``:
      ``TNA_hat = (((TNA_0 * (1+r1) + F1) * (1+r2) + F2) * (1+r3) + F3)``
      ``flow_tna_reconcil_err_pct = abs(TNA_end - TNA_hat) / TNA_0 * 100``
    Computed for both ``net_flow`` (sales + reinvestment - redemption) and
    ``sales_minus_redemption``.
    """
    candidates = panel.filter(
        pl.col("is_calendar_fye").fill_null(False)
        & pl.col("has_full_3m_flows").fill_null(False)
        & pl.col("lagged_net_assets").is_not_null()
        & (pl.col("lagged_net_assets") > 0.0)
        & pl.col("ending_net_assets").is_not_null()
    ).select("fund_uid", "quarter", "lagged_net_assets", "ending_net_assets")

    if candidates.is_empty():
        return panel.with_columns(
            pl.lit(None, dtype=pl.Float64).alias("tna_hat_nf"),
            pl.lit(None, dtype=pl.Float64).alias("flow_tna_reconcil_err_pct"),
            pl.lit(None, dtype=pl.Float64).alias("flow_tna_reconcil_err_sr_pct"),
        )

    # Join monthly flows & returns (must have all 3 months with non-null return & flow)
    joined = (
        candidates.join(monthly_reconcil, on=["fund_uid", "quarter"], how="inner")
        .filter(pl.col("med_ret_pct").is_not_null() & pl.col("net_flow").is_not_null())
        .sort(["fund_uid", "quarter", "month_end"])
        .with_columns(
            pl.int_range(1, pl.len() + 1).over(["fund_uid", "quarter"]).alias("_m_idx"),
            pl.len().over(["fund_uid", "quarter"]).alias("_m_cnt"),
        )
        .filter(pl.col("_m_cnt") == 3)
    )

    if joined.is_empty():
        return panel.with_columns(
            pl.lit(None, dtype=pl.Float64).alias("tna_hat_nf"),
            pl.lit(None, dtype=pl.Float64).alias("flow_tna_reconcil_err_pct"),
            pl.lit(None, dtype=pl.Float64).alias("flow_tna_reconcil_err_sr_pct"),
        )

    # Vectorized 3-month pivot computation (exact, fast, zero Python loops!)
    m1 = joined.filter(pl.col("_m_idx") == 1).select(
        "fund_uid",
        "quarter",
        "lagged_net_assets",
        "ending_net_assets",
        (pl.col("med_ret_pct") / 100.0).alias("r1"),
        pl.col("net_flow").alias("f1"),
        pl.col("sales_minus_redemption").fill_null(0.0).alias("sr1"),
    )
    m2 = joined.filter(pl.col("_m_idx") == 2).select(
        "fund_uid",
        "quarter",
        (pl.col("med_ret_pct") / 100.0).alias("r2"),
        pl.col("net_flow").alias("f2"),
        pl.col("sales_minus_redemption").fill_null(0.0).alias("sr2"),
    )
    m3 = joined.filter(pl.col("_m_idx") == 3).select(
        "fund_uid",
        "quarter",
        (pl.col("med_ret_pct") / 100.0).alias("r3"),
        pl.col("net_flow").alias("f3"),
        pl.col("sales_minus_redemption").fill_null(0.0).alias("sr3"),
    )

    reconcil = (
        m1.join(m2, on=["fund_uid", "quarter"], how="inner")
        .join(m3, on=["fund_uid", "quarter"], how="inner")
        .with_columns(
            (
                (
                    (pl.col("lagged_net_assets") * (1.0 + pl.col("r1")) + pl.col("f1"))
                    * (1.0 + pl.col("r2"))
                    + pl.col("f2")
                )
                * (1.0 + pl.col("r3"))
                + pl.col("f3")
            ).alias("tna_hat_nf"),
            (
                (
                    (pl.col("lagged_net_assets") * (1.0 + pl.col("r1")) + pl.col("sr1"))
                    * (1.0 + pl.col("r2"))
                    + pl.col("sr2")
                )
                * (1.0 + pl.col("r3"))
                + pl.col("sr3")
            ).alias("tna_hat_sr"),
        )
        .with_columns(
            ((pl.col("ending_net_assets") - pl.col("tna_hat_nf")).abs() / pl.col("lagged_net_assets") * 100.0)
            .alias("flow_tna_reconcil_err_pct"),
            ((pl.col("ending_net_assets") - pl.col("tna_hat_sr")).abs() / pl.col("lagged_net_assets") * 100.0)
            .alias("flow_tna_reconcil_err_sr_pct"),
        )
        .select("fund_uid", "quarter", "tna_hat_nf", "flow_tna_reconcil_err_pct", "flow_tna_reconcil_err_sr_pct")
    )

    return panel.join(reconcil, on=["fund_uid", "quarter"], how="left")


def _build_vintage_fund_quarter_panel(
    filings_enriched: pl.DataFrame,
    ncen_all: pl.DataFrame,
    flows_q: pl.DataFrame,
    series_returns_q: pl.DataFrame,
    ending_filings: pl.DataFrame,
    monthly_reconcil: pl.DataFrame,
    quarters: list[dict[str, Any]],
    cutoff_field: str,
    ncen_cutoff_field: str,
    vintage_name: str,
    min_us_equity_share: float = 0.80,
) -> pl.DataFrame:
    """Build the eligible passive U.S. equity fund-quarter panel for a specific PIT vintage."""
    lagged = pair_lagged_holdings(
        filings_enriched,
        quarters=quarters,
        max_staleness_days=95,
        cutoff_field=cutoff_field,
    )

    # Combine with cross-quarter point-in-time N-CEN eligibility per quarter
    elig_parts: list[pl.DataFrame] = []
    for spec in quarters:
        q_label = spec["quarter"]
        ncen_cutoff = spec[ncen_cutoff_field]
        ncen_q = rank_ncen_as_of(ncen_all, as_of_date=ncen_cutoff)
        lag_q = lagged.filter(pl.col("quarter") == q_label).with_columns(
            pl.col("lagged_us_equity_share").alias("us_equity_share")
        )
        if lag_q.is_empty():
            continue
        # Left join N-CEN onto lagged holdings (so we only classify funds with lagged N-PORT filings)
        joined_q = classify_eligibility(
            ncen_q.select(
                "fund_uid",
                pl.col("accession_number").alias("ncen_accession_number"),
                pl.col("filing_date").alias("ncen_filing_date"),
                pl.col("report_ending_period").alias("ncen_report_ending_period"),
                "fund_name",
                "investment_company_type",
                "fund_structure",
                "is_index",
                "is_etf",
                "is_multi_inverse_index",
                "is_money_market",
                "is_fund_of_fund",
                "n_share_classes",
                "is_hybrid_etf_share_class",
                "tickers",
                "is_ncen_passive_candidate",
            ),
            lag_q,
            min_us_equity_share=min_us_equity_share,
        ).filter(pl.col("is_eligible_passive_us_equity"))
        if not joined_q.is_empty():
            elig_parts.append(joined_q)

    if not elig_parts:
        raise RuntimeError(f"No eligible passive U.S. equity fund-quarters found for vintage {vintage_name}")

    panel = (
        pl.concat(elig_parts, how="vertical")
        .drop("us_equity_share")  # keep lagged_us_equity_share as canonical continuous column
        .join(flows_q, on=["fund_uid", "quarter"], how="left")
        .join(series_returns_q, on=["fund_uid", "quarter"], how="left")
        .join(ending_filings, on=["fund_uid", "quarter"], how="left")
        .with_columns(
            pl.lit(vintage_name, dtype=pl.String).alias("vintage"),
            pl.when(pl.col("lagged_net_assets") > 0.0)
            .then(
                (pl.col("lagged_total_holdings_value_usd") + pl.col("lagged_cash_not_reported").fill_null(0.0))
                / pl.col("lagged_net_assets")
            )
            .otherwise(None)
            .alias("holdings_to_nav_ratio"),
            pl.when(pl.col("lagged_total_assets") > 0.0)
            .then(
                (pl.col("lagged_total_holdings_value_usd") + pl.col("lagged_cash_not_reported").fill_null(0.0))
                / pl.col("lagged_total_assets")
            )
            .otherwise(None)
            .alias("holdings_to_total_assets_ratio"),
        )
    )

    panel = _attach_tna_reconciliation(panel, monthly_reconcil)

    # Strict uniqueness invariant on (fund_uid, quarter)
    n_unique = panel.select(pl.struct(["fund_uid", "quarter"]).n_unique()).item()
    assert n_unique == panel.height, (
        f"Duplicate (fund_uid, quarter) keys in {vintage_name} panel: {panel.height} rows vs {n_unique} unique"
    )
    return panel.sort(["quarter", "fund_uid"])


def _load_and_resolve_eligible_holdings(
    needed_accessions_fp: set[str],
    panel_realtime: pl.DataFrame,
    quarters: list[dict[str, Any]],
    filings_ctx: pl.DataFrame,
    nport_dir: Path = ZIPLIME_NPORT_DIR,
    secmaster_dir: Path = ZIPLIME_SECMASTER_DIR,
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """Load holdings for eligible lagged accessions, clean, and resolve under both modes:

    1. ``full_resolved`` (90-day vintage): ±200d date-bounded bridge + date-gated Tier 5 LEI.
    2. ``causal_resolved`` (quarter-start holdings vintage): strictly causal per-quarter
       resolution using ONLY ``observations <= q_start``, ``cusip_map(first_seen <= q_start)``,
       and per-quarter ``panel_realtime`` LEI uniqueness (``filed_date <= q_start``), isolated
       from ``panel_first_pub`` and invariant to appending any post-``q_start`` data.
    """
    needed_accessions_rt = set(
        panel_realtime["lagged_accession_number"].drop_nulls().to_list()
    )
    all_needed = needed_accessions_fp | needed_accessions_rt
    acc_filter = pl.DataFrame({"accession_number": sorted(all_needed)})
    holdings_root = nport_dir / "data" / "holdings"
    quarter_dirs = sorted(p for p in holdings_root.glob("kind=*") if p.is_dir())

    keep_cols = [
        "holding_id",
        "accession_number",
        "series_id",
        "report_date",
        "issuer_name",
        "issuer_title",
        "issuer_lei",
        "cusip",
        "isin",
        "ticker",
        "other_identifier",
        "issuer_cik",
        "issuer_cik_confidence",
        "balance",
        "unit",
        "currency",
        "value_usd",
        "percent_of_net_assets",
        "payoff_profile",
        "asset_category",
        "issuer_category",
        "investment_country",
    ]

    parts: list[pl.DataFrame] = []
    for qdir in quarter_dirs:
        pfiles = sorted(qdir.glob("*.parquet"))
        if not pfiles:
            continue
        part = (
            pl.scan_parquet(pfiles)
            .select(keep_cols)
            .join(acc_filter.lazy(), on="accession_number", how="semi")
            .collect()
        )
        if not part.is_empty():
            parts.append(part)

    raw_eligible = pl.concat(parts, how="vertical")
    cleaned = clean_holdings(raw_eligible, filings_ctx)

    # 1. 90-day vintage (first_published) resolution
    bridge = build_dated_bridge(secmaster_dir=secmaster_dir)

    us_ec_mask = (
        (pl.col("asset_category") == "EC") & (pl.col("investment_country") == "US")
    ).fill_null(False)
    fp_cleaned = cleaned.filter(
        pl.col("accession_number").is_in(sorted(needed_accessions_fp))
    )
    us_ec_fp = fp_cleaned.filter(us_ec_mask)
    non_us_ec_fp = fp_cleaned.filter(~us_ec_mask).with_columns(
        pl.lit(None, dtype=pl.String).alias("issuer_cik"),
        pl.lit(None, dtype=pl.String).alias("issuer_link_tier"),
    )

    p1 = resolve_holdings_issuers(
        us_ec_fp,
        bridge=bridge,
        lei_fallback=None,
        strict_causal_evidence=False,
    )
    lei_map = build_lei_fallback_map(p1)
    unres_mask = pl.col("issuer_cik").is_null()
    still_unres = p1.filter(unres_mask).drop(["issuer_cik", "issuer_link_tier"])
    already_res = p1.filter(~unres_mask)
    if not still_unres.is_empty() and not lei_map.is_empty():
        p2 = resolve_holdings_issuers(
            still_unres,
            bridge=bridge,
            lei_fallback=lei_map,
            strict_causal_evidence=False,
        )
        us_ec_res = pl.concat([already_res, p2], how="vertical")
    else:
        us_ec_res = p1
    assert us_ec_res.height == us_ec_fp.height, "Row count mismatch after LEI fallback pass"
    full_resolved = pl.concat([us_ec_res, non_us_ec_fp], how="vertical")
    assert full_resolved.height == fp_cleaned.height, "Row count mismatch in full resolved holdings"

    # 2. Strictly causal per-quarter resolution for realtime_pre_quarter
    rt_cleaned = cleaned.filter(
        pl.col("accession_number").is_in(sorted(needed_accessions_rt))
    )
    rt_quarter_accs = (
        panel_realtime.select(
            "quarter",
            pl.col("lagged_accession_number").alias("accession_number"),
        )
        .drop_nulls()
        .unique()
    )
    obs_df = load_secmaster_observations(secmaster_dir=secmaster_dir)
    cm_df = pl.read_parquet(secmaster_dir / "data" / "cusip_map" / "*.parquet")
    causal_resolved = resolve_holdings_issuers_by_quarter(
        holdings=rt_cleaned,
        quarter_accessions=rt_quarter_accs,
        quarters=quarters,
        observations=obs_df,
        cusip_map=cm_df,
        secmaster_dir=secmaster_dir,
    )

    return full_resolved, causal_resolved, lei_map


def _compute_accession_resolution_stats(resolved_holdings: pl.DataFrame) -> pl.DataFrame:
    """Compute value-weighted U.S. EC issuer resolution rate per accession (or quarter+accession)."""
    us_ec = resolved_holdings.filter(
        (pl.col("asset_category") == "EC") & (pl.col("investment_country") == "US")
    )
    has_quarter = "quarter" in resolved_holdings.columns
    grp_cols = ["quarter", "accession_number"] if has_quarter else ["accession_number"]
    sel_cols: list[Any] = []
    if has_quarter:
        sel_cols.append("quarter")
    sel_cols.extend(
        [
            pl.col("accession_number").alias("lagged_accession_number"),
            "n_us_ec_rows",
            "n_us_ec_resolved",
            "issuer_resolution_vw_pct",
        ]
    )
    return (
        us_ec.group_by(grp_cols)
        .agg(
            pl.len().cast(pl.Int32).alias("n_us_ec_rows"),
            pl.col("issuer_cik").is_not_null().sum().cast(pl.Int32).alias("n_us_ec_resolved"),
            pl.col("value_usd").sum().alias("us_ec_total_val"),
            pl.when(pl.col("issuer_cik").is_not_null())
            .then(pl.col("value_usd"))
            .otherwise(0.0)
            .sum()
            .alias("us_ec_resolved_val"),
        )
        .with_columns(
            pl.when(pl.col("us_ec_total_val") > 0.0)
            .then(pl.col("us_ec_resolved_val") / pl.col("us_ec_total_val") * 100.0)
            .otherwise(None)
            .alias("issuer_resolution_vw_pct")
        )
        .select(sel_cols)
    )


def run_full_pipeline(
    nport_dir: Path = ZIPLIME_NPORT_DIR,
    ncen_dir: Path = SEC_NCEN_DIR,
    secmaster_dir: Path = ZIPLIME_SECMASTER_DIR,
    interim_dir: Path = INTERIM_DIR,
    panel_dir: Path = PANEL_DIR,
    start_quarter: tuple[int, int] = (2020, 1),
    end_quarter: tuple[int, int] = (2025, 4),
) -> dict[str, Any]:
    """Run the full end-to-end panel pipeline and write Parquet outputs."""
    interim_dir.mkdir(parents=True, exist_ok=True)
    panel_dir.mkdir(parents=True, exist_ok=True)

    quarters = generate_quarters(start_quarter, end_quarter)
    print(f"[Pipeline] Building panel for {len(quarters)} quarters ({quarters[0]['quarter']}..{quarters[-1]['quarter']})", flush=True)

    # 1. Load and clean N-PORT base tables (filings, flows, returns)
    print("[Pipeline] Step 1: Loading & cleaning N-PORT filings, flows, returns...", flush=True)
    raw_filings = pl.read_parquet(nport_dir / "data" / "filings" / "**" / "*.parquet")
    cleaned_filings = clean_filings(raw_filings)
    filings_ctx = build_filings_context(cleaned_filings)

    raw_flows = pl.read_parquet(nport_dir / "data" / "flows" / "**" / "*.parquet")
    cleaned_flows = clean_flows(raw_flows, filings_ctx)

    raw_returns = pl.read_parquet(nport_dir / "data" / "returns" / "**" / "*.parquet")
    cleaned_returns = clean_returns(raw_returns, filings_ctx)

    # 2. Stream holdings quarter-by-quarter to compute US equity share per filing
    print("[Pipeline] Step 2: Streaming 26 quarters of holdings for US equity share...", flush=True)
    eq_shares = _compute_all_filing_equity_shares(cleaned_filings, nport_dir=nport_dir)
    eq_shares.write_parquet(interim_dir / "filing_equity_shares.parquet")

    filings_enriched = cleaned_filings.join(
        eq_shares.select(
            "accession_number",
            "us_equity_value_usd",
            "total_holdings_value_usd",
            "n_holdings",
            "n_us_ec_holdings",
            "us_equity_share",
        ),
        on="accession_number",
        how="left",
    )

    # 3. Parse all 31 SEC N-CEN ZIP archives
    ncen_zips = sorted(ncen_dir.glob("*_ncen.zip"))
    print(f"[Pipeline] Step 3: Parsing {len(ncen_zips)} SEC N-CEN ZIP archives...", flush=True)
    ncen_all = load_all_ncen(ncen_dir, zip_paths=ncen_zips)
    ncen_all.write_parquet(interim_dir / "ncen_all.parquet")
    print(f"  Loaded {ncen_all.height:,} N-CEN fund-filing rows across {len(ncen_zips)} archives", flush=True)

    # 4. Strict as-of quarterly flows, class returns, and ending NAVs
    print("[Pipeline] Step 4: Computing strict as-of quarterly flows & separate class returns...", flush=True)
    flows_q, class_returns_q, monthly_reconcil = _compute_as_of_quarterly_flows_and_returns(
        cleaned_flows, cleaned_returns, quarters
    )
    series_returns_q = aggregate_series_quarter_returns(class_returns_q)
    ending_filings = _compute_ending_filings_as_of(filings_enriched, quarters)

    # 5. Build BOTH vintage fund-quarter panels (first_published & realtime)
    print("[Pipeline] Step 5: Building first_published (q_end+90d) and realtime (q_start) fund-quarter panels...", flush=True)
    panel_first_pub = _build_vintage_fund_quarter_panel(
        filings_enriched=filings_enriched,
        ncen_all=ncen_all,
        flows_q=flows_q,
        series_returns_q=series_returns_q,
        ending_filings=ending_filings,
        monthly_reconcil=monthly_reconcil,
        quarters=quarters,
        cutoff_field="cutoff_first_pub",
        ncen_cutoff_field="cutoff_first_pub",
        vintage_name="first_published",
    )
    panel_realtime = _build_vintage_fund_quarter_panel(
        filings_enriched=filings_enriched,
        ncen_all=ncen_all,
        flows_q=flows_q,
        series_returns_q=series_returns_q,
        ending_filings=ending_filings,
        monthly_reconcil=monthly_reconcil,
        quarters=quarters,
        cutoff_field="cutoff_realtime",
        ncen_cutoff_field="cutoff_realtime",
        vintage_name="realtime_pre_quarter",
    )
    print(
        f"  first_published: {panel_first_pub.height:,} fund-quarters; "
        f"realtime: {panel_realtime.height:,} fund-quarters",
        flush=True,
    )

    # 6. Load & resolve eligible holdings via 5-tier dated bridge (90-day) & strictly causal per-quarter bridge (realtime)
    needed_accs_fp = set(panel_first_pub["lagged_accession_number"].drop_nulls().to_list())
    needed_accs_rt = set(panel_realtime["lagged_accession_number"].drop_nulls().to_list())
    print(
        f"[Pipeline] Step 6: Resolving dated issuers for {len(needed_accs_fp | needed_accs_rt):,} "
        f"eligible lagged accessions (FP={len(needed_accs_fp):,}, RT={len(needed_accs_rt):,})...",
        flush=True,
    )
    resolved_holdings, causal_resolved_holdings, lei_map = _load_and_resolve_eligible_holdings(
        needed_accessions_fp=needed_accs_fp,
        panel_realtime=panel_realtime,
        quarters=quarters,
        filings_ctx=filings_ctx,
        nport_dir=nport_dir,
        secmaster_dir=secmaster_dir,
    )
    lei_map.write_parquet(interim_dir / "lei_fallback_map.parquet")
    resolved_holdings.write_parquet(interim_dir / "eligible_holdings_resolved.parquet")
    causal_resolved_holdings.write_parquet(interim_dir / "eligible_holdings_resolved_causal.parquet")
    print(
        f"  Resolved {resolved_holdings.height:,} 90-day holding rows & "
        f"{causal_resolved_holdings.height:,} strictly causal quarter-start holding rows "
        f"(90-day LEI fallback map: {lei_map.height:,} unambiguous LEIs)",
        flush=True,
    )

    # Attach per-accession value-weighted issuer resolution rate to both fund-quarter panels
    res_stats = _compute_accession_resolution_stats(resolved_holdings)
    res_stats_causal = _compute_accession_resolution_stats(causal_resolved_holdings)
    panel_first_pub = panel_first_pub.join(res_stats, on="lagged_accession_number", how="left")
    panel_realtime = panel_realtime.join(
        res_stats_causal, on=["quarter", "lagged_accession_number"], how="left"
    )

    # Filter class_returns_q to eligible passive fund-quarters (first_published)
    eligible_keys = panel_first_pub.select("fund_uid", "quarter")
    eligible_class_returns = class_returns_q.join(eligible_keys, on=["fund_uid", "quarter"], how="semi")
    assert (
        eligible_class_returns.select(pl.struct(["fund_uid", "class_uid", "quarter"]).n_unique()).item()
        == eligible_class_returns.height
    ), "Duplicate (fund_uid, class_uid, quarter) in eligible_class_returns"

    # 7. Compute stock-level passive flow exposure for BOTH vintages
    print("[Pipeline] Step 7: Computing stock-level passive flow exposure tables...", flush=True)
    stock_exp_first_pub = compute_stock_passive_exposure(panel_first_pub, resolved_holdings)
    stock_exp_realtime = compute_stock_passive_exposure(panel_realtime, causal_resolved_holdings)

    assert (
        stock_exp_first_pub.select(pl.struct(["issuer_cik", "quarter"]).n_unique()).item()
        == stock_exp_first_pub.height
    ), "Duplicate (issuer_cik, quarter) in stock_passive_exposure"
    assert (
        stock_exp_realtime.select(pl.struct(["issuer_cik", "quarter"]).n_unique()).item()
        == stock_exp_realtime.height
    ), "Duplicate (issuer_cik, quarter) in stock_passive_exposure_realtime"

    # 8. Write final panel outputs
    panel_first_pub.write_parquet(panel_dir / "fund_quarter_panel.parquet")
    panel_realtime.write_parquet(panel_dir / "fund_quarter_panel_realtime.parquet")
    eligible_class_returns.write_parquet(panel_dir / "class_quarter_returns.parquet")
    stock_exp_first_pub.write_parquet(panel_dir / "stock_passive_exposure.parquet")
    stock_exp_realtime.write_parquet(panel_dir / "stock_passive_exposure_realtime.parquet")

    # Write SHA-256 checksums for all 5 released panel Parquets
    import hashlib

    panel_files = [
        "fund_quarter_panel.parquet",
        "fund_quarter_panel_realtime.parquet",
        "class_quarter_returns.parquet",
        "stock_passive_exposure.parquet",
        "stock_passive_exposure_realtime.parquet",
    ]
    sha_lines: list[str] = []
    for fname in panel_files:
        p = panel_dir / fname
        h = hashlib.sha256()
        with p.open("rb") as fh:
            for chunk in iter(lambda: fh.read(1024 * 1024), b""):
                h.update(chunk)
        sha_lines.append(f"{h.hexdigest()}  {fname}")
    (panel_dir / "SHA256SUMS.txt").write_text("\n".join(sha_lines) + "\n", encoding="utf-8")

    summary = {
        "n_ncen_archives": len(ncen_zips),
        "n_ncen_rows": ncen_all.height,
        "n_quarters": len(quarters),
        "fund_quarter_panel_rows": panel_first_pub.height,
        "fund_quarter_panel_realtime_rows": panel_realtime.height,
        "class_quarter_returns_rows": eligible_class_returns.height,
        "stock_passive_exposure_rows": stock_exp_first_pub.height,
        "stock_passive_exposure_realtime_rows": stock_exp_realtime.height,
        "eligible_holdings_rows": resolved_holdings.height,
        "lei_fallback_map_rows": lei_map.height,
    }
    (panel_dir / "build_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print("[Pipeline] COMPLETE:", json.dumps(summary, indent=2), flush=True)
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build nport-panel quarterly research panel")
    parser.add_argument("--start", default="2020Q1", help="Start quarter YYYYQN (default 2020Q1)")
    parser.add_argument("--end", default="2025Q4", help="End quarter YYYYQN (default 2025Q4)")
    args = parser.parse_args(argv)

    def _parse_q(s: str) -> tuple[int, int]:
        s = s.upper().strip()
        return int(s[:4]), int(s[5])

    run_full_pipeline(start_quarter=_parse_q(args.start), end_quarter=_parse_q(args.end))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
