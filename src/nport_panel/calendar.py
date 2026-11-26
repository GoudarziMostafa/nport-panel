"""Calendar-quarter alignment and stock-level passive flow exposure for nport-panel.

Provides clean-room Polars transformations to:
1. Define exact calendar-quarter specs (handling leap years) and generate quarter sequences.
2. Roll up deduplicated monthly series flows to exact 3-month calendar quarters without
   fabricating 0.0 from all-NULL quarters.
3. Compound deduplicated monthly share-class returns to calendar quarters while keeping
   share classes strictly separate, plus series-level summary statistics.
4. Pair each fund-quarter with its most recent pre-quarter N-PORT filing subject to a
   staleness window and optional strict point-in-time ``filed_date <= cutoff`` filter,
   retaining ``holdings_staleness_days`` and ``is_calendar_fye`` for staggered-FYE analysis.
5. Compute stock-level passive holdings and flow-induced demand exposure per
   ``(issuer_cik, quarter)``, collapsing dual share classes cleanly and handling
   zero-valued holdings without NaN/Inf.
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any

import polars as pl

_OPTIONAL_FILING_COLS: tuple[tuple[str, str], ...] = (
    ("total_assets", "lagged_total_assets"),
    ("cash_not_reported", "lagged_cash_not_reported"),
    ("us_equity_share", "lagged_us_equity_share"),
    ("us_equity_value_usd", "lagged_us_equity_value_usd"),
    ("total_holdings_value_usd", "lagged_total_holdings_value_usd"),
)


def _month_end(year: int, month: int) -> date:
    """Return the exact last calendar day of (year, month), handling leap years."""
    if month == 12:
        return date(year, 12, 31)
    return date(year, month + 1, 1) - timedelta(days=1)


def _null_safe_sum(col: str, alias: str) -> pl.Expr:
    """Sum a float column, returning NULL (not 0.0) when every value in the group is NULL."""
    c = pl.col(col).cast(pl.Float64)
    return (
        pl.when(c.is_not_null().any())
        .then(c.sum())
        .otherwise(pl.lit(None, dtype=pl.Float64))
        .alias(alias)
    )


def _build_month_to_quarter_map(quarters: list[dict[str, Any]]) -> pl.DataFrame:
    """Build a lookup table mapping exact calendar month-end dates to quarter labels."""
    month_ends: list[date] = []
    q_labels: list[str] = []
    for spec in quarters:
        q_label = spec["quarter"]
        for m_end in spec["month_ends"]:
            month_ends.append(m_end)
            q_labels.append(q_label)
    return pl.DataFrame(
        {
            "month_end": pl.Series("month_end", month_ends, dtype=pl.Date),
            "quarter": pl.Series("quarter", q_labels, dtype=pl.String),
        }
    )


def quarter_spec(year: int, quarter: int) -> dict[str, Any]:
    """Return exact calendar bounds, month-ends, and vintage cutoffs for ``(year, quarter)``."""
    if quarter not in (1, 2, 3, 4):
        raise ValueError(f"quarter must be in 1..4, got {quarter!r}")

    start_month = (quarter - 1) * 3 + 1
    q_start = date(year, start_month, 1)
    month_ends = [_month_end(year, start_month + offset) for offset in range(3)]
    q_end = month_ends[-1]

    return {
        "quarter": f"{year}Q{quarter}",
        "year": year,
        "q_num": quarter,
        "q_start": q_start,
        "q_end": q_end,
        "month_ends": month_ends,
        "cutoff_realtime": q_start,
        "cutoff_first_pub": q_end + timedelta(days=90),
    }


def generate_quarters(
    start: tuple[int, int] = (2020, 1),
    end: tuple[int, int] = (2025, 4),
) -> list[dict[str, Any]]:
    """Generate ordered ``quarter_spec`` dicts inclusive of both endpoints."""
    start_year, start_q = start
    end_year, end_q = end
    if start_q not in (1, 2, 3, 4):
        raise ValueError(f"start quarter must be in 1..4, got {start_q!r}")
    if end_q not in (1, 2, 3, 4):
        raise ValueError(f"end quarter must be in 1..4, got {end_q!r}")
    if (start_year, start_q) > (end_year, end_q):
        raise ValueError(f"start {start} must be <= end {end}")

    specs: list[dict[str, Any]] = []
    y, q = start_year, start_q
    while (y, q) <= (end_year, end_q):
        specs.append(quarter_spec(y, q))
        q += 1
        if q > 4:
            q = 1
            y += 1
    return specs


def rollup_quarterly_flows(
    dedup_flows: pl.DataFrame,
    quarters: list[dict[str, Any]],
) -> pl.DataFrame:
    """Roll up deduplicated monthly series flows to exact 3-month calendar quarters.

    Expects ``fund_uid``, ``month_end``, ``sales``, ``reinvestment``, ``redemption``,
    ``net_flow``, and optional ``sales_minus_redemption``. Guarantees zero duplicate
    ``(fund_uid, quarter)`` rows and returns NULL (never fabricated 0.0) when all
    months in a quarter are NULL.
    """
    empty_schema = {
        "fund_uid": pl.String,
        "quarter": pl.String,
        "sales_q": pl.Float64,
        "reinvestment_q": pl.Float64,
        "redemption_q": pl.Float64,
        "net_flow_q": pl.Float64,
        "sales_minus_redemption_q": pl.Float64,
        "n_flow_months": pl.Int32,
        "has_full_3m_flows": pl.Boolean,
        "flow_max_filed_date": pl.Date,
    }
    if dedup_flows.is_empty() or not quarters:
        return pl.DataFrame(schema=empty_schema)

    month_map = _build_month_to_quarter_map(quarters)
    df = dedup_flows.with_columns(pl.col("month_end").cast(pl.Date))

    if "sales_minus_redemption" not in df.columns:
        sales_c = pl.col("sales").cast(pl.Float64)
        red_c = pl.col("redemption").cast(pl.Float64)
        df = df.with_columns(
            pl.when(sales_c.is_not_null() | red_c.is_not_null())
            .then(sales_c.fill_null(0.0) - red_c.fill_null(0.0))
            .otherwise(pl.lit(None, dtype=pl.Float64))
            .alias("sales_minus_redemption")
        )

    has_filed_date = "filed_date" in df.columns
    if has_filed_date:
        df = df.with_columns(pl.col("filed_date").cast(pl.Date))

    joined = df.join(month_map, on="month_end", how="inner")
    if joined.is_empty():
        return pl.DataFrame(schema=empty_schema)

    flow_max_filed_expr = (
        pl.col("filed_date")
        .filter(pl.col("net_flow").is_not_null())
        .max()
        .cast(pl.Date)
        .alias("flow_max_filed_date")
        if has_filed_date
        else pl.lit(None, dtype=pl.Date).alias("flow_max_filed_date")
    )

    out = (
        joined.group_by(["fund_uid", "quarter"])
        .agg(
            _null_safe_sum("sales", "sales_q"),
            _null_safe_sum("reinvestment", "reinvestment_q"),
            _null_safe_sum("redemption", "redemption_q"),
            _null_safe_sum("net_flow", "net_flow_q"),
            _null_safe_sum("sales_minus_redemption", "sales_minus_redemption_q"),
            pl.col("month_end")
            .filter(pl.col("net_flow").is_not_null())
            .n_unique()
            .cast(pl.Int32)
            .alias("n_flow_months"),
            flow_max_filed_expr,
        )
        .with_columns((pl.col("n_flow_months") == 3).alias("has_full_3m_flows"))
        .select(list(empty_schema.keys()))
        .sort(["fund_uid", "quarter"])
    )
    return out


def compound_quarterly_class_returns(
    dedup_returns: pl.DataFrame,
    quarters: list[dict[str, Any]],
    class_col: str = "class_uid",
) -> pl.DataFrame:
    """Compound monthly share-class returns to calendar quarters, keeping classes separate.

    Compounds ``(prod(1.0 + total_return_pct / 100.0) - 1.0) * 100.0`` per
    ``(fund_uid, class_col, quarter)`` and returns NULL when all months are NULL.
    """
    empty_schema = {
        "fund_uid": pl.String,
        class_col: pl.String,
        "quarter": pl.String,
        "quarterly_return_pct": pl.Float64,
        "n_return_months": pl.Int32,
        "has_full_3m_returns": pl.Boolean,
    }
    if dedup_returns.is_empty() or not quarters:
        return pl.DataFrame(schema=empty_schema)

    month_map = _build_month_to_quarter_map(quarters)
    joined = (
        dedup_returns.with_columns(
            pl.col("month_end").cast(pl.Date),
            pl.col("total_return_pct").cast(pl.Float64),
        )
        .join(month_map, on="month_end", how="inner")
    )
    if joined.is_empty():
        return pl.DataFrame(schema=empty_schema)

    ret = pl.col("total_return_pct")
    out = (
        joined.group_by(["fund_uid", class_col, "quarter"])
        .agg(
            pl.when(ret.is_not_null().any())
            .then(((1.0 + ret.drop_nulls() / 100.0).product() - 1.0) * 100.0)
            .otherwise(pl.lit(None, dtype=pl.Float64))
            .alias("quarterly_return_pct"),
            pl.col("month_end")
            .filter(ret.is_not_null())
            .n_unique()
            .cast(pl.Int32)
            .alias("n_return_months"),
        )
        .with_columns((pl.col("n_return_months") == 3).alias("has_full_3m_returns"))
        .sort(["fund_uid", class_col, "quarter"])
    )
    return out


def aggregate_series_quarter_returns(class_returns_q: pl.DataFrame) -> pl.DataFrame:
    """Aggregate quarterly share-class returns to series-level summary per ``(fund_uid, quarter)``.

    Uses full 3-month classes (``has_full_3m_returns == True`` with non-null return) when
    available for ``median_return_pct``, ``min_return_pct``, ``max_return_pct``, and
    ``max_class_spread_bps``; otherwise falls back to all classes in the group.
    """
    empty_schema = {
        "fund_uid": pl.String,
        "quarter": pl.String,
        "n_classes": pl.Int32,
        "median_return_pct": pl.Float64,
        "min_return_pct": pl.Float64,
        "max_return_pct": pl.Float64,
        "max_class_spread_bps": pl.Float64,
    }
    if class_returns_q.is_empty():
        return pl.DataFrame(schema=empty_schema)

    df = class_returns_q.with_columns(pl.col("quarterly_return_pct").cast(pl.Float64))
    has_full_col = "has_full_3m_returns" in df.columns

    ret = pl.col("quarterly_return_pct")
    if has_full_col:
        full_mask = pl.col("has_full_3m_returns").fill_null(False) & ret.is_not_null()
        has_any_full = full_mask.any()
        ret_full = ret.filter(full_mask)
        median_expr = pl.when(has_any_full).then(ret_full.median()).otherwise(ret.median())
        min_expr = pl.when(has_any_full).then(ret_full.min()).otherwise(ret.min())
        max_expr = pl.when(has_any_full).then(ret_full.max()).otherwise(ret.max())
    else:
        median_expr = ret.median()
        min_expr = ret.min()
        max_expr = ret.max()

    if "class_uid" in df.columns:
        n_classes_expr = pl.col("class_uid").n_unique().cast(pl.Int32)
    else:
        n_classes_expr = pl.len().cast(pl.Int32)

    out = (
        df.group_by(["fund_uid", "quarter"])
        .agg(
            n_classes_expr.alias("n_classes"),
            median_expr.cast(pl.Float64).alias("median_return_pct"),
            min_expr.cast(pl.Float64).alias("min_return_pct"),
            max_expr.cast(pl.Float64).alias("max_return_pct"),
        )
        .with_columns(
            ((pl.col("max_return_pct") - pl.col("min_return_pct")) * 100.0)
            .cast(pl.Float64)
            .alias("max_class_spread_bps")
        )
        .sort(["fund_uid", "quarter"])
    )
    return out


def pair_lagged_holdings(
    dedup_filings: pl.DataFrame,
    quarters: list[dict[str, Any]],
    max_staleness_days: int = 95,
    cutoff_field: str | None = None,
) -> pl.DataFrame:
    """Pair each fund-quarter with its latest pre-quarter N-PORT filing.

    For each quarter ``q`` starting on ``q_start``:
    - If ``cutoff_field`` is provided (e.g., ``"cutoff_realtime"`` or ``"cutoff_first_pub"``),
      filters ``filed_date <= q[cutoff_field]`` BEFORE ranking/selecting.
    - Retains filings with ``report_date < q_start`` and
      ``(q_start - report_date) <= max_staleness_days``.
    - Breaks ties deterministically by
      ``(report_date DESC, filed_date DESC, is_amendment DESC, accession_number DESC)``.
    """
    present_optional = [
        (src, dst) for src, dst in _OPTIONAL_FILING_COLS if src in dedup_filings.columns
    ]

    def _empty_result() -> pl.DataFrame:
        schema: dict[str, pl.DataType] = {
            "fund_uid": pl.String,
            "quarter": pl.String,
            "lagged_accession_number": pl.String,
            "lagged_report_date": pl.Date,
            "lagged_filed_date": pl.Date,
            "lagged_net_assets": pl.Float64,
            "holdings_staleness_days": pl.Int32,
            "is_calendar_fye": pl.Boolean,
        }
        for src, dst in present_optional:
            schema[dst] = dedup_filings.schema[src]
        return pl.DataFrame(schema=schema)

    if dedup_filings.is_empty() or not quarters:
        return _empty_result()

    filings = dedup_filings.with_columns(
        pl.col("report_date").cast(pl.Date),
        pl.col("filed_date").cast(pl.Date),
        pl.col("is_amendment").cast(pl.Boolean),
        pl.col("net_assets").cast(pl.Float64),
    ).filter(pl.col("fund_uid").is_not_null())

    frames: list[pl.DataFrame] = []
    for spec in quarters:
        q_label: str = spec["quarter"]
        q_start: date = spec["q_start"]
        window_start = q_start - timedelta(days=max_staleness_days)

        cond = (pl.col("report_date") < q_start) & (pl.col("report_date") >= window_start)
        if cutoff_field is not None:
            if cutoff_field not in spec:
                raise KeyError(f"cutoff_field {cutoff_field!r} not found in quarter spec {q_label}")
            cutoff_date: date = spec[cutoff_field]
            cond = cond & (pl.col("filed_date") <= cutoff_date)

        eligible = filings.filter(cond)
        if eligible.is_empty():
            continue

        selected = (
            eligible.sort(
                by=["fund_uid", "report_date", "filed_date", "is_amendment", "accession_number"],
                descending=[False, True, True, True, True],
                nulls_last=True,
            )
            .unique(subset=["fund_uid"], keep="first", maintain_order=True)
            .with_columns(
                pl.lit(q_label, dtype=pl.String).alias("quarter"),
                (pl.lit(q_start, dtype=pl.Date) - pl.col("report_date"))
                .dt.total_days()
                .cast(pl.Int32)
                .alias("holdings_staleness_days"),
            )
            .with_columns((pl.col("holdings_staleness_days") <= 5).alias("is_calendar_fye"))
        )

        select_exprs: list[pl.Expr] = [
            pl.col("fund_uid"),
            pl.col("quarter"),
            pl.col("accession_number").alias("lagged_accession_number"),
            pl.col("report_date").alias("lagged_report_date"),
            pl.col("filed_date").alias("lagged_filed_date"),
            pl.col("net_assets").alias("lagged_net_assets"),
            pl.col("holdings_staleness_days"),
            pl.col("is_calendar_fye"),
        ]
        for src, dst in present_optional:
            select_exprs.append(pl.col(src).alias(dst))

        frames.append(selected.select(select_exprs))

    if not frames:
        return _empty_result()

    return pl.concat(frames, how="vertical").sort(["fund_uid", "quarter"])


def compute_stock_passive_exposure(
    fund_quarter_panel: pl.DataFrame,
    lagged_holdings_resolved: pl.DataFrame,
) -> pl.DataFrame:
    """Compute stock-level lagged passive holdings and flow exposure per ``(issuer_cik, quarter)``.

    Filters ``lagged_holdings_resolved`` to U.S. equity holdings
    (``asset_category == "EC"``, ``investment_country == "US"``, ``issuer_cik`` non-null),
    collapses dual share classes within each ``(fund_uid, quarter, issuer_cik)`` by summing
    ``value_usd``, computes safe portfolio weights ``w = value_usd / lagged_net_assets``
    (``0.0`` when ``value_usd == 0.0``; ``None`` when ``lagged_net_assets <= 0`` or NULL),
    and aggregates across all eligible passive funds per ``(issuer_cik, quarter)``.
    """
    empty_schema = {
        "issuer_cik": pl.String,
        "quarter": pl.String,
        "passive_holdings_lag_usd": pl.Float64,
        "passive_holdings_with_flows_lag_usd": pl.Float64,
        "flow_coverage_value_share": pl.Float64,
        "passive_flow_usd": pl.Float64,
        "passive_flow_sr_usd": pl.Float64,
        "passive_flow_cal_fye_usd": pl.Float64,
        "passive_holdings_cal_fye_lag_usd": pl.Float64,
        "passive_flow_to_holdings_ratio": pl.Float64,
        "passive_flow_to_matched_holdings_ratio": pl.Float64,
        "n_passive_funds": pl.Int32,
        "n_passive_funds_total_rows": pl.Int32,
        "n_passive_funds_with_flows": pl.Int32,
        "max_flow_filed_date": pl.Date,
        "mean_staleness_days": pl.Float64,
    }
    if fund_quarter_panel.is_empty() or lagged_holdings_resolved.is_empty():
        return pl.DataFrame(schema=empty_schema)

    # Filter to U.S. equities with resolved issuer_cik, retaining value_usd == 0.0 rows.
    has_quarter_col = "quarter" in lagged_holdings_resolved.columns
    us_eq_cols = [
        pl.col("accession_number").cast(pl.String),
        pl.col("issuer_cik").cast(pl.String),
        pl.col("value_usd").cast(pl.Float64),
    ]
    if has_quarter_col:
        us_eq_cols.insert(0, pl.col("quarter").cast(pl.String))

    us_eq = (
        lagged_holdings_resolved.filter(
            (pl.col("asset_category") == "EC")
            & (pl.col("investment_country") == "US")
            & pl.col("issuer_cik").is_not_null()
            & (pl.col("issuer_cik").cast(pl.String) != "")
        )
        .select(us_eq_cols)
    )
    if us_eq.is_empty():
        return pl.DataFrame(schema=empty_schema)

    has_flow_filed = "flow_max_filed_date" in fund_quarter_panel.columns
    panel_cols = [
        pl.col("fund_uid").cast(pl.String),
        pl.col("quarter").cast(pl.String),
        pl.col("lagged_accession_number").cast(pl.String),
        pl.col("lagged_net_assets").cast(pl.Float64),
        pl.col("net_flow_q").cast(pl.Float64),
        pl.col("sales_minus_redemption_q").cast(pl.Float64),
        pl.col("has_full_3m_flows").cast(pl.Boolean),
        pl.col("holdings_staleness_days").cast(pl.Int32),
        pl.col("is_calendar_fye").cast(pl.Boolean),
        (
            pl.col("flow_max_filed_date").cast(pl.Date)
            if has_flow_filed
            else pl.lit(None, dtype=pl.Date).alias("flow_max_filed_date")
        ),
    ]
    panel = fund_quarter_panel.select(panel_cols)

    # Collapse dual share classes (e.g. GOOG + GOOGL -> same issuer_cik) within each accession
    # before joining onto fund_quarter_panel, which is 1 row per (fund_uid, quarter).
    if has_quarter_col:
        collapsed_acc = us_eq.group_by(["quarter", "accession_number", "issuer_cik"]).agg(
            _null_safe_sum("value_usd", "value_usd")
        )
        joined = panel.join(
            collapsed_acc,
            left_on=["quarter", "lagged_accession_number"],
            right_on=["quarter", "accession_number"],
            how="inner",
        )
    else:
        collapsed_acc = us_eq.group_by(["accession_number", "issuer_cik"]).agg(
            _null_safe_sum("value_usd", "value_usd")
        )
        joined = panel.join(
            collapsed_acc,
            left_on="lagged_accession_number",
            right_on="accession_number",
            how="inner",
        )
    if joined.is_empty():
        return pl.DataFrame(schema=empty_schema)

    # Collapse once more by (fund_uid, quarter, issuer_cik) as a structural guarantee
    # against any accidental duplicates, then compute safe portfolio weights and flows.
    fund_stock = (
        joined.group_by(["fund_uid", "quarter", "issuer_cik"])
        .agg(
            _null_safe_sum("value_usd", "value_usd"),
            pl.col("lagged_net_assets").first(),
            pl.col("net_flow_q").first(),
            pl.col("sales_minus_redemption_q").first(),
            pl.col("has_full_3m_flows").first(),
            pl.col("holdings_staleness_days").first(),
            pl.col("is_calendar_fye").first(),
            pl.col("flow_max_filed_date").first(),
        )
        .with_columns(
            pl.when(pl.col("value_usd").is_null())
            .then(pl.lit(None, dtype=pl.Float64))
            .when(pl.col("value_usd") == 0.0)
            .then(pl.lit(0.0, dtype=pl.Float64))
            .when(pl.col("lagged_net_assets").is_null() | (pl.col("lagged_net_assets") <= 0.0))
            .then(pl.lit(None, dtype=pl.Float64))
            .otherwise(pl.col("value_usd") / pl.col("lagged_net_assets"))
            .alias("w")
        )
        .with_columns(
            pl.when(
                pl.col("has_full_3m_flows").fill_null(False)
                & pl.col("net_flow_q").is_not_null()
                & pl.col("w").is_not_null()
            )
            .then(pl.col("w") * pl.col("net_flow_q"))
            .otherwise(pl.lit(None, dtype=pl.Float64))
            .alias("flow_contrib"),
            pl.when(
                pl.col("has_full_3m_flows").fill_null(False)
                & pl.col("sales_minus_redemption_q").is_not_null()
                & pl.col("w").is_not_null()
            )
            .then(pl.col("w") * pl.col("sales_minus_redemption_q"))
            .otherwise(pl.lit(None, dtype=pl.Float64))
            .alias("flow_sr_contrib"),
        )
        .with_columns(
            pl.when(pl.col("flow_contrib").is_not_null())
            .then(pl.col("value_usd"))
            .otherwise(pl.lit(None, dtype=pl.Float64))
            .alias("holdings_with_flows"),
            pl.when(pl.col("is_calendar_fye").fill_null(False))
            .then(pl.col("flow_contrib"))
            .otherwise(pl.lit(None, dtype=pl.Float64))
            .alias("flow_cal_fye_contrib"),
            pl.when(pl.col("is_calendar_fye").fill_null(False))
            .then(pl.col("value_usd"))
            .otherwise(pl.lit(None, dtype=pl.Float64))
            .alias("holdings_cal_fye"),
        )
    )

    valid_stale = (
        pl.col("value_usd").is_not_null()
        & (pl.col("value_usd") > 0.0)
        & pl.col("holdings_staleness_days").is_not_null()
    )
    stale_num = (
        pl.when(valid_stale)
        .then(pl.col("value_usd") * pl.col("holdings_staleness_days").cast(pl.Float64))
        .otherwise(0.0)
        .sum()
    )
    stale_den = pl.when(valid_stale).then(pl.col("value_usd")).otherwise(0.0).sum()

    out = (
        fund_stock.group_by(["issuer_cik", "quarter"])
        .agg(
            _null_safe_sum("value_usd", "passive_holdings_lag_usd"),
            pl.when(pl.col("holdings_with_flows").is_not_null().any())
            .then(pl.col("holdings_with_flows").sum())
            .otherwise(pl.lit(0.0, dtype=pl.Float64))
            .alias("passive_holdings_with_flows_lag_usd"),
            _null_safe_sum("flow_contrib", "passive_flow_usd"),
            _null_safe_sum("flow_sr_contrib", "passive_flow_sr_usd"),
            _null_safe_sum("flow_cal_fye_contrib", "passive_flow_cal_fye_usd"),
            pl.when(pl.col("holdings_cal_fye").is_not_null().any())
            .then(pl.col("holdings_cal_fye").sum())
            .otherwise(pl.lit(0.0, dtype=pl.Float64))
            .alias("passive_holdings_cal_fye_lag_usd"),
            pl.col("fund_uid")
            .filter(pl.col("value_usd") > 0.0)
            .n_unique()
            .cast(pl.Int32)
            .alias("n_passive_funds"),
            pl.col("fund_uid").n_unique().cast(pl.Int32).alias("n_passive_funds_total_rows"),
            pl.col("fund_uid")
            .filter((pl.col("value_usd") > 0.0) & pl.col("flow_contrib").is_not_null())
            .n_unique()
            .cast(pl.Int32)
            .alias("n_passive_funds_with_flows"),
            pl.col("flow_max_filed_date")
            .filter((pl.col("value_usd") > 0.0) & pl.col("flow_contrib").is_not_null())
            .max()
            .cast(pl.Date)
            .alias("max_flow_filed_date"),
            pl.when(stale_den > 0.0)
            .then(stale_num / stale_den)
            .otherwise(pl.lit(None, dtype=pl.Float64))
            .alias("mean_staleness_days"),
        )
        .with_columns(
            pl.when(
                pl.col("passive_holdings_lag_usd").is_not_null()
                & (pl.col("passive_holdings_lag_usd") > 0.0)
            )
            .then(
                pl.col("passive_holdings_with_flows_lag_usd")
                / pl.col("passive_holdings_lag_usd")
            )
            .otherwise(pl.lit(None, dtype=pl.Float64))
            .alias("flow_coverage_value_share"),
            pl.when(
                pl.col("passive_holdings_lag_usd").is_not_null()
                & (pl.col("passive_holdings_lag_usd") > 0.0)
                & pl.col("passive_flow_usd").is_not_null()
            )
            .then(pl.col("passive_flow_usd") / pl.col("passive_holdings_lag_usd"))
            .otherwise(pl.lit(None, dtype=pl.Float64))
            .alias("passive_flow_to_holdings_ratio"),
            pl.when(
                pl.col("passive_holdings_with_flows_lag_usd").is_not_null()
                & (pl.col("passive_holdings_with_flows_lag_usd") > 0.0)
                & pl.col("passive_flow_usd").is_not_null()
            )
            .then(pl.col("passive_flow_usd") / pl.col("passive_holdings_with_flows_lag_usd"))
            .otherwise(pl.lit(None, dtype=pl.Float64))
            .alias("passive_flow_to_matched_holdings_ratio"),
        )
        .select(list(empty_schema.keys()))
        .sort(["issuer_cik", "quarter"])
    )
    return out
