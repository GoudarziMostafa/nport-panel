"""Base cleaning helpers for ZipLime / SEC Form N-PORT tables.

Clean-room Polars implementation supporting both ``pl.DataFrame`` and
``pl.LazyFrame`` inputs. Handles:
- SEC/ZipLime sentinel string cleanup (Trap #1) and dummy CUSIP nullification.
- Canonical ``fund_uid`` and ``class_uid`` attachment via ``fund_identity``.
- Joining filing-level context (``registrant_cik``, ``series_id``, ``fund_uid``,
  ``form_type``, ``is_amendment``, ``filed_date``) onto holdings, flows, and
  returns by ``accession_number``.
- Dropping ZipLime's static undated ``issuer_cik`` / ``issuer_cik_confidence``.
- Retaining ``value_usd == 0.0`` holdings (Trap #6).
- Recomputing ``net_flow`` as ``NULL`` when ``sales``, ``reinvestment``, and
  ``redemption`` are all ``NULL`` (Trap #2), plus ``sales_minus_redemption``.
"""

from __future__ import annotations

from typing import TypeVar

import polars as pl

from nport_panel.fund_identity import (
    make_fund_uid_expr,
    normalize_cik_expr,
    normalize_class_id_expr,
    strip_sentinel_expr,
)

FrameT = TypeVar("FrameT", pl.DataFrame, pl.LazyFrame)

FILING_SENTINEL_COLS: tuple[str, ...] = (
    "series_id",
    "series_name",
    "series_lei",
    "registrant_lei",
    "registrant_name",
)

FILINGS_CONTEXT_COLS: tuple[str, ...] = (
    "accession_number",
    "registrant_cik",
    "series_id",
    "fund_uid",
    "form_type",
    "is_amendment",
    "report_date",
    "filed_date",
    "net_assets",
    "total_assets",
    "total_liabilities",
    "cash_not_reported",
)

JOIN_CONTEXT_COLS: tuple[str, ...] = (
    "registrant_cik",
    "series_id",
    "fund_uid",
    "form_type",
    "is_amendment",
    "filed_date",
)

HOLDING_SENTINEL_COLS: tuple[str, ...] = (
    "issuer_name",
    "issuer_title",
    "issuer_lei",
    "cusip",
    "isin",
    "ticker",
    "other_identifier",
    "investment_country",
    "asset_category",
    "payoff_profile",
)

HOLDING_UPPERCASE_COLS: frozenset[str] = frozenset(
    {
        "cusip",
        "isin",
        "ticker",
        "investment_country",
        "asset_category",
    }
)

DUMMY_CUSIPS: tuple[str, ...] = ("000000000", "999999999")

STATIC_ISSUER_CIK_COLS: tuple[str, ...] = (
    "issuer_cik",
    "issuer_cik_confidence",
)


def _schema_names(frame: pl.DataFrame | pl.LazyFrame) -> list[str]:
    return frame.collect_schema().names()


def _match_frame_type(
    left: FrameT,
    right: pl.DataFrame | pl.LazyFrame,
) -> FrameT:
    if isinstance(left, pl.LazyFrame) and isinstance(right, pl.DataFrame):
        return right.lazy()  # type: ignore[return-value]
    if isinstance(left, pl.DataFrame) and isinstance(right, pl.LazyFrame):
        return right.collect()  # type: ignore[return-value]
    return right  # type: ignore[return-value]


def _inner_join_filings_context(
    frame: FrameT,
    filings_ctx: pl.DataFrame | pl.LazyFrame,
    drop_raw_cols: tuple[str, ...],
) -> FrameT:
    frame_cols = set(_schema_names(frame))
    ctx_cols = _schema_names(filings_ctx)
    ctx_col_set = set(ctx_cols)

    join_cols = [c for c in JOIN_CONTEXT_COLS if c in ctx_col_set]
    select_ctx = ["accession_number", *join_cols]

    # Drop raw columns and any pre-existing join target columns to prevent
    # duplicate suffix collisions during the inner join.
    cols_to_drop = [c for c in set(drop_raw_cols).union(join_cols) if c in frame_cols]
    cleaned_left = frame.drop(cols_to_drop) if cols_to_drop else frame

    ctx_prepared = (
        _match_frame_type(cleaned_left, filings_ctx)
        .select(select_ctx)
        .unique(subset=["accession_number"], keep="first")
    )
    return cleaned_left.join(ctx_prepared, on="accession_number", how="inner")


def clean_filings(filings: FrameT) -> FrameT:
    """Clean filing metadata, normalize CIK, and attach canonical ``fund_uid``.

    - Strips SEC/ZipLime sentinel strings on ``series_id``, ``series_name``,
      ``series_lei``, ``registrant_lei``, and ``registrant_name`` (for columns
      present in the schema).
    - Normalizes ``registrant_cik`` to a 10-digit zero-padded string.
    - Attaches canonical ``fund_uid = make_fund_uid_expr("series_id", "registrant_cik")``.
    """
    names = set(_schema_names(filings))
    exprs: list[pl.Expr] = [
        strip_sentinel_expr(col).alias(col)
        for col in FILING_SENTINEL_COLS
        if col in names
    ]
    if "registrant_cik" in names:
        exprs.append(normalize_cik_expr("registrant_cik").alias("registrant_cik"))

    result = filings.with_columns(exprs) if exprs else filings

    series_expr: str | pl.Expr = (
        "series_id" if "series_id" in names else pl.lit(None, dtype=pl.String)
    )
    cik_expr: str | pl.Expr = (
        "registrant_cik" if "registrant_cik" in names else pl.lit(None, dtype=pl.String)
    )
    return result.with_columns(make_fund_uid_expr(series_expr, cik_expr).alias("fund_uid"))


def build_filings_context(cleaned_filings: FrameT) -> FrameT:
    """Return deduplicated-by-``accession_number`` filing context columns."""
    names = set(_schema_names(cleaned_filings))
    select_cols = [col for col in FILINGS_CONTEXT_COLS if col in names]
    return cleaned_filings.select(select_cols).unique(
        subset=["accession_number"],
        keep="first",
    )


def clean_holdings(
    holdings: FrameT,
    filings_ctx: pl.DataFrame | pl.LazyFrame,
) -> FrameT:
    """Clean N-PORT holdings and attach filing-level context by ``accession_number``.

    - Strips sentinels on identifier/descriptor columns present in the schema.
    - Uppercases ``cusip``, ``isin``, ``ticker``, ``investment_country``, and
      ``asset_category``.
    - Converts SEC dummy CUSIP placeholders (``"000000000"``, ``"999999999"``)
      to ``NULL``.
    - Drops ZipLime's static undated ``issuer_cik`` and ``issuer_cik_confidence``.
    - Drops raw ``series_id`` and inner-joins filing context from ``filings_ctx``.
    - Retains ``value_usd == 0.0`` rows intact (Trap #6).
    """
    names = set(_schema_names(holdings))

    drop_static = [col for col in STATIC_ISSUER_CIK_COLS if col in names]
    cleaned = holdings.drop(drop_static) if drop_static else holdings

    exprs: list[pl.Expr] = []
    for col in HOLDING_SENTINEL_COLS:
        if col not in names:
            continue
        expr = strip_sentinel_expr(col)
        if col in HOLDING_UPPERCASE_COLS:
            expr = expr.str.to_uppercase()
        if col == "cusip":
            expr = (
                pl.when(expr.is_in(list(DUMMY_CUSIPS)))
                .then(None)
                .otherwise(expr)
            )
        exprs.append(expr.alias(col))

    if exprs:
        cleaned = cleaned.with_columns(exprs)

    return _inner_join_filings_context(
        cleaned,
        filings_ctx,
        drop_raw_cols=("series_id",),
    )


def clean_flows(
    flows: FrameT,
    filings_ctx: pl.DataFrame | pl.LazyFrame,
) -> FrameT:
    """Clean N-PORT monthly flows, attach filing context, and fix Trap #2.

    - Drops raw ``series_id`` and ``filed_date`` and inner-joins filing context
      from ``filings_ctx`` on ``accession_number``.
    - Recomputes ``net_flow`` as ``NULL`` when ``sales``, ``reinvestment``, and
      ``redemption`` are all ``NULL``; otherwise
      ``coalesce(sales, 0.0) + coalesce(reinvestment, 0.0) - coalesce(redemption, 0.0)``.
    - Computes ``sales_minus_redemption`` as ``NULL`` when both ``sales`` and
      ``redemption`` are ``NULL``; otherwise
      ``coalesce(sales, 0.0) - coalesce(redemption, 0.0)``.
    """
    joined = _inner_join_filings_context(
        flows,
        filings_ctx,
        drop_raw_cols=("series_id", "filed_date"),
    )

    sales = pl.col("sales").cast(pl.Float64)
    reinv = pl.col("reinvestment").cast(pl.Float64)
    raw_redemp = pl.col("redemption").cast(pl.Float64)
    # ~19.5% of SEC Form N-PORT filings (including iShares, T. Rowe Price, and 2020-2023 MDY)
    # report REDEMPTION_FLOW as a negative number instead of a positive outflow magnitude.
    # Normalize redemption to non-negative outflow magnitude while recording an audit flag.
    redemp_was_neg = (raw_redemp < 0.0).fill_null(False).alias("redemption_was_negative")
    redemp = raw_redemp.abs()

    net_flow_expr = (
        pl.when(sales.is_null() & reinv.is_null() & redemp.is_null())
        .then(pl.lit(None, dtype=pl.Float64))
        .otherwise(
            pl.coalesce([sales, pl.lit(0.0)])
            + pl.coalesce([reinv, pl.lit(0.0)])
            - pl.coalesce([redemp, pl.lit(0.0)])
        )
        .alias("net_flow")
    )

    sales_minus_redemption_expr = (
        pl.when(sales.is_null() & redemp.is_null())
        .then(pl.lit(None, dtype=pl.Float64))
        .otherwise(
            pl.coalesce([sales, pl.lit(0.0)]) - pl.coalesce([redemp, pl.lit(0.0)])
        )
        .alias("sales_minus_redemption")
    )

    return joined.with_columns(
        [
            redemp_was_neg,
            redemp.alias("redemption"),
            net_flow_expr,
            sales_minus_redemption_expr,
        ]
    )


def clean_returns(
    returns: FrameT,
    filings_ctx: pl.DataFrame | pl.LazyFrame,
) -> FrameT:
    """Clean N-PORT monthly class returns and attach filing context & ``class_uid``.

    - Drops raw ``series_id`` and ``filed_date`` and inner-joins filing context
      from ``filings_ctx`` on ``accession_number``.
    - Strips sentinels on ``class_id`` and attaches canonical
      ``class_uid = normalize_class_id_expr("class_id")`` (``"SINGLE"`` when
      NULL/sentinel).
    """
    joined = _inner_join_filings_context(
        returns,
        filings_ctx,
        drop_raw_cols=("series_id", "filed_date"),
    )
    names = set(_schema_names(joined))
    if "class_id" in names:
        return joined.with_columns(
            [
                strip_sentinel_expr("class_id").alias("class_id"),
                normalize_class_id_expr("class_id").alias("class_uid"),
            ]
        )
    return joined.with_columns(pl.lit("SINGLE").alias("class_uid"))
