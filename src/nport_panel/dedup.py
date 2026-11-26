"""Strict point-in-time, deterministic deduplication for N-PORT tables.

Implements clean-room Polars deduplication across both ``pl.DataFrame`` and
``pl.LazyFrame`` inputs with:

- **Strict point-in-time observability**: when ``as_of_date`` is supplied, rows
  are filtered to ``filed_date <= as_of_date`` *before* ranking so future
  ``NPORT-P/A`` amendments can never retroactively rewrite earlier vintages.
- **Deterministic tie-breaking (Trap #3)**: ties are broken strictly by
  ``(filed_date DESC, is_amendment DESC, accession_number DESC)``, handling
  same-day ``NPORT-P`` vs ``NPORT-P/A`` filings and same-day multiple
  ``NPORT-P/A`` filings deterministically regardless of input row order.
- **Grain-specific deduplication**:
  - Filings: ``(fund_uid, report_date)``
  - Holdings: winning ``accession_number`` per ``(fund_uid, report_date)``,
    semi-joined back so all rows (including ``value_usd == 0.0`` rows, Trap #6)
    of the winning filing stay intact without mixing positions across filings.
  - Monthly flows (Trap #4): ``(fund_uid, month_end)`` to resolve overlapping
    ``MON1..MON3`` months on fiscal year-end changes.
  - Monthly class returns (Trap #4): ``(fund_uid, class_uid, month_end)``.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date, datetime
from typing import TypeVar

import polars as pl

FrameT = TypeVar("FrameT", pl.DataFrame, pl.LazyFrame)

RANK_COLS: tuple[str, str, str] = ("filed_date", "is_amendment", "accession_number")
_RANK_DESCENDING: tuple[bool, bool, bool] = (True, True, True)


def _validate_columns(frame: pl.DataFrame | pl.LazyFrame, required: Sequence[str], fn_name: str) -> None:
    """Ensure all required columns are present in a DataFrame or LazyFrame."""
    present = set(frame.collect_schema().names())
    missing = [col for col in required if col not in present]
    if missing:
        raise ValueError(f"{fn_name} missing required column(s): {missing}")


def _normalize_as_of_date(as_of_date: date | None) -> date | None:
    """Normalize optional date/datetime cutoff to a plain ``datetime.date``."""
    if as_of_date is None:
        return None
    if isinstance(as_of_date, datetime):
        return as_of_date.date()
    return as_of_date


def _filter_as_of(frame: FrameT, as_of_date: date | None) -> FrameT:
    """Apply strict point-in-time filter ``filed_date <= as_of_date`` before ranking."""
    cutoff = _normalize_as_of_date(as_of_date)
    if cutoff is None:
        return frame
    return frame.filter(pl.col("filed_date").cast(pl.Date) <= pl.lit(cutoff, dtype=pl.Date))


def _dedup_by_key(
    frame: FrameT,
    key_cols: Sequence[str],
    as_of_date: date | None,
    fn_name: str,
) -> FrameT:
    """Filter as-of, rank deterministically, and retain one row per ``key_cols``."""
    key_list = list(key_cols)
    _validate_columns(frame, [*key_list, *RANK_COLS], fn_name)
    filtered = _filter_as_of(frame, as_of_date)
    return filtered.sort(
        by=[*key_list, *RANK_COLS],
        descending=[*[False] * len(key_list), *_RANK_DESCENDING],
        nulls_last=True,
    ).unique(subset=key_list, keep="first", maintain_order=True)


def dedup_filings(filings: FrameT, as_of_date: date | None = None) -> FrameT:
    """Deduplicate filings to one row per ``(fund_uid, report_date)``.

    When ``as_of_date`` is given, only filings with ``filed_date <= as_of_date``
    are considered. Ties are broken deterministically by
    ``(filed_date DESC, is_amendment DESC, accession_number DESC)``.
    """
    return _dedup_by_key(
        filings,
        key_cols=("fund_uid", "report_date"),
        as_of_date=as_of_date,
        fn_name="dedup_filings",
    )


def dedup_holdings(holdings: FrameT, as_of_date: date | None = None) -> FrameT:
    """Deduplicate holdings by selecting the single winning filing per ``(fund_uid, report_date)``.

    First filters to ``filed_date <= as_of_date`` (when provided), selects the
    single winning ``accession_number`` per ``(fund_uid, report_date)`` using
    ``(filed_date DESC, is_amendment DESC, accession_number DESC)``, and then
    semi-joins back to ``holdings`` so every row of the winning filing
    (including ``value_usd == 0.0`` rows) is preserved intact without ever
    mixing positions across filings of the same ``(fund_uid, report_date)``.
    """
    key_cols = ["fund_uid", "report_date"]
    _validate_columns(holdings, [*key_cols, *RANK_COLS], "dedup_holdings")

    filtered = _filter_as_of(holdings, as_of_date)
    winning_filings = (
        filtered.select([*key_cols, *RANK_COLS])
        .unique()
        .sort(
            by=[*key_cols, *RANK_COLS],
            descending=[False, False, *_RANK_DESCENDING],
            nulls_last=True,
        )
        .unique(subset=key_cols, keep="first", maintain_order=True)
        .select([*key_cols, "accession_number"])
    )
    return filtered.join(
        winning_filings,
        on=[*key_cols, "accession_number"],
        how="semi",
        nulls_equal=True,
    )


def dedup_flows(flows: FrameT, as_of_date: date | None = None) -> FrameT:
    """Deduplicate monthly series flows to one row per ``(fund_uid, month_end)``.

    Deduplicating at ``(fund_uid, month_end)`` rather than
    ``(fund_uid, report_date)`` resolves overlapping ``MON1..MON3`` months when
    a fund changes fiscal year-end (Trap #4). Subject to
    ``filed_date <= as_of_date``, ranks by
    ``(filed_date DESC, is_amendment DESC, accession_number DESC)``.
    """
    return _dedup_by_key(
        flows,
        key_cols=("fund_uid", "month_end"),
        as_of_date=as_of_date,
        fn_name="dedup_flows",
    )


def dedup_returns(
    returns: FrameT,
    as_of_date: date | None = None,
    class_col: str = "class_uid",
) -> FrameT:
    """Deduplicate monthly share-class returns to one row per ``(fund_uid, class_col, month_end)``.

    Deduplicating at ``(fund_uid, class_col, month_end)`` resolves overlapping
    ``MON1..MON3`` return months across fiscal year-end changes while keeping
    each share class separate (Trap #4). Subject to ``filed_date <= as_of_date``,
    ranks by ``(filed_date DESC, is_amendment DESC, accession_number DESC)``.
    """
    return _dedup_by_key(
        returns,
        key_cols=("fund_uid", class_col, "month_end"),
        as_of_date=as_of_date,
        fn_name="dedup_returns",
    )


def select_as_of_filings_by_cutoff(
    filings: pl.DataFrame,
    cutoffs: pl.DataFrame,
) -> pl.DataFrame:
    """Select deduplicated filings visible as of each quarter's ``as_of_date``.

    Parameters
    ----------
    filings:
        Filing-level table containing ``fund_uid``, ``report_date``,
        ``filed_date``, ``is_amendment``, and ``accession_number``.
    cutoffs:
        Table with unique ``quarter`` values and corresponding ``as_of_date``
        cutoffs (for example, ``cutoff = q_start`` or ``cutoff = q_end + 90d``).

    Returns
    -------
    pl.DataFrame
        Deduplicated table with unique ``(quarter, fund_uid, report_date)`` keys
        containing all filings visible as of each quarter's ``as_of_date``
        without leaking future amendments into earlier vintages.
    """
    _validate_columns(
        filings,
        ["fund_uid", "report_date", *RANK_COLS],
        "select_as_of_filings_by_cutoff (filings)",
    )
    _validate_columns(
        cutoffs,
        ["quarter", "as_of_date"],
        "select_as_of_filings_by_cutoff (cutoffs)",
    )

    if cutoffs.select(pl.col("quarter").n_unique()).item() != cutoffs.height:
        raise ValueError("select_as_of_filings_by_cutoff requires unique 'quarter' values in cutoffs")

    # Preserve quarter and as_of_date first, plus any extra non-colliding metadata from cutoffs.
    filing_cols = [c for c in filings.columns if c not in ("quarter", "as_of_date")]
    extra_cutoff_cols = [
        c for c in cutoffs.columns if c not in ("quarter", "as_of_date") and c not in filing_cols
    ]
    cutoff_cols = ["quarter", "as_of_date", *extra_cutoff_cols]
    out_cols = [*cutoff_cols, *filing_cols]

    if cutoffs.is_empty() or filings.is_empty():
        empty_schema: dict[str, pl.DataType] = {c: cutoffs.schema[c] for c in cutoff_cols}
        for c in filing_cols:
            empty_schema[c] = filings.schema[c]
        return pl.DataFrame(schema=empty_schema)

    # Pre-sort once so each quarter slice only filters and calls maintain_order unique.
    sorted_filings = filings.select(filing_cols).sort(
        by=["fund_uid", "report_date", *RANK_COLS],
        descending=[False, False, *_RANK_DESCENDING],
        nulls_last=True,
    )

    slices: list[pl.DataFrame] = []
    for row in cutoffs.select(cutoff_cols).iter_rows(named=True):
        cutoff_val = _normalize_as_of_date(row["as_of_date"])
        eligible = (
            sorted_filings
            if cutoff_val is None
            else sorted_filings.filter(
                pl.col("filed_date").cast(pl.Date) <= pl.lit(cutoff_val, dtype=pl.Date)
            )
        )
        deduped = eligible.unique(
            subset=["fund_uid", "report_date"],
            keep="first",
            maintain_order=True,
        )
        if deduped.is_empty():
            continue
        meta_exprs = [
            pl.lit(row[col], dtype=cutoffs.schema[col]).alias(col) for col in cutoff_cols
        ]
        slices.append(deduped.with_columns(meta_exprs).select(out_cols))

    if not slices:
        empty_schema = {c: cutoffs.schema[c] for c in cutoff_cols}
        for c in filing_cols:
            empty_schema[c] = filings.schema[c]
        return pl.DataFrame(schema=empty_schema)

    return pl.concat(slices, how="vertical")
