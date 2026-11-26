"""Canonical fund and share-class identity helpers for nport-panel.

Implements:
- Sentinel cleanup for SEC/ZipLime string placeholders ("N/A", "n/a", "NA", "XX", "").
- Zero-padded 10-digit CIK normalization.
- Canonical ``fund_uid = coalesce(nullif_sentinel(series_id), "CIK:" || registrant_cik)``,
  recovering UIT equity ETFs (SPY, QQQ, DIA, MDY) whose ``series_id`` is NULL/N/A without
  splitting series on ``series_lei`` changes.
- Canonical share-class key ``class_uid = coalesce(nullif_sentinel(class_id), "SINGLE")``.
"""

from __future__ import annotations

from typing import TypeVar

import polars as pl

from nport_panel.config import SENTINEL_STRINGS

FrameT = TypeVar("FrameT", pl.DataFrame, pl.LazyFrame)
_SENTINEL_LIST = sorted(SENTINEL_STRINGS)


def _as_expr(col: str | pl.Expr) -> pl.Expr:
    return pl.col(col) if isinstance(col, str) else col


def strip_sentinel_expr(col: str | pl.Expr) -> pl.Expr:
    """Trim whitespace and convert SEC/ZipLime sentinel placeholders to NULL."""
    cleaned = _as_expr(col).cast(pl.String).str.strip_chars()
    return pl.when(cleaned.is_in(_SENTINEL_LIST)).then(None).otherwise(cleaned)


def normalize_cik_expr(col: str | pl.Expr) -> pl.Expr:
    """Normalize a CIK string/integer to a 10-digit zero-padded string (or NULL)."""
    cleaned = strip_sentinel_expr(col)
    # Remove any leading "CIK:" prefix if already formatted, keep digits only
    digits = cleaned.str.replace(r"(?i)^CIK:", "").str.strip_chars()
    return (
        pl.when(digits.is_null() | (digits == "") | (~digits.str.contains(r"^\d+$")))
        .then(None)
        .otherwise(digits.str.zfill(10))
    )


def make_fund_uid_expr(
    series_col: str | pl.Expr = "series_id",
    cik_col: str | pl.Expr = "registrant_cik",
) -> pl.Expr:
    """Build canonical fund_uid: coalesce(clean series_id, 'CIK:' || zfill10(registrant_cik))."""
    sid = strip_sentinel_expr(series_col)
    cik = normalize_cik_expr(cik_col)
    cik_uid = pl.when(cik.is_not_null()).then(pl.concat_str([pl.lit("CIK:"), cik])).otherwise(None)
    return pl.coalesce([sid, cik_uid])


def normalize_class_id_expr(col: str | pl.Expr = "class_id") -> pl.Expr:
    """Canonicalize share class identifier, mapping NULL/sentinels to 'SINGLE'."""
    return pl.coalesce([strip_sentinel_expr(col), pl.lit("SINGLE")])


def add_fund_uid(
    frame: FrameT,
    series_col: str = "series_id",
    cik_col: str = "registrant_cik",
    out_col: str = "fund_uid",
) -> FrameT:
    """Attach canonical ``fund_uid`` column to a DataFrame or LazyFrame."""
    return frame.with_columns(make_fund_uid_expr(series_col, cik_col).alias(out_col))


def add_class_uid(
    frame: FrameT,
    class_col: str = "class_id",
    out_col: str = "class_uid",
) -> FrameT:
    """Attach canonical ``class_uid`` column to a DataFrame or LazyFrame."""
    return frame.with_columns(normalize_class_id_expr(class_col).alias(out_col))
