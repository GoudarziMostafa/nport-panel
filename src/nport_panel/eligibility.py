"""Point-in-time Form N-CEN eligibility and lagged U.S. equity share rules.

Clean-room Polars implementation for Module 4 of ``nport-panel``:

1. Parses raw SEC DERA Form N-CEN ZIP archives (``SUBMISSION.tsv``,
   ``REGISTRANT.tsv``, ``FUND_REPORTED_INFO.tsv``, ``ETF.tsv``,
   ``SHARES_OUTSTANDING.tsv``, ``UIT.tsv``) covering both:
   - Management-company series (Form N-1A open-end mutual funds & ETFs, plus
     other management-company types tagged ``"OTHER"``).
   - Unit Investment Trust (UIT) ETFs filed under ``INVESTMENT_COMPANY_TYPE == "S-6"``
     (recovering SPY, QQQ, DIA, MDY whose ``series_id`` is NULL).
2. Ranks N-CEN filings across **all** loaded receipt quarters subject to
   ``filing_date <= as_of_date`` (preventing cross-quarter amendment look-ahead
   leakage — Trap #5).
3. Computes lagged holdings-based U.S. equity share (Rule 35d-1 80% threshold,
   retaining continuous ``us_equity_share`` for 70%/80%/90% sensitivity checks)
   and combines N-CEN passive candidacy with the equity-share rule.

Note on Vanguard multi-class ETF/mutual-fund series (e.g., ``S000002839``,
Vanguard 500 Index Fund): in Form N-CEN ``FUND_REPORTED_INFO.tsv``, these series
report ``IS_ETF = "Y"`` and appear in ``ETF.tsv`` while also listing multiple
mutual-fund and ETF share classes in ``SHARES_OUTSTANDING.tsv`` (e.g., VFIAX,
VFFSX, VFINX, VOO). They are classified as ``fund_structure = "N1A_ETF"`` with
``is_etf = True``, ``n_share_classes > 1``, and ``is_hybrid_etf_share_class = True``
so downstream analysis can cleanly distinguish pure single-class ETFs from
multi-class ETF share-class structures.
"""

from __future__ import annotations

import re
import zipfile
from datetime import date, datetime
from pathlib import Path
from typing import TypeVar

import polars as pl

from nport_panel.fund_identity import (
    make_fund_uid_expr,
    normalize_cik_expr,
    strip_sentinel_expr,
)

FrameT = TypeVar("FrameT", pl.DataFrame, pl.LazyFrame)

_QUARTER_RE = re.compile(r"(\d{4}q[1-4])", re.IGNORECASE)

NCEN_SCHEMA: dict[str, pl.DataType] = {
    "accession_number": pl.String,
    "registrant_cik": pl.String,
    "series_id": pl.String,
    "fund_uid": pl.String,
    "fund_name": pl.String,
    "submission_type": pl.String,
    "is_amendment": pl.Boolean,
    "filing_date": pl.Date,
    "report_ending_period": pl.Date,
    "investment_company_type": pl.String,
    "fund_structure": pl.String,
    "is_index": pl.Boolean,
    "is_etf": pl.Boolean,
    "is_multi_inverse_index": pl.Boolean,
    "is_money_market": pl.Boolean,
    "is_fund_of_fund": pl.Boolean,
    "is_master_feeder": pl.Boolean,
    "is_interval": pl.Boolean,
    "is_target_date": pl.Boolean,
    "n_share_classes": pl.Int32,
    "is_hybrid_etf_share_class": pl.Boolean,
    "tickers": pl.String,
    "is_ncen_passive_candidate": pl.Boolean,
    "source_quarter": pl.String,
}

NCEN_COLUMNS: list[str] = list(NCEN_SCHEMA.keys())


def _empty_ncen_df() -> pl.DataFrame:
    return pl.DataFrame(schema=NCEN_SCHEMA)


def _extract_source_quarter(zip_path: Path) -> str:
    match = _QUARTER_RE.search(zip_path.name)
    if match:
        return match.group(1).lower()
    return zip_path.stem.lower()


def _find_zip_member(zf: zipfile.ZipFile, filename: str) -> str | None:
    target = filename.lower()
    for name in zf.namelist():
        if Path(name).name.lower() == target:
            return name
    return None


def _read_tsv_from_zip(
    zf: zipfile.ZipFile,
    filename: str,
    required: bool = True,
) -> pl.DataFrame | None:
    member = _find_zip_member(zf, filename)
    if member is None:
        if required:
            raise FileNotFoundError(f"{filename} not found in N-CEN archive {zf.filename}")
        return None
    raw = zf.read(member)
    if not raw.strip():
        return None
    df = pl.read_csv(
        raw,
        separator="\t",
        infer_schema=False,
        quote_char=None,
        truncate_ragged_lines=True,
        encoding="utf8-lossy",
    )
    # Normalize header whitespace/BOM if present
    rename_map = {c: c.strip().lstrip("\ufeff") for c in df.columns}
    if any(k != v for k, v in rename_map.items()):
        df = df.rename(rename_map)
    return df


def _col_or_null(df: pl.DataFrame, col_name: str) -> pl.Expr:
    if col_name in df.columns:
        return pl.col(col_name)
    return pl.lit(None, dtype=pl.String)


def _parse_ncen_date_expr(expr: pl.Expr) -> pl.Expr:
    """Parse SEC N-CEN dates supporting %d-%b-%Y (e.g. 10-JAN-2025) and ISO %Y-%m-%d."""
    cleaned = strip_sentinel_expr(expr)
    return pl.coalesce(
        [
            cleaned.str.to_date("%d-%b-%Y", strict=False),
            cleaned.str.to_date("%Y-%m-%d", strict=False),
            cleaned.str.to_date("%m/%d/%Y", strict=False),
        ]
    )


def _parse_yn_expr(expr: pl.Expr) -> pl.Expr:
    """Parse SEC Y/N flag strings: 'Y' -> True, 'N' -> False, else NULL."""
    cleaned = strip_sentinel_expr(expr).str.to_uppercase()
    return (
        pl.when(cleaned.is_in(["Y", "TRUE", "1"]))
        .then(True)
        .when(cleaned.is_in(["N", "FALSE", "0"]))
        .then(False)
        .otherwise(None)
        .cast(pl.Boolean)
    )


def parse_ncen_zip(zip_path: Path) -> pl.DataFrame:
    """Parse a raw SEC Form N-CEN quarterly ZIP archive into a standardized table.

    Extracts both management-company series (``FUND_REPORTED_INFO.tsv`` joined
    with ``SUBMISSION.tsv``, ``REGISTRANT.tsv``, ``ETF.tsv``, and
    ``SHARES_OUTSTANDING.tsv``) and S-6 Unit Investment Trusts (``UIT.tsv``
    joined with ``SUBMISSION.tsv``, ``REGISTRANT.tsv``, and ``ETF.tsv``).

    Parameters
    ----------
    zip_path:
        Path to a SEC DERA Form N-CEN ZIP file (e.g. ``2020q1_ncen.zip``).

    Returns
    -------
    pl.DataFrame
        DataFrame conforming to ``NCEN_SCHEMA``.
    """
    zip_path = Path(zip_path)
    source_quarter = _extract_source_quarter(zip_path)

    with zipfile.ZipFile(zip_path, "r") as zf:
        sub_raw = _read_tsv_from_zip(zf, "SUBMISSION.tsv", required=True)
        reg_raw = _read_tsv_from_zip(zf, "REGISTRANT.tsv", required=True)
        fri_raw = _read_tsv_from_zip(zf, "FUND_REPORTED_INFO.tsv", required=False)
        etf_raw = _read_tsv_from_zip(zf, "ETF.tsv", required=False)
        shr_raw = _read_tsv_from_zip(zf, "SHARES_OUTSTANDING.tsv", required=False)
        uit_raw = _read_tsv_from_zip(zf, "UIT.tsv", required=False)

    if sub_raw is None or sub_raw.is_empty():
        return _empty_ncen_df()

    # 1. Submission & Registrant context (1 row per accession_number)
    sub = (
        sub_raw.select(
            strip_sentinel_expr(_col_or_null(sub_raw, "ACCESSION_NUMBER")).alias(
                "accession_number"
            ),
            normalize_cik_expr(_col_or_null(sub_raw, "CIK")).alias("sub_cik"),
            strip_sentinel_expr(_col_or_null(sub_raw, "SUBMISSION_TYPE")).alias(
                "submission_type"
            ),
            _parse_ncen_date_expr(_col_or_null(sub_raw, "FILING_DATE")).alias(
                "filing_date"
            ),
            _parse_ncen_date_expr(_col_or_null(sub_raw, "REPORT_ENDING_PERIOD")).alias(
                "report_ending_period"
            ),
        )
        .filter(pl.col("accession_number").is_not_null())
        .with_columns(
            pl.col("submission_type")
            .str.to_uppercase()
            .str.ends_with("/A")
            .fill_null(False)
            .alias("is_amendment")
        )
        .unique(subset=["accession_number"], keep="first")
    )

    if reg_raw is not None and not reg_raw.is_empty():
        reg = (
            reg_raw.select(
                strip_sentinel_expr(_col_or_null(reg_raw, "ACCESSION_NUMBER")).alias(
                    "accession_number"
                ),
                strip_sentinel_expr(_col_or_null(reg_raw, "REGISTRANT_NAME")).alias(
                    "registrant_name"
                ),
                normalize_cik_expr(_col_or_null(reg_raw, "CIK")).alias("reg_cik"),
                strip_sentinel_expr(
                    _col_or_null(reg_raw, "INVESTMENT_COMPANY_TYPE")
                ).alias("investment_company_type"),
            )
            .filter(pl.col("accession_number").is_not_null())
            .unique(subset=["accession_number"], keep="first")
        )
    else:
        reg = pl.DataFrame(
            schema={
                "accession_number": pl.String,
                "registrant_name": pl.String,
                "reg_cik": pl.String,
                "investment_company_type": pl.String,
            }
        )

    filing_ctx = sub.join(reg, on="accession_number", how="left").with_columns(
        pl.coalesce([pl.col("sub_cik"), pl.col("reg_cik")]).alias("registrant_cik")
    )

    # 2. ETF.tsv presence tables (deduplicated to avoid fan-out, e.g. multi-series BLDRS UIT)
    if etf_raw is not None and not etf_raw.is_empty() and "FUND_ID" in etf_raw.columns:
        etf_clean = etf_raw.select(
            strip_sentinel_expr(pl.col("FUND_ID")).alias("fund_id")
        ).filter(pl.col("fund_id").is_not_null())
        etf_by_fund_id = etf_clean.unique(subset=["fund_id"]).with_columns(
            pl.lit(True).alias("_in_etf_tsv")
        )
        etf_by_accession = (
            etf_clean.select(
                pl.col("fund_id").str.split("_").list.first().alias("accession_number")
            )
            .filter(pl.col("accession_number").is_not_null())
            .unique(subset=["accession_number"])
            .with_columns(pl.lit(True).alias("_in_etf_tsv"))
        )
    else:
        etf_by_fund_id = pl.DataFrame(
            schema={"fund_id": pl.String, "_in_etf_tsv": pl.Boolean}
        )
        etf_by_accession = pl.DataFrame(
            schema={"accession_number": pl.String, "_in_etf_tsv": pl.Boolean}
        )

    # 3. SHARES_OUTSTANDING.tsv aggregation by FUND_ID
    if shr_raw is not None and not shr_raw.is_empty() and "FUND_ID" in shr_raw.columns:
        shr_agg = (
            shr_raw.select(
                strip_sentinel_expr(pl.col("FUND_ID")).alias("fund_id"),
                strip_sentinel_expr(_col_or_null(shr_raw, "CLASS_ID")).alias("class_id"),
                strip_sentinel_expr(_col_or_null(shr_raw, "TICKER")).alias("ticker"),
            )
            .filter(pl.col("fund_id").is_not_null())
            .group_by("fund_id")
            .agg(
                pl.col("class_id")
                .drop_nulls()
                .n_unique()
                .cast(pl.Int32)
                .alias("n_share_classes"),
                pl.col("ticker")
                .drop_nulls()
                .unique()
                .sort()
                .str.join(",")
                .alias("_tickers_joined"),
            )
            .with_columns(
                pl.when(pl.col("_tickers_joined") == "")
                .then(None)
                .otherwise(pl.col("_tickers_joined"))
                .alias("tickers")
            )
            .drop("_tickers_joined")
        )
    else:
        shr_agg = pl.DataFrame(
            schema={
                "fund_id": pl.String,
                "n_share_classes": pl.Int32,
                "tickers": pl.String,
            }
        )

    parts: list[pl.DataFrame] = []

    # 4a. Management-company series (FUND_REPORTED_INFO.tsv)
    if fri_raw is not None and not fri_raw.is_empty():
        fri = (
            fri_raw.select(
                strip_sentinel_expr(_col_or_null(fri_raw, "FUND_ID")).alias("fund_id"),
                strip_sentinel_expr(_col_or_null(fri_raw, "ACCESSION_NUMBER")).alias(
                    "accession_number"
                ),
                strip_sentinel_expr(_col_or_null(fri_raw, "SERIES_ID")).alias(
                    "series_id"
                ),
                strip_sentinel_expr(_col_or_null(fri_raw, "FUND_NAME")).alias(
                    "_fri_fund_name"
                ),
                _parse_yn_expr(_col_or_null(fri_raw, "IS_INDEX")).alias("is_index"),
                _parse_yn_expr(_col_or_null(fri_raw, "IS_ETF")).alias("_is_etf_flag"),
                _parse_yn_expr(_col_or_null(fri_raw, "IS_MULTI_INVERSE_INDEX")).alias(
                    "is_multi_inverse_index"
                ),
                _parse_yn_expr(_col_or_null(fri_raw, "IS_MONEY_MARKET")).alias(
                    "is_money_market"
                ),
                _parse_yn_expr(_col_or_null(fri_raw, "IS_FUND_OF_FUND")).alias(
                    "is_fund_of_fund"
                ),
                _parse_yn_expr(_col_or_null(fri_raw, "IS_MASTER_FEEDER")).alias(
                    "is_master_feeder"
                ),
                _parse_yn_expr(_col_or_null(fri_raw, "IS_INTERVAL")).alias(
                    "is_interval"
                ),
                _parse_yn_expr(_col_or_null(fri_raw, "IS_TARGET_DATE")).alias(
                    "is_target_date"
                ),
            )
            .filter(pl.col("accession_number").is_not_null())
            .join(filing_ctx, on="accession_number", how="left")
            .join(etf_by_fund_id, on="fund_id", how="left")
            .join(shr_agg, on="fund_id", how="left")
            .with_columns(
                make_fund_uid_expr("series_id", "registrant_cik").alias("fund_uid"),
                pl.coalesce(
                    [pl.col("_fri_fund_name"), pl.col("registrant_name")]
                ).alias("fund_name"),
                pl.when(pl.col("_in_etf_tsv").fill_null(False))
                .then(True)
                .otherwise(pl.col("_is_etf_flag"))
                .alias("is_etf"),
                pl.col("n_share_classes").fill_null(0).cast(pl.Int32),
                pl.lit(source_quarter, dtype=pl.String).alias("source_quarter"),
            )
            .with_columns(
                pl.when(
                    (pl.col("investment_company_type") == "N-1A")
                    & pl.col("is_etf").fill_null(False)
                )
                .then(pl.lit("N1A_ETF"))
                .when(pl.col("investment_company_type") == "N-1A")
                .then(pl.lit("N1A_MUTUAL_FUND"))
                .otherwise(pl.lit("OTHER"))
                .alias("fund_structure"),
            )
            .with_columns(
                (
                    (pl.col("fund_structure") == "N1A_ETF")
                    & (pl.col("n_share_classes") > 1)
                ).alias("is_hybrid_etf_share_class"),
                (
                    (pl.col("investment_company_type") == "N-1A")
                    & pl.col("is_index").fill_null(False)
                    & (~pl.col("is_multi_inverse_index").fill_null(False))
                    & (~pl.col("is_money_market").fill_null(False))
                    & (~pl.col("is_fund_of_fund").fill_null(False))
                ).alias("is_ncen_passive_candidate"),
            )
            .select(NCEN_COLUMNS)
        )
        parts.append(fri)

    # 4b. Unit Investment Trusts (UIT.tsv, INVESTMENT_COMPANY_TYPE == "S-6")
    if uit_raw is not None and not uit_raw.is_empty():
        uit = (
            uit_raw.select(
                strip_sentinel_expr(_col_or_null(uit_raw, "ACCESSION_NUMBER")).alias(
                    "accession_number"
                ),
                strip_sentinel_expr(_col_or_null(uit_raw, "SERIES_ID")).alias(
                    "series_id"
                ),
            )
            .filter(pl.col("accession_number").is_not_null())
            .join(filing_ctx, on="accession_number", how="left")
            .filter(pl.col("investment_company_type") == "S-6")
            .join(etf_by_accession, on="accession_number", how="left")
            .with_columns(
                make_fund_uid_expr("series_id", "registrant_cik").alias("fund_uid"),
                pl.col("registrant_name").alias("fund_name"),
                pl.lit("UIT_ETF", dtype=pl.String).alias("fund_structure"),
                pl.lit(None, dtype=pl.Boolean).alias("is_index"),
                pl.col("_in_etf_tsv").fill_null(False).alias("is_etf"),
                pl.lit(None, dtype=pl.Boolean).alias("is_multi_inverse_index"),
                pl.lit(None, dtype=pl.Boolean).alias("is_money_market"),
                pl.lit(None, dtype=pl.Boolean).alias("is_fund_of_fund"),
                pl.lit(None, dtype=pl.Boolean).alias("is_master_feeder"),
                pl.lit(None, dtype=pl.Boolean).alias("is_interval"),
                pl.lit(None, dtype=pl.Boolean).alias("is_target_date"),
                pl.lit(None, dtype=pl.Int32).alias("n_share_classes"),
                pl.lit(False, dtype=pl.Boolean).alias("is_hybrid_etf_share_class"),
                pl.lit(None, dtype=pl.String).alias("tickers"),
                pl.lit(True, dtype=pl.Boolean).alias("is_ncen_passive_candidate"),
                pl.lit(source_quarter, dtype=pl.String).alias("source_quarter"),
            )
            .select(NCEN_COLUMNS)
        )
        parts.append(uit)

    if not parts:
        return _empty_ncen_df()

    combined = pl.concat(parts, how="vertical").cast(NCEN_SCHEMA)
    # Defensive deduplication within a single ZIP archive on (accession_number, fund_uid)
    return combined.unique(
        subset=["accession_number", "fund_uid"], keep="first", maintain_order=True
    )


def load_all_ncen(
    ncen_dir: Path,
    zip_paths: list[Path] | None = None,
) -> pl.DataFrame:
    """Load and concatenate all SEC Form N-CEN ZIP archives in ``ncen_dir``.

    Parameters
    ----------
    ncen_dir:
        Directory containing ``*_ncen.zip`` files. Ignored when ``zip_paths`` is
        explicitly provided.
    zip_paths:
        Optional explicit list of ZIP file paths to parse.

    Returns
    -------
    pl.DataFrame
        Concatenated N-CEN records conforming to ``NCEN_SCHEMA``.
    """
    paths = (
        [Path(p) for p in zip_paths]
        if zip_paths is not None
        else sorted(Path(ncen_dir).glob("*_ncen.zip"))
    )
    if not paths:
        return _empty_ncen_df()
    frames = [parse_ncen_zip(p) for p in paths]
    return pl.concat(frames, how="vertical").cast(NCEN_SCHEMA)


def rank_ncen_as_of(ncen_df: pl.DataFrame, as_of_date: date) -> pl.DataFrame:
    """Select the single latest N-CEN record per ``fund_uid`` observable as of ``as_of_date``.

    Enforces Trap #5 (cross-quarter N-CEN amendments): ranks across **all**
    loaded N-CEN receipt quarters subject to ``filing_date <= as_of_date`` by:
        ``(report_ending_period DESC, filing_date DESC, is_amendment DESC, accession_number DESC)``.

    Parameters
    ----------
    ncen_df:
        Combined N-CEN DataFrame across all loaded receipt quarters.
    as_of_date:
        Point-in-time cutoff date (inclusive: ``filing_date <= as_of_date``).

    Returns
    -------
    pl.DataFrame
        Deduplicated DataFrame with at most 1 row per ``fund_uid``.
    """
    cutoff = as_of_date.date() if isinstance(as_of_date, datetime) else as_of_date
    if ncen_df.is_empty():
        return ncen_df.clone()

    eligible = ncen_df.filter(
        pl.col("fund_uid").is_not_null()
        & pl.col("filing_date").is_not_null()
        & (pl.col("filing_date") <= pl.lit(cutoff, dtype=pl.Date))
    )
    if eligible.is_empty():
        return eligible

    return (
        eligible.sort(
            by=[
                "fund_uid",
                "report_ending_period",
                "filing_date",
                "is_amendment",
                "accession_number",
            ],
            descending=[False, True, True, True, True],
            nulls_last=True,
        )
        .unique(subset=["fund_uid"], keep="first", maintain_order=True)
    )


def compute_us_equity_share(
    holdings: FrameT,
    filings: pl.DataFrame | pl.LazyFrame,
) -> FrameT:
    """Compute U.S. equity portfolio share per N-PORT filing.

    Computes per ``(accession_number, fund_uid, report_date)``:
    - ``us_equity_value_usd``: sum of ``value_usd`` where
      ``asset_category == "EC"`` and ``investment_country == "US"``.
    - ``total_holdings_value_usd``: sum of ``value_usd`` across all holdings.
    - ``n_holdings``: total holding row count (retaining zero-value holdings).
    - ``n_us_ec_holdings``: count of rows matching U.S. ``EC``.
    - ``us_equity_share``: ``us_equity_value_usd / net_assets`` (NULL if
      ``net_assets <= 0`` or NULL).

    Accepts either eager ``DataFrame`` or ``LazyFrame`` inputs and returns the
    same type as ``holdings``.
    """
    return_lazy = isinstance(holdings, pl.LazyFrame)
    holdings_lf = holdings if isinstance(holdings, pl.LazyFrame) else holdings.lazy()
    filings_lf = filings if isinstance(filings, pl.LazyFrame) else filings.lazy()

    filings_schema = filings_lf.collect_schema()
    if "fund_uid" not in filings_schema.names():
        filings_lf = filings_lf.with_columns(
            make_fund_uid_expr("series_id", "registrant_cik").alias("fund_uid")
        )

    filings_base = filings_lf.select(
        pl.col("accession_number").cast(pl.String),
        pl.col("fund_uid").cast(pl.String),
        pl.col("report_date").cast(pl.Date),
        pl.col("net_assets").cast(pl.Float64),
    )

    is_us_ec = (
        strip_sentinel_expr("asset_category").str.to_uppercase() == "EC"
    ) & (strip_sentinel_expr("investment_country").str.to_uppercase() == "US")

    holdings_agg = holdings_lf.group_by("accession_number").agg(
        pl.when(is_us_ec)
        .then(pl.col("value_usd").cast(pl.Float64))
        .otherwise(0.0)
        .sum()
        .alias("us_equity_value_usd"),
        pl.col("value_usd").cast(pl.Float64).sum().alias("total_holdings_value_usd"),
        pl.len().cast(pl.Int64).alias("n_holdings"),
        is_us_ec.fill_null(False).sum().cast(pl.Int64).alias("n_us_ec_holdings"),
    )

    result_lf = (
        filings_base.join(
            holdings_agg, on="accession_number", how="left", maintain_order="left"
        )
        .with_columns(
            pl.col("us_equity_value_usd").fill_null(0.0).cast(pl.Float64),
            pl.col("total_holdings_value_usd").fill_null(0.0).cast(pl.Float64),
            pl.col("n_holdings").fill_null(0).cast(pl.Int64),
            pl.col("n_us_ec_holdings").fill_null(0).cast(pl.Int64),
        )
        .with_columns(
            pl.when(pl.col("net_assets").is_not_null() & (pl.col("net_assets") > 0.0))
            .then(pl.col("us_equity_value_usd") / pl.col("net_assets"))
            .otherwise(None)
            .cast(pl.Float64)
            .alias("us_equity_share")
        )
        .select(
            [
                "accession_number",
                "fund_uid",
                "report_date",
                "net_assets",
                "us_equity_value_usd",
                "total_holdings_value_usd",
                "n_holdings",
                "n_us_ec_holdings",
                "us_equity_share",
            ]
        )
    )

    if return_lazy:
        return result_lf  # type: ignore[return-value]
    return result_lf.collect()  # type: ignore[return-value]


def classify_eligibility(
    ncen_as_of: pl.DataFrame,
    lagged_equity_shares: pl.DataFrame,
    min_us_equity_share: float = 0.80,
) -> pl.DataFrame:
    """Combine point-in-time N-CEN candidacy with lagged N-PORT U.S. equity share.

    Parameters
    ----------
    ncen_as_of:
        Point-in-time N-CEN table (1 row per ``fund_uid``, e.g. from
        ``rank_ncen_as_of``).
    lagged_equity_shares:
        Lagged N-PORT U.S. equity share table (e.g. from
        ``compute_us_equity_share``) keyed on ``fund_uid``.
    min_us_equity_share:
        Minimum ``us_equity_share`` threshold for eligibility (default ``0.80``
        per SEC Rule 35d-1).

    Returns
    -------
    pl.DataFrame
        Joined table with ``is_eligible_passive_us_equity`` plus sensitivity
        flags ``passes_us_eq_70``, ``passes_us_eq_80``, and ``passes_us_eq_90``.
    """
    left = ncen_as_of
    right = lagged_equity_shares

    # Avoid collision if both frames carry `accession_number`
    if "accession_number" in left.columns and "accession_number" in right.columns:
        left = left.rename({"accession_number": "ncen_accession_number"})
        right = right.rename({"accession_number": "nport_accession_number"})

    # Drop any other non-key columns already present on the left to prevent suffix noise
    right_cols = ["fund_uid"] + [
        c for c in right.columns if c != "fund_uid" and c not in left.columns
    ]
    joined = left.join(
        right.select(right_cols), on="fund_uid", how="left", maintain_order="left"
    )

    us_eq = pl.col("us_equity_share")
    cand = pl.col("is_ncen_passive_candidate").fill_null(False)

    return joined.with_columns(
        (us_eq >= 0.70).fill_null(False).alias("passes_us_eq_70"),
        (us_eq >= 0.80).fill_null(False).alias("passes_us_eq_80"),
        (us_eq >= 0.90).fill_null(False).alias("passes_us_eq_90"),
        (cand & (us_eq >= min_us_equity_share).fill_null(False)).alias(
            "is_eligible_passive_us_equity"
        ),
    )
