"""Public date-bounded security-to-issuer bridge for nport-panel.

Implements a 100% public, zero-fan-out, date-bounded ``(cusip, report_date) -> issuer_cik``
resolution pipeline using ``ZipLime/security-master`` spans (``cusip_map`` and ``identifiers``)
plus an optional cross-panel unambiguous ``issuer_lei`` fallback.

Design invariants:
- Never uses ZipLime's undated ``unique(subset=["cusip"])`` collapse.
- Never falls back to ZipLime's static ``holdings.issuer_cik`` column.
- Enforces strict zero join fan-out (``out.height == holdings.height``) and drops all
  temporary working columns.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl

from nport_panel.config import ZIPLIME_SECMASTER_DIR
from nport_panel.fund_identity import normalize_cik_expr, strip_sentinel_expr

DEFAULT_TOLERANCE_DAYS: int = 200

TIER_1_CUSIP_TICKER_DATED = "tier1_cusip_ticker_dated"
TIER_2_CUSIP_DIRECT_DATED = "tier2_cusip_direct_dated"
TIER_3_CUSIP6_DATED = "tier3_cusip6_dated"
TIER_4_TICKER_DATED = "tier4_ticker_dated"
TIER_5_LEI_FALLBACK = "tier5_lei_fallback"

_TIER12_NAMES = (TIER_1_CUSIP_TICKER_DATED, TIER_2_CUSIP_DIRECT_DATED)
_INVALID_CUSIPS = ("000000000", "999999999")
_INVALID_LEIS = ("00000000000000000000",)
_STD_TICKER_REGEX = r"^[A-Z]{1,5}$"
_FUND_NAME_REGEX = (
    r"(?i)\b(ETF|EXCHANGE[- ]TRADED|ISHARES|SPDR|PROSHARES|DIREXION|"
    r"WISDOMTREE|FIRST TRUST|INNOVATOR|ETFMG)\b"
)
_NAME_STOPWORDS = frozenset(
    {
        "THE",
        "INC",
        "CORP",
        "CORPORATION",
        "CO",
        "COMPANY",
        "LTD",
        "LIMITED",
        "PLC",
        "LP",
        "LLC",
        "HOLDINGS",
        "HOLDING",
        "GROUP",
        "TRUST",
        "FUND",
        "FUNDS",
        "CLASS",
        "COM",
        "COMMON",
        "SHARES",
        "STOCK",
        "NEW",
        "OLD",
        "DEL",
        "DE",
        "MD",
        "NV",
        "INTL",
        "INTERNATIONAL",
        "USA",
        "US",
        "AND",
        "OF",
        "FOR",
        "IN",
        "ON",
        "A",
        "SA",
        "AG",
        "SE",
        "AB",
        "ETF",
        "SERIES",
        "PORTFOLIO",
    }
)
_ACRONYM_SKIP = frozenset({"OF", "THE", "AND", "INC", "CORP", "LTD", "PLC", "CO", "LP", "LLC"})
_WORD_RE = re.compile(r"[A-Z0-9]+")


def _extract_name_signature(
    name: str | None,
) -> tuple[frozenset[str], frozenset[str], frozenset[str]]:
    """Return ``(real_words, 4char_prefixes, ge3_acronyms)`` for causal identity checks.

    Generated acronyms are kept strictly separate from real words and require ``len >= 3``,
    preventing two unrelated 2-word names (e.g. ``ProShares Trust`` vs
    ``Pluristem Therapeutics``) from colliding on a 2-letter generated acronym like ``PT``.
    """
    if not name:
        return frozenset(), frozenset(), frozenset()
    upper = name.upper()
    words = _WORD_RE.findall(upper)
    real_words = {w for w in words if len(w) >= 2 and w not in _NAME_STOPWORDS}
    acronyms: set[str] = set()
    sig_words = [w for w in words if w not in _ACRONYM_SKIP]
    if len(sig_words) >= 3:
        acr = "".join(w[0] for w in sig_words)
        if len(acr) >= 3:
            acronyms.add(acr)
    prefs = {w[:4] for w in real_words if len(w) >= 4}
    return frozenset(real_words), frozenset(prefs), frozenset(acronyms)


def _names_compatible(
    holding_name: str | None,
    cik_words: frozenset[str],
    cik_prefixes: frozenset[str],
    cik_acronyms: frozenset[str] = frozenset(),
    allow_acronym: bool = True,
) -> bool:
    """Return True if ``holding_name`` shares a real word, 4-char prefix, or valid acronym.

    Generated-acronym vs generated-acronym matches are NEVER allowed. When
    ``allow_acronym=False`` (used for registered-fund / ETF holdings), acronym-only
    matches are disallowed completely.
    """
    if not holding_name or not cik_words:
        return True
    hw, hp, ha = _extract_name_signature(holding_name)
    if not hw:
        return False
    if (hw & cik_words) or (hp & cik_prefixes):
        return True
    if allow_acronym and ((hw & cik_acronyms) or (ha & cik_words)):
        return True
    return False


def ftd_published_date_expr(col: str | pl.Expr) -> pl.Expr:
    """Conservative SEC Fails-to-Deliver public availability date per SEC release schedule.

    SEC publishes first-half month ``M`` records (days 1–15) at the end of month ``M``
    and second-half month ``M`` records (days 16–31) around the 15th of month ``M+1``.
    To stay safely past weekends and federal holidays, days 1–15 map to the 5th of
    month ``M+1`` and days 16–31 map to the 20th of month ``M+1``.
    """
    d = pl.col(col).cast(pl.Date) if isinstance(col, str) else col.cast(pl.Date)
    next_month_first = d.dt.month_end() + pl.duration(days=1)
    return (
        pl.when(d.dt.day() <= 15)
        .then(next_month_first + pl.duration(days=4))
        .otherwise(next_month_first + pl.duration(days=19))
    )


def _observation_pub_date_expr(
    obs_col: str = "observed_on",
    source_ref_col: str | None = "source_ref",
) -> pl.Expr:
    """Conservative SEC publication date for an observation row.

    For contemporaneous Form 4 / XBRL filings (accession year == ``observed_on`` year),
    returns ``observed_on``. When the SEC accession year in ``source_ref`` is strictly
    later than ``observed_on.year`` (notably XBRL ``former_name`` records carrying
    historical name-change dates, or late-filed amendments), returns ``Dec 31`` of the
    accession year so future-filed records never leak into earlier cutoffs.
    """
    obs_dt = pl.col(obs_col).cast(pl.Date)
    if source_ref_col is None:
        return obs_dt
    acc_yy = pl.col(source_ref_col).cast(pl.String).str.extract(r"^\d{10}-(\d{2})-\d{6}$", 1).cast(pl.Int32)
    acc_yr = (
        pl.when(acc_yy.is_not_null())
        .then(pl.when(acc_yy >= 90).then(1900 + acc_yy).otherwise(2000 + acc_yy))
        .otherwise(None)
    )
    return (
        pl.when(acc_yr.is_not_null() & (acc_yr > obs_dt.dt.year()))
        .then(pl.date(acc_yr, 12, 31))
        .otherwise(obs_dt)
    )


@dataclass(frozen=True)
class DatedIssuerBridge:
    """Pre-prepared Polars span tables for 5-tier date-bounded issuer resolution."""

    cm_t1: pl.DataFrame
    cm_t2: pl.DataFrame
    c6_spans: pl.DataFrame
    tkr_spans: pl.DataFrame
    tolerance_days: int = DEFAULT_TOLERANCE_DAYS
    as_of_date: date | None = None
    cik_names: dict[str, tuple[frozenset[str], frozenset[str], frozenset[str]]] | None = None


def _clean_cusip_expr(col: str | pl.Expr) -> pl.Expr:
    """Strip sentinels, uppercase, and null SEC dummy CUSIPs (all-0 / all-9)."""
    cleaned = strip_sentinel_expr(col).str.to_uppercase()
    return pl.when(cleaned.is_in(_INVALID_CUSIPS)).then(None).otherwise(cleaned)


def _clean_cusip6_expr(cusip_expr: pl.Expr) -> pl.Expr:
    """Extract a valid 6-character CUSIP issuer prefix from a cleaned CUSIP expression."""
    return (
        pl.when(cusip_expr.is_not_null() & (cusip_expr.str.len_chars() >= 6))
        .then(cusip_expr.str.slice(0, 6))
        .otherwise(None)
    )


def _clean_ticker_expr(col: str | pl.Expr) -> pl.Expr:
    """Strip sentinels and uppercase a ticker symbol."""
    return strip_sentinel_expr(col).str.to_uppercase()


def _clean_lei_expr(col: str | pl.Expr) -> pl.Expr:
    """Strip sentinels, uppercase, and null all-zero LEI placeholders."""
    cleaned = strip_sentinel_expr(col).str.to_uppercase()
    return pl.when(cleaned.is_in(_INVALID_LEIS)).then(None).otherwise(cleaned)


def _validate_tolerance(tolerance_days: int) -> None:
    if tolerance_days < 0:
        raise ValueError(f"tolerance_days must be non-negative, got {tolerance_days}")


def build_dated_bridge(
    secmaster_dir: Path | None = None,
    cusip_map: pl.DataFrame | None = None,
    identifiers: pl.DataFrame | None = None,
    tolerance_days: int = DEFAULT_TOLERANCE_DAYS,
) -> DatedIssuerBridge:
    """Build date-bounded lookup tables from ZipLime security-master or in-memory DataFrames.

    Parameters
    ----------
    secmaster_dir:
        Root directory of ``ZipLime/security-master`` containing ``data/cusip_map/*.parquet``
        and ``data/identifiers/*.parquet``. Defaults to ``ZIPLIME_SECMASTER_DIR`` when either
        in-memory table is omitted.
    cusip_map:
        Optional pre-loaded ``cusip_map`` DataFrame (for fast unit tests or custom inputs).
    identifiers:
        Optional pre-loaded ``identifiers`` DataFrame (for fast unit tests or custom inputs).
    tolerance_days:
        Date-overlap tolerance (in calendar days) applied when composing FTD ``cusip_map``
        spans with SEC ``identifiers(kind == "ticker")`` spans in Tier 1.
    """
    _validate_tolerance(tolerance_days)

    base_dir = Path(secmaster_dir) if secmaster_dir is not None else ZIPLIME_SECMASTER_DIR
    cm = (
        cusip_map
        if cusip_map is not None
        else pl.read_parquet(base_dir / "data" / "cusip_map" / "*.parquet")
    )
    idf = (
        identifiers
        if identifiers is not None
        else pl.read_parquet(base_dir / "data" / "identifiers" / "*.parquet")
    )

    tol = pl.duration(days=tolerance_days)

    # Overall SEC filing lifespan per CIK across all identifier kinds.
    idf_norm = idf.with_columns(
        normalize_cik_expr("cik").alias("_norm_cik"),
        pl.col("valid_from").cast(pl.Date).alias("valid_from"),
        pl.col("valid_to").cast(pl.Date).alias("valid_to"),
    )
    cik_life = (
        idf_norm.filter(pl.col("_norm_cik").is_not_null())
        .group_by(pl.col("_norm_cik").alias("cik"))
        .agg(
            pl.col("valid_from").min().alias("cik_min_date"),
            pl.col("valid_to").max().alias("cik_max_date"),
        )
    )

    # Tier 4 table (also composed into Tier 1): dated SEC ticker spans.
    tkr_obs_expr = (
        pl.col("observations").cast(pl.Int64).fill_null(0)
        if "observations" in idf.columns
        else pl.lit(0, dtype=pl.Int64)
    )
    tkr_spans = (
        idf_norm.filter(strip_sentinel_expr("kind").str.to_lowercase() == "ticker")
        .select(
            _clean_ticker_expr("value").alias("ticker"),
            pl.col("_norm_cik").alias("cik"),
            pl.col("valid_from"),
            pl.col("valid_to"),
            tkr_obs_expr.alias("observations"),
        )
        .filter(
            pl.col("ticker").is_not_null()
            & pl.col("cik").is_not_null()
            & pl.col("valid_from").is_not_null()
            & pl.col("valid_to").is_not_null()
        )
    )

    # Normalize cusip_map fields cleanly (supporting minimal schemas in synthetic tests).
    cm_cusip_expr = _clean_cusip_expr("cusip")
    cm_cusip6_raw = (
        strip_sentinel_expr("cusip6").str.to_uppercase()
        if "cusip6" in cm.columns
        else pl.lit(None, dtype=pl.String)
    )
    cm_cusip6_expr = pl.coalesce(
        [
            pl.when(cm_cusip6_raw.str.len_chars() == 6).then(cm_cusip6_raw).otherwise(None),
            _clean_cusip6_expr(cm_cusip_expr),
        ]
    )
    cm_obs_expr = (
        pl.col("observations").cast(pl.Int64).fill_null(0)
        if "observations" in cm.columns
        else pl.lit(0, dtype=pl.Int64)
    )
    cm_looks_fund_expr = (
        pl.col("looks_like_fund").cast(pl.Boolean).fill_null(False)
        if "looks_like_fund" in cm.columns
        else pl.lit(False, dtype=pl.Boolean)
    )
    cm_std_sym_expr = (
        pl.col("standard_symbol").cast(pl.Boolean).fill_null(False)
        if "standard_symbol" in cm.columns
        else pl.lit(True, dtype=pl.Boolean)
    )
    cm_method_expr = (
        strip_sentinel_expr("match_method").str.to_lowercase().fill_null("")
        if "match_method" in cm.columns
        else pl.lit("", dtype=pl.String)
    )
    cm_conf_expr = (
        strip_sentinel_expr("match_confidence").str.to_lowercase().fill_null("")
        if "match_confidence" in cm.columns
        else pl.lit("", dtype=pl.String)
    )

    cm_norm = cm.select(
        cm_cusip_expr.alias("cusip"),
        cm_cusip6_expr.alias("cusip6"),
        _clean_ticker_expr("ticker").alias("ticker"),
        normalize_cik_expr("cik").alias("cik"),
        pl.col("first_seen").cast(pl.Date).alias("first_seen"),
        pl.col("last_seen").cast(pl.Date).alias("last_seen"),
        cm_obs_expr.alias("observations"),
        cm_method_expr.alias("match_method"),
        cm_conf_expr.alias("match_confidence"),
        cm_looks_fund_expr.alias("looks_like_fund"),
        cm_std_sym_expr.alias("standard_symbol"),
    )

    # Tier 1: dated cusip_map (standard_symbol & not name_conflict) x identifiers(kind="ticker")
    cm_t1 = (
        cm_norm.filter(
            pl.col("standard_symbol")
            & (pl.col("match_method") != "name_conflict")
            & ((~pl.col("looks_like_fund")) | pl.col("cik").is_not_null())
            & pl.col("cusip").is_not_null()
            & pl.col("ticker").is_not_null()
            & pl.col("first_seen").is_not_null()
            & pl.col("last_seen").is_not_null()
        )
        .select(
            "cusip",
            "ticker",
            "first_seen",
            "last_seen",
            pl.col("cik").alias("cm_cik"),
            "observations",
        )
        .join(tkr_spans, on="ticker", how="inner", suffix="_id")
        .filter(
            (pl.col("first_seen") <= pl.col("valid_to") + tol)
            & (pl.col("last_seen") >= pl.col("valid_from") - tol)
        )
    )

    # Tier 2: cusip_map direct high/medium CIK bounded by intersection of FTD span and CIK lifespan.
    cm_t2 = (
        cm_norm.filter(
            pl.col("cik").is_not_null()
            & pl.col("match_confidence").is_in(["high", "medium"])
            & pl.col("cusip").is_not_null()
            & pl.col("first_seen").is_not_null()
            & pl.col("last_seen").is_not_null()
        )
        .with_columns(
            pl.when(pl.col("match_confidence") == "high")
            .then(pl.lit(1, dtype=pl.Int8))
            .otherwise(pl.lit(2, dtype=pl.Int8))
            .alias("conf_rank")
        )
        .join(cik_life, on="cik", how="left")
        .with_columns(
            pl.max_horizontal("first_seen", "cik_min_date").alias("eff_from"),
            pl.min_horizontal("last_seen", "cik_max_date").alias("eff_to"),
        )
        .select(
            "cusip",
            "cusip6",
            "cik",
            "conf_rank",
            "observations",
            "looks_like_fund",
            "eff_from",
            "eff_to",
        )
    )

    # Tier 3: non-fund (cusip6, cik) spans for unambiguous dated cusip6 inheritance.
    c6_spans = (
        cm_t2.filter((~pl.col("looks_like_fund")) & pl.col("cusip6").is_not_null())
        .group_by(["cusip6", "cik"])
        .agg(
            pl.col("eff_from").min().alias("eff_from"),
            pl.col("eff_to").max().alias("eff_to"),
        )
    )

    return DatedIssuerBridge(
        cm_t1=cm_t1,
        cm_t2=cm_t2,
        c6_spans=c6_spans,
        tkr_spans=tkr_spans,
        tolerance_days=tolerance_days,
        as_of_date=None,
    )


def load_secmaster_observations(
    secmaster_dir: Path | None = None,
) -> pl.DataFrame:
    """Load dated SEC observations with conservative publication dates from security-master."""
    base_dir = Path(secmaster_dir) if secmaster_dir is not None else ZIPLIME_SECMASTER_DIR
    return (
        pl.scan_parquet(base_dir / "data" / "observations" / "*.parquet")
        .select(
            normalize_cik_expr("cik").alias("cik"),
            strip_sentinel_expr("kind").str.to_lowercase().alias("kind"),
            strip_sentinel_expr("value").str.to_uppercase().alias("value"),
            pl.col("observed_on").cast(pl.Date).alias("observed_on"),
            strip_sentinel_expr("source_ref").alias("source_ref"),
        )
        .filter(pl.col("cik").is_not_null() & pl.col("observed_on").is_not_null())
        .with_columns(_observation_pub_date_expr("observed_on", "source_ref").alias("pub_date"))
        .collect()
    )


def _normalize_observations_frame(obs_df: pl.DataFrame) -> pl.DataFrame:
    """Normalize an in-memory or loaded observations frame with conservative ``pub_date``."""
    has_pub = "pub_date" in obs_df.columns
    has_src = "source_ref" in obs_df.columns
    select_exprs: list[pl.Expr] = [
        normalize_cik_expr("cik").alias("cik"),
        strip_sentinel_expr("kind").str.to_lowercase().alias("kind"),
        strip_sentinel_expr("value").str.to_uppercase().alias("value"),
        pl.col("observed_on").cast(pl.Date).alias("observed_on"),
    ]
    if has_pub:
        select_exprs.append(pl.col("pub_date").cast(pl.Date).alias("pub_date"))
    elif has_src:
        select_exprs.append(_observation_pub_date_expr("observed_on", "source_ref").alias("pub_date"))
    else:
        select_exprs.append(pl.col("observed_on").cast(pl.Date).alias("pub_date"))
    return obs_df.select(select_exprs).filter(
        pl.col("cik").is_not_null() & pl.col("observed_on").is_not_null()
    )


def _build_cik_name_signatures(
    obs_as_of: pl.DataFrame,
) -> dict[str, tuple[frozenset[str], frozenset[str], frozenset[str]]]:
    """Build per-CIK causal name signatures strictly from contemporaneous ``kind == 'name'`` filings.

    XBRL ``former_name`` records are omitted so historical name-change dates disclosed in
    later same-year filings cannot enter earlier quarter-start name lookups.
    """
    name_rows = (
        obs_as_of.filter((pl.col("kind") == "name") & pl.col("value").is_not_null())
        .select("cik", "value")
        .unique()
    )
    word_acc: dict[str, set[str]] = {}
    pref_acc: dict[str, set[str]] = {}
    acr_acc: dict[str, set[str]] = {}
    for cik, val in name_rows.iter_rows():
        w, p, a = _extract_name_signature(val)
        if not w:
            continue
        if cik not in word_acc:
            word_acc[cik] = set(w)
            pref_acc[cik] = set(p)
            acr_acc[cik] = set(a)
        else:
            word_acc[cik].update(w)
            pref_acc[cik].update(p)
            acr_acc[cik].update(a)
    return {
        c: (frozenset(word_acc[c]), frozenset(pref_acc[c]), frozenset(acr_acc[c]))
        for c in word_acc
    }


def build_causal_bridge_as_of(
    as_of_date: date,
    observations: pl.DataFrame | None = None,
    cusip_map: pl.DataFrame | None = None,
    secmaster_dir: Path | None = None,
    tolerance_days: int = DEFAULT_TOLERANCE_DAYS,
) -> DatedIssuerBridge:
    """Build a strictly causal issuer bridge using ONLY evidence published ``<= as_of_date``.

    Publication-date & causality guarantees:
    1. Every observation must satisfy BOTH ``observed_on <= as_of_date`` AND
       ``pub_date <= as_of_date`` (where any filing whose SEC accession year in
       ``source_ref`` exceeds ``observed_on.year`` gets conservative ``pub_date = Dec 31``
       of the accession year). XBRL ``former_name`` records carry historical name-change
       dates and are **excluded** from ``cik_life`` filing-activity dates.
    2. Ticker spans extend ``eff_valid_to`` to ``cik_max_date`` ONLY if no other CIK has
       observed that ticker later by ``as_of_date`` AND the CIK itself has not transitioned
       to a successor ticker (preventing retired tickers like Eversource ``NU -> ES`` from
       staying open and colliding with later reusers like Nu Holdings).
    3. From ``cusip_map``, ONLY ``(cusip, ticker, first_seen)`` rows whose conservative
       SEC FTD publication date satisfies ``ftd_pub_date <= as_of_date`` (first half of
       month ``M`` -> 5th of ``M+1``; second half -> 20th of ``M+1``) and standard ticker
       shape ``^[A-Z]{1,5}$`` are read. Full-history columns (``last_seen``, ``observations``,
       ``cik``, ``match_method``, ``match_confidence``, ``looks_like_fund``, ``issuer_name``)
       are NEVER accessed.
    4. Within each CUSIP, an older ticker is causally superseded once a newer ticker for
       that CUSIP has been published (``cm_superseded_on = next(first_seen)``), preventing
       retired fund/stock tickers (e.g. SPDR ``78468R101`` ``SST -> SPTS``) from colliding
       with later issuers reusing that ticker (e.g. System1 ``SST``).
    5. ``cm_t2`` is intentionally empty, Tier 3 ``c6_spans`` is derived strictly from
       non-superseded causal ``cm_t1``, and ``cik_names`` carries causal SEC name
       signatures for security-identity verification.
    """
    _validate_tolerance(tolerance_days)

    base_dir = Path(secmaster_dir) if secmaster_dir is not None else ZIPLIME_SECMASTER_DIR
    obs_df = (
        observations
        if observations is not None
        else load_secmaster_observations(secmaster_dir=base_dir)
    )
    cm_df = (
        cusip_map
        if cusip_map is not None
        else pl.read_parquet(base_dir / "data" / "cusip_map" / "*.parquet")
    )

    tol = pl.duration(days=tolerance_days)
    cutoff_lit = pl.lit(as_of_date, dtype=pl.Date)

    # 1. Strictly causal contemporaneous observations <= as_of_date (omit `former_name` entirely)
    obs_as_of = _normalize_observations_frame(obs_df).filter(
        (pl.col("kind") != "former_name")
        & (pl.col("observed_on") <= cutoff_lit)
        & (pl.col("pub_date") <= cutoff_lit)
    )

    cik_life = obs_as_of.group_by("cik").agg(
        pl.col("observed_on").min().alias("cik_min_date"),
        pl.col("observed_on").max().alias("cik_max_date"),
    )

    cik_names = _build_cik_name_signatures(obs_as_of)

    tkr_base = (
        obs_as_of.filter((pl.col("kind") == "ticker") & pl.col("value").is_not_null())
        .group_by(["cik", "value"])
        .agg(
            pl.col("observed_on").min().alias("valid_from"),
            pl.col("observed_on").max().alias("valid_to"),
            pl.len().cast(pl.Int64).alias("observations"),
        )
        .rename({"value": "ticker"})
        .join(cik_life, on="cik", how="left")
    )

    # Extend active filer's `eff_valid_to` to `cik_max_date` (still <= as_of_date) ONLY if:
    # (a) no other CIK has taken over `ticker` strictly after `valid_to`, AND
    # (b) this CIK has not started a successor ticker (>= 2 obs) strictly after `valid_to`.
    if tkr_base.height > 0:
        tkr_spans = (
            tkr_base.with_columns(
                pl.col("valid_to").max().over("ticker").alias("_ticker_latest_to"),
                pl.when(pl.col("observations") >= 2)
                .then(pl.col("valid_from"))
                .otherwise(None)
                .max()
                .over("cik")
                .alias("_cik_latest_tkr_from"),
            )
            .with_columns(
                pl.when(
                    (pl.col("valid_to") == pl.col("_ticker_latest_to"))
                    & (
                        pl.col("_cik_latest_tkr_from").is_null()
                        | (pl.col("_cik_latest_tkr_from") <= pl.col("valid_to"))
                    )
                )
                .then(pl.max_horizontal("valid_to", "cik_max_date"))
                .otherwise(pl.col("valid_to"))
                .alias("eff_valid_to")
            )
            .select(
                "ticker",
                "cik",
                "valid_from",
                "valid_to",
                "eff_valid_to",
                "observations",
            )
        )
    else:
        tkr_spans = pl.DataFrame(
            schema={
                "ticker": pl.String,
                "cik": pl.String,
                "valid_from": pl.Date,
                "valid_to": pl.Date,
                "eff_valid_to": pl.Date,
                "observations": pl.Int64,
            }
        )

    # 2. Strictly causal cusip_map slice: ONLY (cusip, ticker, first_seen) with
    #    conservative SEC FTD publication date <= as_of_date, plus causal superseding.
    cm_causal = (
        cm_df.select(
            _clean_cusip_expr("cusip").alias("cusip"),
            _clean_ticker_expr("ticker").alias("ticker"),
            pl.col("first_seen").cast(pl.Date).alias("first_seen"),
        )
        .filter(
            pl.col("cusip").is_not_null()
            & pl.col("ticker").is_not_null()
            & pl.col("ticker").str.contains(_STD_TICKER_REGEX)
            & pl.col("first_seen").is_not_null()
        )
        .with_columns(ftd_published_date_expr("first_seen").alias("ftd_pub_date"))
        .filter(pl.col("ftd_pub_date") <= cutoff_lit)
        .group_by(["cusip", "ticker"])
        .agg(
            pl.col("first_seen").min().alias("first_seen"),
            pl.col("ftd_pub_date").min().alias("ftd_pub_date"),
        )
        .sort(["cusip", "first_seen", "ticker"])
        .with_columns(
            pl.col("first_seen").shift(-1).over("cusip").alias("cm_superseded_on"),
            pl.lit(None, dtype=pl.Date).alias("last_seen"),
            pl.lit(None, dtype=pl.String).alias("cm_cik"),
            pl.lit(0, dtype=pl.Int64).alias("observations"),
        )
    )

    # 3. Causal Tier 1: (cusip, ticker, ftd_pub_date <= as_of_date) x causal tkr_spans
    #    Reject pairs where a superseded ticker ended before the candidate CIK even began.
    cm_t1 = (
        cm_causal.join(tkr_spans, on="ticker", how="inner", suffix="_id")
        .filter(
            (pl.col("first_seen") <= pl.col("eff_valid_to") + tol)
            & (
                pl.col("cm_superseded_on").is_null()
                | (pl.col("valid_from") <= pl.col("cm_superseded_on") + tol)
            )
        )
    )

    # 4. Tier 2 is intentionally empty (cusip_map.cik/match_confidence are full-history)
    cm_t2 = pl.DataFrame(
        schema={
            "cusip": pl.String,
            "cusip6": pl.String,
            "cik": pl.String,
            "conf_rank": pl.Int8,
            "observations": pl.Int64,
            "looks_like_fund": pl.Boolean,
            "eff_from": pl.Date,
            "eff_to": pl.Date,
        }
    )

    # 5. Causal Tier 3: cusip6 inheritance derived strictly from non-superseded causal cm_t1
    if cm_t1.height > 0:
        c6_spans = (
            cm_t1.filter(pl.col("cm_superseded_on").is_null())
            .with_columns(_clean_cusip6_expr(pl.col("cusip")).alias("cusip6"))
            .filter(pl.col("cusip6").is_not_null())
            .group_by(["cusip6", "cik"])
            .agg(
                pl.max_horizontal(
                    pl.col("ftd_pub_date").min(), pl.col("valid_from").min()
                ).alias("eff_from"),
                pl.col("eff_valid_to").max().alias("eff_to"),
            )
        )
    else:
        c6_spans = pl.DataFrame(
            schema={
                "cusip6": pl.String,
                "cik": pl.String,
                "eff_from": pl.Date,
                "eff_to": pl.Date,
            }
        )

    return DatedIssuerBridge(
        cm_t1=cm_t1,
        cm_t2=cm_t2,
        c6_spans=c6_spans,
        tkr_spans=tkr_spans,
        tolerance_days=tolerance_days,
        as_of_date=as_of_date,
        cik_names=cik_names,
    )


def build_lei_fallback_map(resolved_holdings: pl.DataFrame) -> pl.DataFrame:
    """Build an unambiguous, date-gated ``issuer_lei -> issuer_cik`` map from Tier 1/2 holdings.

    Retains only clean, non-sentinel ``issuer_lei`` values that map to **exactly 1** distinct
    10-digit ``issuer_cik`` across high-confidence Tier 1/2 resolutions. If ``issuer_link_tier``
    is present on ``resolved_holdings``, rows outside Tier 1 and Tier 2 are excluded.
    When ``filed_date`` is present on ``resolved_holdings``, also records ``earliest_filed_date``
    so Tier 5 lookups never use an LEI-to-CIK association first established in a later filing.
    """
    empty = pl.DataFrame(
        schema={
            "issuer_lei": pl.String,
            "issuer_cik": pl.String,
            "earliest_filed_date": pl.Date,
        }
    )
    if (
        resolved_holdings.height == 0
        or "issuer_lei" not in resolved_holdings.columns
        or "issuer_cik" not in resolved_holdings.columns
    ):
        return empty

    df = resolved_holdings
    if "issuer_link_tier" in df.columns:
        df = df.filter(pl.col("issuer_link_tier").is_in(_TIER12_NAMES))

    if df.height == 0:
        return empty

    filed_expr = (
        pl.col("filed_date").cast(pl.Date).alias("_filed_date")
        if "filed_date" in df.columns
        else pl.lit(None, dtype=pl.Date).alias("_filed_date")
    )

    return (
        df.select(
            _clean_lei_expr("issuer_lei").alias("issuer_lei"),
            normalize_cik_expr("issuer_cik").alias("issuer_cik"),
            filed_expr,
        )
        .filter(pl.col("issuer_lei").is_not_null() & pl.col("issuer_cik").is_not_null())
        .group_by("issuer_lei")
        .agg(
            pl.col("issuer_cik").n_unique().alias("_n_ciks"),
            pl.col("issuer_cik").first().alias("issuer_cik"),
            pl.col("_filed_date").min().cast(pl.Date).alias("earliest_filed_date"),
        )
        .filter(pl.col("_n_ciks") == 1)
        .select("issuer_lei", "issuer_cik", "earliest_filed_date")
        .sort("issuer_lei")
    )


def _filter_name_compatible(
    cand: pl.DataFrame,
    cik_names: dict[str, tuple[frozenset[str], frozenset[str], frozenset[str]]] | None,
    cik_col: str,
    require_expr: pl.Expr,
    disallow_acronym_on_fund: bool = True,
) -> pl.DataFrame:
    """Filter out candidate matches where ``require_expr`` holds and holding/CIK names conflict.

    When ``disallow_acronym_on_fund=True`` and ``_is_fund_holding`` is present, registered-fund
    / ETF holdings never pass on acronym-only matches.
    """
    if cik_names is None or cand.height == 0 or "_issuer_name" not in cand.columns:
        return cand
    has_fund_flag = "_is_fund_holding" in cand.columns
    sel_cols = ["_issuer_name", cik_col, "_is_fund_holding"] if has_fund_flag else ["_issuer_name", cik_col]
    to_check = (
        cand.filter(require_expr & pl.col("_issuer_name").is_not_null())
        .select(sel_cols)
        .unique()
    )
    if to_check.height == 0:
        return cand
    bad_names: list[str] = []
    bad_ciks: list[str] = []
    bad_funds: list[bool] = []
    for row in to_check.iter_rows():
        h_name = row[0]
        c_cik = row[1]
        is_fund = bool(row[2]) if has_fund_flag else False
        sig = cik_names.get(c_cik)
        if sig is not None:
            allow_acr = not (disallow_acronym_on_fund and is_fund)
            if not _names_compatible(h_name, sig[0], sig[1], sig[2], allow_acronym=allow_acr):
                bad_names.append(h_name)
                bad_ciks.append(c_cik)
                bad_funds.append(is_fund)
    if not bad_names:
        return cand
    if has_fund_flag:
        bad_df = pl.DataFrame(
            {
                "_issuer_name": bad_names,
                cik_col: bad_ciks,
                "_is_fund_holding": bad_funds,
                "_name_mismatch": [True] * len(bad_names),
            }
        )
        join_cols = ["_issuer_name", cik_col, "_is_fund_holding"]
    else:
        bad_df = pl.DataFrame(
            {
                "_issuer_name": bad_names,
                cik_col: bad_ciks,
                "_name_mismatch": [True] * len(bad_names),
            }
        )
        join_cols = ["_issuer_name", cik_col]
    return (
        cand.join(bad_df, on=join_cols, how="left")
        .filter(~(require_expr & pl.col("_name_mismatch").fill_null(False)))
        .drop("_name_mismatch")
    )


def _empty_matches() -> pl.DataFrame:
    return pl.DataFrame(
        schema={
            "_rid": pl.UInt32,
            "_resolved_cik": pl.String,
            "_resolved_tier": pl.String,
        }
    )


def resolve_holdings_issuers(
    holdings: pl.DataFrame,
    bridge: DatedIssuerBridge,
    tolerance_days: int = DEFAULT_TOLERANCE_DAYS,
    lei_fallback: pl.DataFrame | None = None,
    strict_causal_evidence: bool = False,
) -> pl.DataFrame:
    """Resolve holdings rows to dated 10-digit ``issuer_cik`` via the 5-tier waterfall.

    Tiers (evaluated strictly in order on still-unresolved rows):
    1. ``tier1_cusip_ticker_dated``: ``cusip`` via ``bridge.cm_t1`` bounded by both
       ``[valid_from - tol, valid_to + tol]`` and ``[first_seen - tol, last_seen + tol]``.
    2. ``tier2_cusip_direct_dated``: ``cusip`` via ``bridge.cm_t2`` bounded by
       ``[eff_from - tol, eff_to + tol]``.
    3. ``tier3_cusip6_dated``: 6-char CUSIP prefix via ``bridge.c6_spans`` bounded by
       ``±tol``, only when exactly 1 unique CIK is active on ``report_date``.
    4. ``tier4_ticker_dated``: clean holding ``ticker`` (when column exists) via
       ``bridge.tkr_spans`` bounded by ``±tol``, preferring ``exact_in_span`` and accepting
       only an unambiguous CIK or a clearly dominant span (``>= 2x`` observations).
    5. ``tier5_lei_fallback``: optional clean unambiguous ``lei_fallback`` lookup on
       ``issuer_lei`` (when column exists), gated by ``earliest_filed_date <= filed_date``.

    When ``strict_causal_evidence=True`` (and ``filed_date`` is present on ``holdings``),
    every tier additionally requires that the supporting security-master span had already
    begun on or before ``filed_date`` (``valid_from <= filed_date``, ``first_seen <= filed_date``,
    ``eff_from <= filed_date``), preventing any post-filing identifier evidence from entering
    strict quarter-start tables.

    Overwrites any pre-existing ``issuer_cik`` / ``issuer_link_tier`` columns (never using
    ZipLime's static ``holdings.issuer_cik``), drops temporary working columns, and enforces
    zero join fan-out (``out.height == holdings.height``).
    """
    _validate_tolerance(tolerance_days)
    if "report_date" not in holdings.columns:
        raise ValueError("holdings DataFrame must contain a 'report_date' column")

    if holdings.height == 0:
        return holdings.with_columns(
            pl.lit(None, dtype=pl.String).alias("issuer_cik"),
            pl.lit(None, dtype=pl.String).alias("issuer_link_tier"),
        )

    tol = pl.duration(days=tolerance_days)

    has_cusip = "cusip" in holdings.columns
    has_ticker = "ticker" in holdings.columns
    has_lei = "issuer_lei" in holdings.columns
    has_filed_date = "filed_date" in holdings.columns
    has_issuer_name = "issuer_name" in holdings.columns
    has_issuer_cat = "issuer_category" in holdings.columns

    rid_col = "_rid"
    if rid_col in holdings.columns:
        rid_col = "__nport_issuer_link_rid"

    cusip_expr = _clean_cusip_expr("cusip") if has_cusip else pl.lit(None, dtype=pl.String)
    ticker_expr = _clean_ticker_expr("ticker") if has_ticker else pl.lit(None, dtype=pl.String)
    lei_expr = _clean_lei_expr("issuer_lei") if has_lei else pl.lit(None, dtype=pl.String)
    filed_date_expr = (
        pl.col("filed_date").cast(pl.Date) if has_filed_date else pl.lit(None, dtype=pl.Date)
    )
    issuer_name_expr = (
        strip_sentinel_expr("issuer_name")
        if has_issuer_name
        else pl.lit(None, dtype=pl.String)
    )
    issuer_cat_expr = (
        strip_sentinel_expr("issuer_category").str.to_uppercase()
        if has_issuer_cat
        else pl.lit(None, dtype=pl.String)
    )
    is_fund_holding_expr = (
        (issuer_cat_expr == "RF").fill_null(False)
        | issuer_name_expr.str.contains(_FUND_NAME_REGEX).fill_null(False)
    )

    work = holdings.with_row_index(rid_col).select(
        pl.col(rid_col).alias("_rid"),
        pl.col("report_date").cast(pl.Date).alias("_report_date"),
        filed_date_expr.alias("_filed_date"),
        cusip_expr.alias("_clean_cusip"),
        _clean_cusip6_expr(cusip_expr).alias("_clean_cusip6"),
        ticker_expr.alias("_clean_ticker"),
        lei_expr.alias("_clean_lei"),
        issuer_name_expr.alias("_issuer_name"),
        is_fund_holding_expr.alias("_is_fund_holding"),
    )

    unresolved = work
    matched_parts: list[pl.DataFrame] = []

    enforce_causal = (strict_causal_evidence or bridge.as_of_date is not None) and has_filed_date
    as_of_lit = (
        pl.lit(bridge.as_of_date, dtype=pl.Date) if bridge.as_of_date is not None else None
    )
    cik_names = bridge.cik_names

    # Tier 1: dated cusip_map x identifiers(kind="ticker")
    if bridge.cm_t1.height > 0:
        t1_input = unresolved.filter(
            pl.col("_clean_cusip").is_not_null() & pl.col("_report_date").is_not_null()
        )
        if t1_input.height > 0:
            has_ftd_pub = "ftd_pub_date" in bridge.cm_t1.columns
            has_superseded = "cm_superseded_on" in bridge.cm_t1.columns
            t1_eff_to = (
                pl.col("eff_valid_to")
                if "eff_valid_to" in bridge.cm_t1.columns
                else pl.col("valid_to")
            )
            t1_cond = (
                (pl.col("valid_from") - tol <= pl.col("_report_date"))
                & (pl.col("_report_date") <= t1_eff_to + tol)
                & (pl.col("first_seen") - tol <= pl.col("_report_date"))
                & (
                    pl.col("last_seen").is_null()
                    | (pl.col("_report_date") <= pl.col("last_seen") + tol)
                )
            )
            if has_superseded:
                t1_cond = t1_cond & (
                    pl.col("cm_superseded_on").is_null()
                    | (pl.col("_report_date") < pl.col("cm_superseded_on"))
                )
            if enforce_causal:
                cm_pub_col = pl.col("ftd_pub_date") if has_ftd_pub else pl.col("first_seen")
                t1_cond = (
                    t1_cond
                    & pl.col("_filed_date").is_not_null()
                    & (pl.col("valid_from") <= pl.col("_filed_date"))
                    & (cm_pub_col <= pl.col("_filed_date"))
                )
                if as_of_lit is not None:
                    t1_cond = t1_cond & (pl.col("_filed_date") <= as_of_lit)
            t1_cand = (
                t1_input.select(
                    "_rid",
                    "_clean_cusip",
                    "_report_date",
                    "_filed_date",
                    "_issuer_name",
                    "_is_fund_holding",
                )
                .join(bridge.cm_t1, left_on="_clean_cusip", right_on="cusip", how="inner")
                .filter(t1_cond)
            )
            if cik_names is not None and t1_cand.height > 0:
                reused_ticker_guard = pl.col("_is_fund_holding") | (
                    pl.col("first_seen") < pl.col("valid_from") - pl.duration(days=180)
                )
                t1_cand = _filter_name_compatible(
                    t1_cand, cik_names=cik_names, cik_col="cik", require_expr=reused_ticker_guard
                )
            if t1_cand.height > 0:
                t1_ranked = t1_cand.with_columns(
                    (
                        (pl.col("valid_from") <= pl.col("_report_date"))
                        & (pl.col("_report_date") <= pl.col("valid_to"))
                    ).alias("_exact_in_span"),
                    (
                        (pl.col("valid_from") <= pl.col("_report_date"))
                        & (pl.col("_report_date") <= t1_eff_to)
                    ).alias("_exact_in_eff_span"),
                    (pl.col("cik") == pl.col("cm_cik")).fill_null(False).alias("_matches_cm_cik"),
                )
                if bridge.as_of_date is not None:
                    t1_sorted = t1_ranked.sort(
                        [
                            "_exact_in_eff_span",
                            "observations_id",
                            "_exact_in_span",
                            "valid_to",
                            "cik",
                        ],
                        descending=[True, True, True, True, False],
                    )
                else:
                    t1_sorted = t1_ranked.sort(
                        [
                            "_exact_in_span",
                            "_exact_in_eff_span",
                            "_matches_cm_cik",
                            "observations_id",
                            "valid_to",
                            "cik",
                        ],
                        descending=[True, True, True, True, True, False],
                    )
                m1 = (
                    t1_sorted.unique(subset=["_rid"], keep="first")
                    .select(
                        "_rid",
                        pl.col("cik").cast(pl.String).alias("_resolved_cik"),
                        pl.lit(TIER_1_CUSIP_TICKER_DATED, dtype=pl.String).alias("_resolved_tier"),
                    )
                )
                if m1.height > 0:
                    matched_parts.append(m1)
                    unresolved = unresolved.join(m1.select("_rid"), on="_rid", how="anti")

    # Tier 2: cusip_map direct high/medium CIK bounded by intersection with CIK lifespan
    if unresolved.height > 0 and bridge.cm_t2.height > 0:
        t2_input = unresolved.filter(
            pl.col("_clean_cusip").is_not_null() & pl.col("_report_date").is_not_null()
        )
        if t2_input.height > 0:
            t2_cond = (
                (pl.col("eff_from") - tol <= pl.col("_report_date"))
                & (pl.col("_report_date") <= pl.col("eff_to") + tol)
            )
            if enforce_causal:
                t2_cond = (
                    t2_cond
                    & pl.col("_filed_date").is_not_null()
                    & (pl.col("eff_from") <= pl.col("_filed_date"))
                )
                if as_of_lit is not None:
                    t2_cond = t2_cond & (pl.col("_filed_date") <= as_of_lit)
            m2 = (
                t2_input.select("_rid", "_clean_cusip", "_report_date", "_filed_date")
                .join(bridge.cm_t2, left_on="_clean_cusip", right_on="cusip", how="inner")
                .filter(t2_cond)
                .sort(["conf_rank", "observations", "cik"], descending=[False, True, False])
                .unique(subset=["_rid"], keep="first")
                .select(
                    "_rid",
                    pl.col("cik").cast(pl.String).alias("_resolved_cik"),
                    pl.lit(TIER_2_CUSIP_DIRECT_DATED, dtype=pl.String).alias("_resolved_tier"),
                )
            )
            if m2.height > 0:
                matched_parts.append(m2)
                unresolved = unresolved.join(m2.select("_rid"), on="_rid", how="anti")

    # Tier 3: unambiguous dated cusip6 inheritance (non-fund, strictly 1 active CIK)
    if unresolved.height > 0 and bridge.c6_spans.height > 0:
        t3_input = unresolved.filter(
            pl.col("_clean_cusip6").is_not_null() & pl.col("_report_date").is_not_null()
        )
        if t3_input.height > 0:
            t3_cond = (
                (pl.col("eff_from") - tol <= pl.col("_report_date"))
                & (pl.col("_report_date") <= pl.col("eff_to") + tol)
            )
            if enforce_causal:
                t3_cond = (
                    t3_cond
                    & pl.col("_filed_date").is_not_null()
                    & (pl.col("eff_from") <= pl.col("_filed_date"))
                )
                if as_of_lit is not None:
                    # Never allow registered-fund / ETF holdings to inherit a CIK via fund-family cusip6
                    t3_cond = (
                        t3_cond
                        & (pl.col("_filed_date") <= as_of_lit)
                        & (~pl.col("_is_fund_holding"))
                    )
            t3_cand = (
                t3_input.select(
                    "_rid",
                    "_clean_cusip6",
                    "_report_date",
                    "_filed_date",
                    "_issuer_name",
                    "_is_fund_holding",
                )
                .join(bridge.c6_spans, left_on="_clean_cusip6", right_on="cusip6", how="inner")
                .filter(t3_cond)
            )
            if cik_names is not None and t3_cand.height > 0:
                # Guard ALL causal cusip6 inheritances against fund-family/cross-issuer collisions
                t3_cand = _filter_name_compatible(
                    t3_cand, cik_names=cik_names, cik_col="cik", require_expr=pl.lit(True)
                )
            if t3_cand.height > 0:
                m3 = (
                    t3_cand.with_columns(pl.col("cik").n_unique().over("_rid").alias("_n_ciks"))
                    .filter(pl.col("_n_ciks") == 1)
                    .unique(subset=["_rid"], keep="first")
                    .select(
                        "_rid",
                        pl.col("cik").cast(pl.String).alias("_resolved_cik"),
                        pl.lit(TIER_3_CUSIP6_DATED, dtype=pl.String).alias("_resolved_tier"),
                    )
                )
                if m3.height > 0:
                    matched_parts.append(m3)
                    unresolved = unresolved.join(m3.select("_rid"), on="_rid", how="anti")

    # Tier 4: dated holding-ticker fallback (prefer exact_in_span, accept unambiguous or dominant)
    if unresolved.height > 0 and has_ticker and bridge.tkr_spans.height > 0:
        t4_input = unresolved.filter(
            pl.col("_clean_ticker").is_not_null() & pl.col("_report_date").is_not_null()
        )
        if t4_input.height > 0:
            t4_eff_to = (
                pl.col("eff_valid_to")
                if "eff_valid_to" in bridge.tkr_spans.columns
                else pl.col("valid_to")
            )
            t4_cond = (
                (pl.col("valid_from") - tol <= pl.col("_report_date"))
                & (pl.col("_report_date") <= t4_eff_to + tol)
            )
            if enforce_causal:
                t4_cond = (
                    t4_cond
                    & pl.col("_filed_date").is_not_null()
                    & (pl.col("valid_from") <= pl.col("_filed_date"))
                )
                if as_of_lit is not None:
                    t4_cond = t4_cond & (pl.col("_filed_date") <= as_of_lit)
            t4_joined = (
                t4_input.select(
                    "_rid",
                    "_clean_ticker",
                    "_report_date",
                    "_filed_date",
                    "_issuer_name",
                    "_is_fund_holding",
                )
                .join(bridge.tkr_spans, left_on="_clean_ticker", right_on="ticker", how="inner")
                .filter(t4_cond)
            )
            if cik_names is not None and t4_joined.height > 0:
                t4_joined = _filter_name_compatible(
                    t4_joined,
                    cik_names=cik_names,
                    cik_col="cik",
                    require_expr=pl.col("_is_fund_holding"),
                )
            if t4_joined.height > 0:
                t4_cand = (
                    t4_joined.with_columns(
                        (
                            (pl.col("valid_from") <= pl.col("_report_date"))
                            & (pl.col("_report_date") <= t4_eff_to)
                        ).alias("_exact_in_span")
                    )
                    .filter(
                        pl.col("_exact_in_span") == pl.col("_exact_in_span").max().over("_rid")
                    )
                    .group_by(["_rid", "cik"])
                    .agg(pl.col("observations").max().alias("observations"))
                    .sort(["_rid", "observations", "cik"], descending=[False, True, False])
                    .group_by("_rid")
                    .agg(
                        pl.col("cik").first().alias("_top_cik"),
                        pl.len().alias("_n_ciks"),
                        pl.col("observations").first().alias("_top_obs"),
                        pl.col("observations").get(1, null_on_oob=True).alias("_second_obs"),
                    )
                    .filter(
                        (pl.col("_n_ciks") == 1)
                        | (
                            (pl.col("_top_obs") > 0)
                            & (pl.col("_top_obs") >= 2 * pl.col("_second_obs"))
                        )
                    )
                    .select(
                        "_rid",
                        pl.col("_top_cik").cast(pl.String).alias("_resolved_cik"),
                        pl.lit(TIER_4_TICKER_DATED, dtype=pl.String).alias("_resolved_tier"),
                    )
                )
                if t4_cand.height > 0:
                    matched_parts.append(t4_cand)
                    unresolved = unresolved.join(t4_cand.select("_rid"), on="_rid", how="anti")

    # Tier 5: optional unambiguous, date-gated issuer_lei fallback (e.g., CUSIP-less CVR/escrow)
    if (
        unresolved.height > 0
        and has_lei
        and lei_fallback is not None
        and lei_fallback.height > 0
    ):
        map_earliest_expr = (
            pl.col("earliest_filed_date").cast(pl.Date).alias("_map_earliest_filed")
            if "earliest_filed_date" in lei_fallback.columns
            else pl.lit(None, dtype=pl.Date).alias("_map_earliest_filed")
        )
        clean_lei_map = (
            lei_fallback.select(
                _clean_lei_expr("issuer_lei").alias("_map_lei"),
                normalize_cik_expr("issuer_cik").alias("_map_cik"),
                map_earliest_expr,
            )
            .filter(pl.col("_map_lei").is_not_null() & pl.col("_map_cik").is_not_null())
            .group_by("_map_lei")
            .agg(
                pl.col("_map_cik").n_unique().alias("_n_ciks"),
                pl.col("_map_cik").first().alias("_map_cik"),
                pl.col("_map_earliest_filed").min().cast(pl.Date).alias("_map_earliest_filed"),
            )
            .filter(pl.col("_n_ciks") == 1)
            .select("_map_lei", "_map_cik", "_map_earliest_filed")
        )
        t5_input = unresolved.filter(pl.col("_clean_lei").is_not_null())
        if clean_lei_map.height > 0 and t5_input.height > 0:
            t5_cond = (
                pl.col("_map_earliest_filed").is_null()
                | pl.col("_filed_date").is_null()
                | (pl.col("_map_earliest_filed") <= pl.col("_filed_date"))
            )
            if as_of_lit is not None and has_filed_date:
                t5_cond = (
                    t5_cond
                    & pl.col("_filed_date").is_not_null()
                    & (pl.col("_filed_date") <= as_of_lit)
                )
            t5_cand = (
                t5_input.select(
                    "_rid", "_clean_lei", "_filed_date", "_issuer_name", "_is_fund_holding"
                )
                .join(clean_lei_map, left_on="_clean_lei", right_on="_map_lei", how="inner")
                .filter(t5_cond)
            )
            if cik_names is not None and t5_cand.height > 0:
                t5_cand = _filter_name_compatible(
                    t5_cand,
                    cik_names=cik_names,
                    cik_col="_map_cik",
                    require_expr=pl.col("_is_fund_holding"),
                )
            if t5_cand.height > 0:
                m5 = t5_cand.select(
                    "_rid",
                    pl.col("_map_cik").cast(pl.String).alias("_resolved_cik"),
                    pl.lit(TIER_5_LEI_FALLBACK, dtype=pl.String).alias("_resolved_tier"),
                )
                matched_parts.append(m5)

    all_matches = pl.concat(matched_parts, how="vertical") if matched_parts else _empty_matches()

    out = (
        holdings.with_row_index(rid_col)
        .join(all_matches, left_on=rid_col, right_on="_rid", how="left")
        .with_columns(
            pl.col("_resolved_cik").cast(pl.String).alias("issuer_cik"),
            pl.col("_resolved_tier").cast(pl.String).alias("issuer_link_tier"),
        )
        .drop([rid_col, "_resolved_cik", "_resolved_tier"])
    )

    assert out.height == holdings.height, (
        f"Join fan-out detected in resolve_holdings_issuers: {holdings.height} -> {out.height}"
    )
    return out


def resolve_holdings_issuers_by_quarter(
    holdings: pl.DataFrame,
    quarter_accessions: pl.DataFrame,
    quarters: list[dict[str, Any]],
    observations: pl.DataFrame | None = None,
    cusip_map: pl.DataFrame | None = None,
    secmaster_dir: Path | None = None,
    tolerance_days: int = DEFAULT_TOLERANCE_DAYS,
) -> pl.DataFrame:
    """Resolve holdings strictly causally per quarter using ONLY evidence published ``<= q_start``.

    For each quarter ``q`` (in chronological order, with cutoff ``T = q_start``):
    1. Builds ``bridge_q = build_causal_bridge_as_of(q_start, ...)`` using exclusively
       observations with ``observed_on <= q_start`` & ``pub_date <= q_start`` (excluding
       historical ``former_name`` dates from filing activity) and ``cusip_map`` rows with
       conservative SEC FTD publication date ``ftd_pub_date(first_seen) <= q_start``.
    2. Builds ``lei_map_q`` exclusively from Tier 1 resolutions of U.S. ``EC`` holdings
       belonging to ``quarter_accessions`` in quarters ``<= q`` with
       ``filed_date <= q_start`` — so later LEI conflicts or post-cutoff filings can
       neither create nor erase earlier quarter-start matches.
    3. Resolves quarter ``q``'s U.S. ``EC`` holdings with ``(bridge_q, lei_map_q)`` and
       emits all holdings rows for quarter ``q`` tagged with ``quarter = q["quarter"]``.

    Returns a DataFrame with an added leading ``quarter`` column and resolved
    ``issuer_cik`` / ``issuer_link_tier`` columns.
    """
    _validate_tolerance(tolerance_days)
    base_dir = Path(secmaster_dir) if secmaster_dir is not None else ZIPLIME_SECMASTER_DIR

    obs_df = (
        observations
        if observations is not None
        else load_secmaster_observations(secmaster_dir=base_dir)
    )
    cm_df = (
        cusip_map
        if cusip_map is not None
        else pl.read_parquet(base_dir / "data" / "cusip_map" / "*.parquet")
    )

    # Pre-normalize observations (including pub_date) and cusip_map once outside the loop
    obs_clean = _normalize_observations_frame(obs_df)
    cm_clean = (
        cm_df.select(
            _clean_cusip_expr("cusip").alias("cusip"),
            _clean_ticker_expr("ticker").alias("ticker"),
            pl.col("first_seen").cast(pl.Date).alias("first_seen"),
        )
        .filter(
            pl.col("cusip").is_not_null()
            & pl.col("ticker").is_not_null()
            & pl.col("ticker").str.contains(_STD_TICKER_REGEX)
            & pl.col("first_seen").is_not_null()
        )
    )

    base_holdings = holdings.drop(
        [c for c in ("issuer_cik", "issuer_link_tier") if c in holdings.columns]
    )
    us_ec_mask = (
        (pl.col("asset_category") == "EC") & (pl.col("investment_country") == "US")
    ).fill_null(False)
    has_lei = "issuer_lei" in base_holdings.columns
    has_cusip = "cusip" in base_holdings.columns

    # Sort quarters chronologically by q_start so seen_accs accumulates strictly forward in time
    ordered_quarters = sorted(quarters, key=lambda spec: spec["q_start"])

    qa_clean = (
        quarter_accessions.select(
            pl.col("quarter").cast(pl.String),
            pl.col("accession_number").cast(pl.String),
        )
        .drop_nulls()
        .unique()
    )

    lei_seed_cols = ["cusip", "report_date", "filed_date", "issuer_lei"]
    if "issuer_name" in base_holdings.columns:
        lei_seed_cols.append("issuer_name")
    if "issuer_category" in base_holdings.columns:
        lei_seed_cols.append("issuer_category")

    seen_accs: set[str] = set()
    resolved_parts: list[pl.DataFrame] = []

    for spec in ordered_quarters:
        q_label: str = spec["quarter"]
        q_start: date = spec["q_start"]

        q_accs = set(
            qa_clean.filter(pl.col("quarter") == q_label)["accession_number"].to_list()
        )
        if not q_accs:
            continue
        seen_accs |= q_accs

        hq = base_holdings.filter(pl.col("accession_number").is_in(sorted(q_accs)))
        if hq.is_empty():
            continue

        bridge_q = build_causal_bridge_as_of(
            as_of_date=q_start,
            observations=obs_clean,
            cusip_map=cm_clean,
            tolerance_days=tolerance_days,
        )

        # Build strictly causal Tier 5 LEI fallback map using ONLY seen_accs (quarters <= q)
        # with filed_date <= q_start resolved under bridge_q (Tier 1 only).
        lei_map_q: pl.DataFrame | None = None
        if has_lei and has_cusip and bridge_q.cm_t1.height > 0:
            lei_seed = (
                base_holdings.filter(
                    pl.col("accession_number").is_in(sorted(seen_accs))
                    & us_ec_mask
                    & pl.col("filed_date").is_not_null()
                    & (pl.col("filed_date").cast(pl.Date) <= pl.lit(q_start, dtype=pl.Date))
                    & pl.col("issuer_lei").is_not_null()
                    & pl.col("cusip").is_not_null()
                )
                .select(lei_seed_cols)
                .unique()
            )
            if lei_seed.height > 0:
                lei_seed_res = resolve_holdings_issuers(
                    lei_seed,
                    bridge=bridge_q,
                    tolerance_days=tolerance_days,
                    lei_fallback=None,
                    strict_causal_evidence=True,
                )
                lei_map_q = build_lei_fallback_map(lei_seed_res)

        us_ec_q = hq.filter(us_ec_mask)
        non_us_ec_q = hq.filter(~us_ec_mask).with_columns(
            pl.lit(None, dtype=pl.String).alias("issuer_cik"),
            pl.lit(None, dtype=pl.String).alias("issuer_link_tier"),
        )

        us_ec_res_q = resolve_holdings_issuers(
            us_ec_q,
            bridge=bridge_q,
            tolerance_days=tolerance_days,
            lei_fallback=lei_map_q,
            strict_causal_evidence=True,
        )
        full_q = pl.concat([us_ec_res_q, non_us_ec_q], how="vertical")
        assert full_q.height == hq.height, (
            f"Row count mismatch in causal quarter {q_label}: {hq.height} -> {full_q.height}"
        )
        resolved_parts.append(
            full_q.with_columns(pl.lit(q_label, dtype=pl.String).alias("quarter")).select(
                ["quarter", *full_q.columns]
            )
        )

    if not resolved_parts:
        empty_schema = {
            "quarter": pl.String,
            **base_holdings.schema,
            "issuer_cik": pl.String,
            "issuer_link_tier": pl.String,
        }
        return pl.DataFrame(schema=empty_schema)

    return pl.concat(resolved_parts, how="vertical")
