"""Build compact, reproducible static data slices for the nport-panel web showcase.

Reads the SHA-256-verified ``v0.1.0`` Parquet outputs in ``data/panel/``, the resolved
holdings bridges in ``data/interim/``, and raw N-PORT/security-master tables in
``data/raw/``, emitting static JSON/CSV assets into ``site/data/``:

- ``aum-by-quarter.csv``: 24-quarter AUM & fund counts split by Pure N-1A ETF,
  Hybrid MF+ETF Series (Vanguard-style), N-1A Mutual Fund, UIT ETF, and quarter-start vintage.
- ``fund-meta.json`` & ``fund-series.json``: Compact metadata and 24-quarter flows,
  returns, assets, TNA reconciliation errors, and verified EDGAR accessions for all funds.
- ``sign-trap.json``: Raw un-normalized vs. sign-normalized N-PORT flows, TNA
  reconciliation errors, and #1 holding flow impact across 8 affected flagship funds
  (State Street MDY, BlackRock iShares IWF/IJH/IJR/USMV, T. Rowe Price PREIX,
  Goldman Sachs GSLC, Pacer COWZ) plus cross-panel audit totals.
- ``stock-index.json`` & ``stocks/00.json..99.json``: 6,286 issuers searchable by
  name, ticker alias, or CIK across both vintages (90-day & quarter-start).
- ``leaderboards.json``: Per-quarter top inflow/outflow stocks (% of matched holdings
  and $ USD) for both vintages.
- ``attrib/00.json..99.json``: Sharded fund-to-stock flow attribution (top 6 contributing
  passive funds + residual summary + issuer-link tier + verified registrant_cik EDGAR links)
  verified to sum to ``stock_passive_exposure`` ``passive_flow_usd``.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import shutil
import zipfile
from collections import defaultdict
from pathlib import Path
from typing import Any

import polars as pl

from nport_panel.calendar import generate_quarters
from nport_panel.clean_base import build_filings_context, clean_filings, clean_returns
from nport_panel.config import (
    INTERIM_DIR,
    PANEL_DIR,
    ZIPLIME_NPORT_DIR,
    ZIPLIME_SECMASTER_DIR,
)
from nport_panel.config import (
    ROOT_DIR as REPO_ROOT,
)
from nport_panel.dedup import dedup_flows, dedup_returns

UIT_TICKER_ALIASES: dict[str, str] = {
    "CIK:0000884394": "SPY",
    "CIK:0001067839": "QQQ",
    "CIK:0001041130": "DIA",
    "CIK:0000936958": "MDY",
}

SIGN_TRAP_FUNDS: list[tuple[str, str, str]] = [
    ("CIK:0000936958", "MDY", "2020Q1"),
    ("S000004346", "IWF", "2020Q1"),
    ("S000004307", "IJH", "2020Q1"),
    ("S000004313", "IJR", "2020Q1"),
    ("S000031838", "USMV", "2020Q2"),
    ("S000002089", "PREIX", "2020Q1"),
    ("S000048295", "GSLC", "2020Q1"),
    ("S000055466", "COWZ", "2022Q1"),
]

TIER_SHORT: dict[str, str] = {
    "tier1_cusip_secmaster": "Tier 1 (CUSIP×FTD)",
    "tier2_isin_cusip_secmaster": "Tier 2 (ISIN→CUSIP)",
    "tier3_cusip6_issuer": "Tier 3 (CUSIP6)",
    "tier4_ticker_dated": "Tier 4 (Dated Ticker)",
    "tier5_lei_fallback": "Tier 5 (Dated LEI)",
}


def _pick_display_tickers(raw_tickers: str | None, fund_uid: str, is_etf: bool, is_hybrid: bool) -> tuple[str, str]:
    """Return ``(display_ticker, all_tickers_csv)`` prioritizing ETF symbols on hybrid series."""
    if fund_uid in UIT_TICKER_ALIASES and not raw_tickers:
        tk = UIT_TICKER_ALIASES[fund_uid]
        return tk, tk
    if not raw_tickers:
        return fund_uid, ""
    parts = [p.strip().upper() for p in raw_tickers.split(",") if p.strip()]
    if fund_uid in UIT_TICKER_ALIASES and UIT_TICKER_ALIASES[fund_uid] not in parts:
        parts.insert(0, UIT_TICKER_ALIASES[fund_uid])
    if not parts:
        return fund_uid, ""
    if is_hybrid:
        # Put 2-4 letter ETF class ticker (e.g. VOO, VTI, VXF) ahead of 5-letter 'X' mutual fund classes
        etf_syms = [p for p in parts if len(p) <= 4 or not p.endswith("X")]
        mf_syms = [p for p in parts if p not in etf_syms]
        ordered = etf_syms + mf_syms
        disp = "/".join(ordered[:2])
        return disp, ",".join(ordered)
    if is_etf:
        etf_syms = [p for p in parts if len(p) <= 4] + [p for p in parts if len(p) > 4]
        return "/".join(etf_syms[:2]), ",".join(etf_syms)
    return "/".join(parts[:2]), ",".join(parts)


def _write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(obj, separators=(",", ":"), ensure_ascii=False)
    path.write_text(text, encoding="utf-8")


def _measure_sizes(out_dir: Path) -> list[tuple[str, int, int]]:
    stats: list[tuple[str, int, int]] = []
    for p in sorted(out_dir.rglob("*")):
        if p.is_file():
            raw_bytes = p.read_bytes()
            gz_bytes = gzip.compress(raw_bytes, compresslevel=9)
            stats.append((str(p.relative_to(out_dir)), len(raw_bytes), len(gz_bytes)))
    return stats


def build_aum_csv(fq_fp: pl.DataFrame, fq_rt: pl.DataFrame, out_dir: Path) -> None:
    fp_agg = (
        fq_fp.group_by("quarter")
        .agg(
            pl.col("lagged_net_assets").sum().alias("aum_usd"),
            pl.len().alias("n_funds"),
            pl.when((pl.col("fund_structure") == "N1A_ETF") & (~pl.col("is_hybrid_etf_share_class").fill_null(False)))
            .then(pl.col("lagged_net_assets"))
            .otherwise(0.0)
            .sum()
            .alias("standalone_etf_aum_usd"),
            ((pl.col("fund_structure") == "N1A_ETF") & (~pl.col("is_hybrid_etf_share_class").fill_null(False)))
            .sum()
            .alias("standalone_etf_n_funds"),
            pl.when(pl.col("is_hybrid_etf_share_class").fill_null(False))
            .then(pl.col("lagged_net_assets"))
            .otherwise(0.0)
            .sum()
            .alias("hybrid_etf_aum_usd"),
            pl.col("is_hybrid_etf_share_class").fill_null(False).sum().alias("hybrid_etf_n_funds"),
            pl.when(pl.col("fund_structure") == "N1A_ETF")
            .then(pl.col("lagged_net_assets"))
            .otherwise(0.0)
            .sum()
            .alias("n1a_etf_aum_usd"),
            pl.when(pl.col("fund_structure") == "N1A_MUTUAL_FUND")
            .then(pl.col("lagged_net_assets"))
            .otherwise(0.0)
            .sum()
            .alias("n1a_mutual_fund_aum_usd"),
            (pl.col("fund_structure") == "N1A_MUTUAL_FUND").sum().alias("n1a_mutual_fund_n_funds"),
            pl.when(pl.col("fund_structure") == "UIT_ETF")
            .then(pl.col("lagged_net_assets"))
            .otherwise(0.0)
            .sum()
            .alias("uit_etf_aum_usd"),
            (pl.col("fund_structure") == "UIT_ETF").sum().alias("uit_etf_n_funds"),
            pl.col("net_flow_q").drop_nulls().sum().alias("net_flow_usd"),
        )
        .sort("quarter")
    )
    rt_agg = (
        fq_rt.group_by("quarter")
        .agg(
            pl.col("lagged_net_assets").sum().alias("quarter_start_aum_usd"),
            pl.len().alias("quarter_start_n_funds"),
        )
        .sort("quarter")
    )
    merged = fp_agg.join(rt_agg, on="quarter", how="left").sort("quarter")

    # Verify exact decomposition
    diff = (
        merged["standalone_etf_aum_usd"]
        + merged["hybrid_etf_aum_usd"]
        + merged["n1a_mutual_fund_aum_usd"]
        + merged["uit_etf_aum_usd"]
        - merged["aum_usd"]
    ).abs().max()
    assert diff < 1.0, f"AUM decomposition mismatch: {diff}"

    lines = [
        "quarter,aum_usd,n_funds,standalone_etf_aum_usd,standalone_etf_n_funds,"
        "hybrid_etf_aum_usd,hybrid_etf_n_funds,n1a_etf_aum_usd,"
        "n1a_mutual_fund_aum_usd,n1a_mutual_fund_n_funds,uit_etf_aum_usd,uit_etf_n_funds,"
        "quarter_start_aum_usd,quarter_start_n_funds,net_flow_usd"
    ]
    for r in merged.iter_rows(named=True):
        lines.append(
            f"{r['quarter']},{r['aum_usd']:.2f},{r['n_funds']},"
            f"{r['standalone_etf_aum_usd']:.2f},{r['standalone_etf_n_funds']},"
            f"{r['hybrid_etf_aum_usd']:.2f},{r['hybrid_etf_n_funds']},"
            f"{r['n1a_etf_aum_usd']:.2f},"
            f"{r['n1a_mutual_fund_aum_usd']:.2f},{r['n1a_mutual_fund_n_funds']},"
            f"{r['uit_etf_aum_usd']:.2f},{r['uit_etf_n_funds']},"
            f"{r['quarter_start_aum_usd']:.2f},{r['quarter_start_n_funds']},"
            f"{r['net_flow_usd']:.2f}"
        )
    (out_dir / "aum-by-quarter.csv").write_text("\n".join(lines) + "\n", encoding="utf-8")


def build_stock_index_and_shards(
    se_fp: pl.DataFrame,
    se_rt: pl.DataFrame,
    secmaster_dir: Path,
    out_dir: Path,
) -> dict[str, tuple[str, str]]:
    """Build ``stock-index.json``, ``stocks/00..99.json``, and ``leaderboards.json``."""
    all_ciks = sorted(set(se_fp["issuer_cik"].to_list()) | set(se_rt["issuer_cik"].to_list()))
    cik_df = pl.DataFrame({"cik": all_ciks})

    ident = pl.read_parquet(secmaster_dir / "data" / "identifiers" / "*.parquet").join(
        cik_df, on="cik", how="semi"
    )

    # Latest display name per CIK
    names_df = (
        ident.filter(pl.col("kind") == "name")
        .sort(["cik", "is_current", "is_latest_for_filer", "rank_within_kind", "valid_to"], descending=[False, True, True, False, True])
        .unique(subset=["cik"], keep="first")
    )
    name_map: dict[str, str] = {r["cik"]: r["value"] for r in names_df.iter_rows(named=True)}

    # Ticker aliases supported by sec_company_tickers or >=2 observations
    tickers_df = (
        ident.filter(
            (pl.col("kind") == "ticker")
            & (
                pl.col("sources").fill_null("").str.contains("sec_company_tickers")
                | (pl.col("observations").fill_null(0) >= 2)
            )
        )
        .with_columns(
            (pl.col("valid_to") > pl.col("valid_from")).alias("multi_day"),
            pl.col("sources").fill_null("").str.contains("sec_company_tickers").alias("has_sec"),
        )
        .sort(
            ["cik", "has_sec", "multi_day", "is_current", "observations", "valid_from"],
            descending=[False, True, True, True, True, True],
        )
    )
    ticker_map: dict[str, list[list[str]]] = defaultdict(list)
    seen_sym: dict[str, set[str]] = defaultdict(set)
    for r in tickers_df.iter_rows(named=True):
        sym = str(r["value"]).strip().upper()
        cik = r["cik"]
        if not sym or sym in seen_sym[cik]:
            continue
        seen_sym[cik].add(sym)
        ticker_map[cik].append([sym, str(r["valid_from"]), str(r["valid_to"])])

    # Latest passive holdings size per CIK (for smart search ranking & default browse list)
    latest_hold = (
        se_fp.sort(["issuer_cik", "quarter"])
        .group_by("issuer_cik")
        .agg(
            pl.col("passive_holdings_lag_usd").last().alias("latest_hold"),
            pl.col("quarter").last().alias("latest_q"),
        )
    )
    hold_map: dict[str, float] = {
        r["issuer_cik"]: round(float(r["latest_hold"] or 0.0), 0)
        for r in latest_hold.iter_rows(named=True)
    }

    issuers_list: list[dict[str, Any]] = []
    cik_label_map: dict[str, tuple[str, str]] = {}
    for cik in all_ciks:
        nm = name_map.get(cik, f"CIK {cik}")
        tks = ticker_map.get(cik, [])
        primary_tk = tks[0][0] if tks else ""
        cik_label_map[cik] = (nm, primary_tk)
        issuers_list.append(
            {
                "cik": cik,
                "name": nm,
                "tickers": tks,
                "hold_usd": hold_map.get(cik, 0.0),
            }
        )

    stock_fields = [
        "quarter",
        "passive_flow_usd",
        "passive_flow_to_matched_holdings_ratio",
        "flow_coverage_value_share",
        "n_passive_funds",
        "n_passive_funds_with_flows",
        "passive_holdings_lag_usd",
        "passive_holdings_with_flows_lag_usd",
        "max_flow_filed_date",
    ]

    _write_json(
        out_dir / "stock-index.json",
        {
            "release": "v0.1.0",
            "stock_row_fields": stock_fields,
            "stock_sources": {
                "first_published": "stock_passive_exposure.parquet",
                "realtime_pre_quarter": "stock_passive_exposure_realtime.parquet",
            },
            "ticker_fields": ["symbol", "observed_from", "observed_to"],
            "identifier_source": {
                "dataset": "ZipLime/security-master",
                "revision": "020edda9cc5d37a03982b9e66ee9e6138526128b",
                "use": "Retrospective display and search only",
            },
            "issuers": issuers_list,
        },
    )

    # Shards stocks/00.json .. stocks/99.json
    shards: dict[str, dict[str, dict[str, list[list[Any]]]]] = {
        f"{i:02d}": defaultdict(dict) for i in range(100)
    }

    def _pack_stock_rows(df: pl.DataFrame, vint_key: str) -> None:
        sorted_df = df.sort(["issuer_cik", "quarter"])
        grouped: dict[str, list[list[Any]]] = defaultdict(list)
        for r in sorted_df.select(["issuer_cik", *stock_fields]).iter_rows(named=True):
            cik = r["issuer_cik"]
            grouped[cik].append(
                [
                    r["quarter"],
                    round(r["passive_flow_usd"], 2) if r["passive_flow_usd"] is not None else None,
                    round(r["passive_flow_to_matched_holdings_ratio"], 6)
                    if r["passive_flow_to_matched_holdings_ratio"] is not None
                    else None,
                    round(r["flow_coverage_value_share"], 5)
                    if r["flow_coverage_value_share"] is not None
                    else None,
                    int(r["n_passive_funds"]),
                    int(r["n_passive_funds_with_flows"]),
                    round(r["passive_holdings_lag_usd"], 2)
                    if r["passive_holdings_lag_usd"] is not None
                    else None,
                    round(r["passive_holdings_with_flows_lag_usd"], 2)
                    if r["passive_holdings_with_flows_lag_usd"] is not None
                    else None,
                    str(r["max_flow_filed_date"]) if r["max_flow_filed_date"] is not None else None,
                ]
            )
        for cik, rows in grouped.items():
            shards[cik[-2:]][cik][vint_key] = rows

    _pack_stock_rows(se_fp, "first_published")
    _pack_stock_rows(se_rt, "realtime_pre_quarter")

    for key, mp in shards.items():
        _write_json(out_dir / "stocks" / f"{key}.json", {"issuers": dict(mp)})

    # Build quarterly leaderboards for both vintages
    leaderboards: dict[str, dict[str, dict[str, list[list[Any]]]]] = {
        "first_published": {},
        "realtime_pre_quarter": {},
    }
    for vint_key, df in [("first_published", se_fp), ("realtime_pre_quarter", se_rt)]:
        for q in sorted(df["quarter"].unique().to_list()):
            qdf = df.filter(
                (pl.col("quarter") == q)
                & (pl.col("n_passive_funds_with_flows") > 0)
                & pl.col("passive_flow_usd").is_not_null()
                & pl.col("passive_flow_to_matched_holdings_ratio").is_not_null()
            )
            # Liquid institutional filter for % ratio ranking (>=85% flow coverage, >=$100M passive holdings, >=5 funds)
            liq = qdf.filter(
                (pl.col("flow_coverage_value_share") >= 0.85)
                & (pl.col("passive_holdings_lag_usd") >= 100_000_000.0)
                & (pl.col("n_passive_funds_with_flows") >= 5)
            )

            def _fmt_lb(sub: pl.DataFrame) -> list[list[Any]]:
                out_rows: list[list[Any]] = []
                for r in sub.head(8).iter_rows(named=True):
                    out_rows.append(
                        [
                            r["issuer_cik"],
                            round(float(r["passive_flow_to_matched_holdings_ratio"]) * 100.0, 2),
                            round(float(r["passive_flow_usd"]), 0),
                            round(float(r["passive_holdings_lag_usd"]), 0),
                            round(float(r["flow_coverage_value_share"]) * 100.0, 1),
                            int(r["n_passive_funds_with_flows"]),
                            int(r["n_passive_funds"]),
                        ]
                    )
                return out_rows

            leaderboards[vint_key][q] = {
                "pct_out": _fmt_lb(
                    liq.filter(pl.col("passive_flow_to_matched_holdings_ratio") < 0).sort(
                        "passive_flow_to_matched_holdings_ratio"
                    )
                ),
                "pct_in": _fmt_lb(
                    liq.filter(pl.col("passive_flow_to_matched_holdings_ratio") > 0).sort(
                        "passive_flow_to_matched_holdings_ratio", descending=True
                    )
                ),
                "usd_out": _fmt_lb(
                    qdf.filter(pl.col("passive_flow_usd") < 0).sort("passive_flow_usd")
                ),
                "usd_in": _fmt_lb(
                    qdf.filter(pl.col("passive_flow_usd") > 0).sort(
                        "passive_flow_usd", descending=True
                    )
                ),
            }

    _write_json(
        out_dir / "leaderboards.json",
        {
            "fields": [
                "cik",
                "flow_pct",
                "flow_usd",
                "holdings_lag_usd",
                "coverage_pct",
                "n_funds_with_flows",
                "n_funds",
            ],
            "pct_filter": "coverage >= 85%, lagged passive holdings >= $100M, >= 5 funds with flows",
            "vintages": leaderboards,
        },
    )
    return cik_label_map


def build_funds_and_attribution(
    fq_fp: pl.DataFrame,
    fq_rt: pl.DataFrame,
    se_fp: pl.DataFrame,
    se_rt: pl.DataFrame,
    filings_ctx: pl.DataFrame,
    ncen_all: pl.DataFrame,
    cleaned_flows_with_raw: pl.DataFrame,
    quarters: list[dict[str, Any]],
    cik_label_map: dict[str, tuple[str, str]],
    out_dir: Path,
) -> None:
    """Build ``fund-meta.json``, ``fund-series.json``, ``attrib/00..99.json``, and ``sign-trap.json``."""
    # Map accession_number -> int(registrant_cik) for N-PORT and N-CEN
    acc_to_cik: dict[str, int] = {
        r["accession_number"]: int(r["registrant_cik"])
        for r in filings_ctx.select(["accession_number", "registrant_cik"]).drop_nulls().iter_rows(named=True)
    }
    ncen_acc_to_cik: dict[str, int] = {
        r["accession_number"]: int(r["registrant_cik"])
        for r in ncen_all.select(["accession_number", "registrant_cik"]).drop_nulls().unique().iter_rows(named=True)
    }

    # All distinct contributing flow accessions per (fund_uid, quarter) in chronological month order
    flow_accs_map: dict[tuple[str, str], list[tuple[str, int]]] = defaultdict(list)
    seen_flow_accs: dict[tuple[str, str], set[str]] = defaultdict(set)
    for spec in quarters:
        q_label = spec["quarter"]
        cutoff = spec["cutoff_first_pub"]
        m_ends = spec["month_ends"]
        f_dedup = dedup_flows(cleaned_flows_with_raw.filter(pl.col("month_end").is_in(m_ends)), as_of_date=cutoff)
        valid_f = (
            f_dedup.filter(pl.col("net_flow").is_not_null())
            .sort(["fund_uid", "month_end", "filed_date", "accession_number"])
            .select(["fund_uid", "accession_number", "registrant_cik"])
        )
        for uid, acc, rcik in valid_f.iter_rows():
            key_uq = (uid, q_label)
            if acc not in seen_flow_accs[key_uq]:
                seen_flow_accs[key_uq].add(acc)
                flow_accs_map[key_uq].append((acc, int(rcik)))

    # Build canonical fund metadata table across all funds appearing in FP or RT
    combined_funds = pl.concat(
        [
            fq_fp.select(
                "fund_uid",
                "quarter",
                "fund_name",
                "tickers",
                "fund_structure",
                "is_etf",
                "is_hybrid_etf_share_class",
                "lagged_net_assets",
                "lagged_accession_number",
            ),
            fq_rt.select(
                "fund_uid",
                "quarter",
                "fund_name",
                "tickers",
                "fund_structure",
                "is_etf",
                "is_hybrid_etf_share_class",
                "lagged_net_assets",
                "lagged_accession_number",
            ),
        ],
        how="vertical",
    ).sort(["fund_uid", "quarter"])

    latest_per_fund = combined_funds.group_by("fund_uid", maintain_order=True).agg(
        pl.col("fund_name").last().alias("fund_name"),
        pl.col("tickers").drop_nulls().last().alias("tickers"),
        pl.col("fund_structure").last().alias("fund_structure"),
        pl.col("is_etf").last().alias("is_etf"),
        pl.col("is_hybrid_etf_share_class").fill_null(False).any().alias("is_hybrid"),
        pl.col("lagged_net_assets").last().alias("latest_aum"),
        pl.col("quarter").last().alias("latest_q"),
        pl.col("lagged_accession_number").drop_nulls().last().alias("last_acc"),
    )

    # Sort funds by latest AUM descending
    latest_per_fund = latest_per_fund.sort("latest_aum", descending=True, nulls_last=True)

    fp_fund_uids = set(fq_fp["fund_uid"].unique().to_list())
    fund_meta_rows: list[list[Any]] = []
    fund_uid_to_idx: dict[str, int] = {}
    for idx, r in enumerate(latest_per_fund.iter_rows(named=True)):
        uid = r["fund_uid"]
        fund_uid_to_idx[uid] = idx
        disp_tk, all_tk = _pick_display_tickers(
            r["tickers"], uid, bool(r["is_etf"]), bool(r["is_hybrid"])
        )
        reg_cik = acc_to_cik.get(r["last_acc"], 0) if r["last_acc"] else 0
        if reg_cik == 0 and uid.startswith("CIK:"):
            reg_cik = int(uid.split(":")[1])
        fund_meta_rows.append(
            [
                uid,
                disp_tk,
                all_tk,
                r["fund_name"],
                r["fund_structure"],
                1 if r["is_hybrid"] else 0,
                reg_cik,
                round(float(r["latest_aum"] or 0.0), 0),
                r["latest_q"],
                1 if uid in fp_fund_uids else 0,
            ]
        )

    _write_json(
        out_dir / "fund-meta.json",
        {
            "fields": [
                "fund_uid",
                "display_ticker",
                "all_tickers",
                "fund_name",
                "fund_structure",
                "is_hybrid",
                "reg_cik_int",
                "latest_aum_usd",
                "latest_quarter",
                "in_90d_panel",
            ],
            "funds": fund_meta_rows,
        },
    )

    # Build compact fund-series.json for all 1,366 funds in 90-day panel
    q_to_idx = {spec["quarter"]: i for i, spec in enumerate(quarters)}
    series_by_uid: dict[str, list[list[Any]]] = defaultdict(list)
    for r in fq_fp.sort(["fund_uid", "quarter"]).iter_rows(named=True):
        uid = r["fund_uid"]
        q = r["quarter"]
        default_cik = fund_meta_rows[fund_uid_to_idx[uid]][6]
        f_accs_raw = flow_accs_map.get((uid, q), [])
        f_accs_packed = [
            [acc, fcik] if fcik != default_cik else [acc]
            for acc, fcik in f_accs_raw
        ]
        l_acc = r["lagged_accession_number"]
        l_cik = acc_to_cik.get(l_acc, 0) if l_acc else 0
        series_by_uid[uid].append(
            [
                q_to_idx[q],
                round(r["lagged_net_assets"], 0) if r["lagged_net_assets"] is not None else None,
                round(r["ending_net_assets"], 0) if r["ending_net_assets"] is not None else None,
                round(r["sales_q"], 0) if r["sales_q"] is not None else None,
                round(r["reinvestment_q"], 0) if r["reinvestment_q"] is not None else None,
                round(r["redemption_q"], 0) if r["redemption_q"] is not None else None,
                round(r["net_flow_q"], 0) if r["net_flow_q"] is not None else None,
                int(r["n_flow_months"]) if r["n_flow_months"] is not None else None,
                1 if r["has_full_3m_flows"] else 0,
                round(r["median_return_pct"], 2) if r["median_return_pct"] is not None else None,
                round(r["flow_tna_reconcil_err_pct"], 2)
                if r["flow_tna_reconcil_err_pct"] is not None
                else None,
                str(r["flow_max_filed_date"]) if r["flow_max_filed_date"] is not None else None,
                f_accs_packed if f_accs_packed else None,
                l_acc,
                l_cik if l_cik != default_cik else 0,
            ]
        )

    _write_json(
        out_dir / "fund-series.json",
        {
            "quarters": [spec["quarter"] for spec in quarters],
            "row_fields": [
                "q_idx",
                "lagged_na",
                "ending_na",
                "sales",
                "reinv",
                "red",
                "net",
                "n_months",
                "full_3m",
                "return_pct",
                "reconcil_err_pct",
                "flow_filed_date",
                "flow_accs",
                "lag_acc",
                "lag_cik_override",
            ],
            "series": dict(series_by_uid),
        },
    )

    # Build sharded fund-to-stock attribution (attrib/00..99.json) for BOTH vintages
    print("[Exporter] Computing fund-to-stock attribution shards across both vintages...", flush=True)
    attrib_shards: dict[str, dict[str, dict[str, dict[str, Any]]]] = {
        f"{i:02d}": defaultdict(lambda: defaultdict(dict)) for i in range(100)
    }

    tier_codes = [
        "Tier 1 (CUSIP×FTD)",
        "Tier 2 (ISIN→CUSIP)",
        "Tier 3 (CUSIP6)",
        "Tier 4 (Dated Ticker)",
        "Tier 5 (Dated LEI)",
    ]
    tier_to_idx = {
        "tier1_cusip_secmaster": 0,
        "tier2_isin_cusip_secmaster": 1,
        "tier3_cusip6_issuer": 2,
        "tier4_ticker_dated": 3,
        "tier5_lei_fallback": 4,
    }

    for vint_key, fq_df, se_df, hold_path, has_q_col in [
        ("first_published", fq_fp, se_fp, INTERIM_DIR / "eligible_holdings_resolved.parquet", False),
        ("realtime_pre_quarter", fq_rt, se_rt, INTERIM_DIR / "eligible_holdings_resolved_causal.parquet", True),
    ]:
        sel_cols = ["accession_number", "issuer_cik", "value_usd", "issuer_link_tier"]
        if has_q_col:
            sel_cols.insert(0, "quarter")
        us_eq = (
            pl.scan_parquet(hold_path)
            .filter(
                (pl.col("asset_category") == "EC")
                & (pl.col("investment_country") == "US")
                & pl.col("issuer_cik").is_not_null()
                & (pl.col("issuer_cik") != "")
            )
            .select(sel_cols)
            .collect()
        )
        grp_cols = ["quarter", "accession_number", "issuer_cik"] if has_q_col else ["accession_number", "issuer_cik"]
        collapsed = us_eq.group_by(grp_cols).agg(
            pl.col("value_usd").sum().alias("value_usd"),
            pl.col("issuer_link_tier").drop_nulls().sort().first().alias("issuer_link_tier"),
        )

        p_sub = fq_df.select(
            "fund_uid",
            "quarter",
            "lagged_accession_number",
            "ncen_accession_number",
            "lagged_net_assets",
            "net_flow_q",
            "has_full_3m_flows",
        )
        if has_q_col:
            joined = p_sub.join(
                collapsed,
                left_on=["quarter", "lagged_accession_number"],
                right_on=["quarter", "accession_number"],
                how="inner",
            )
        else:
            joined = p_sub.join(
                collapsed,
                left_on="lagged_accession_number",
                right_on="accession_number",
                how="inner",
            )

        fs = (
            joined.filter(pl.col("value_usd").is_not_null() & (pl.col("value_usd") != 0.0))
            .with_columns(
                pl.when(pl.col("lagged_net_assets") > 0.0)
                .then(pl.col("value_usd") / pl.col("lagged_net_assets"))
                .otherwise(None)
                .alias("w")
            )
            .with_columns(
                pl.when(
                    pl.col("has_full_3m_flows").fill_null(False)
                    & pl.col("net_flow_q").is_not_null()
                    & pl.col("w").is_not_null()
                )
                .then(pl.col("w") * pl.col("net_flow_q"))
                .otherwise(None)
                .alias("flow_contrib")
            )
            .with_columns(
                pl.col("flow_contrib").abs().fill_null(-1.0).alias("_abs_fc")
            )
            .sort(
                ["issuer_cik", "quarter", "_abs_fc", "value_usd"],
                descending=[False, False, True, True],
            )
        )

        # Verify exact match against stock_passive_exposure passive_flow_usd
        check_agg = fs.group_by(["issuer_cik", "quarter"]).agg(
            pl.when(pl.col("flow_contrib").is_not_null().any())
            .then(pl.col("flow_contrib").sum())
            .otherwise(None)
            .alias("calc_flow")
        )
        chk = se_df.select(["issuer_cik", "quarter", "passive_flow_usd", "n_passive_funds_with_flows"]).join(
            check_agg, on=["issuer_cik", "quarter"], how="left"
        ).filter(pl.col("n_passive_funds_with_flows") > 0)
        max_diff = (chk["passive_flow_usd"] - chk["calc_flow"]).abs().max()
        assert max_diff is None or max_diff < 1e-4, f"Attribution sum mismatch ({vint_key}): {max_diff}"

        # Rank top 6 per (issuer_cik, quarter) in Polars for speed
        ranked = fs.with_columns(
            pl.int_range(0, pl.len()).over(["issuer_cik", "quarter"]).alias("_rk")
        )
        top6 = ranked.filter(pl.col("_rk") < 6)
        rest = (
            ranked.filter(pl.col("_rk") >= 6)
            .group_by(["issuer_cik", "quarter"])
            .agg(
                pl.len().alias("other_n_holders"),
                pl.col("flow_contrib").is_not_null().sum().alias("other_n_with_flows"),
                pl.col("value_usd").sum().alias("other_hold_usd"),
                pl.when(pl.col("flow_contrib").is_not_null().any())
                .then(pl.col("flow_contrib").sum())
                .otherwise(None)
                .alias("other_flow_contrib"),
            )
        )
        rest_map: dict[tuple[str, str], list[Any]] = {
            (cik, q): [
                int(oh),
                int(of),
                round(float(ohu), 0),
                round(float(ofc), 2) if ofc is not None else None,
            ]
            for cik, q, oh, of, ohu, ofc in rest.select(
                ["issuer_cik", "quarter", "other_n_holders", "other_n_with_flows", "other_hold_usd", "other_flow_contrib"]
            ).iter_rows()
        }

        top_grouped: dict[tuple[str, str], list[list[Any]]] = defaultdict(list)
        top6_cols = [
            "issuer_cik",
            "quarter",
            "fund_uid",
            "value_usd",
            "w",
            "net_flow_q",
            "has_full_3m_flows",
            "flow_contrib",
            "issuer_link_tier",
            "lagged_accession_number",
            "ncen_accession_number",
        ]
        for icik, q, uid, v_usd, w_val, nf_q, full_3m, fc_val, l_tier, l_acc, nc_acc in top6.select(top6_cols).iter_rows():
            f_idx = fund_uid_to_idx[uid]
            default_cik = fund_meta_rows[f_idx][6]
            l_cik = acc_to_cik.get(l_acc, 0) if l_acc else 0
            f_accs = flow_accs_map.get((uid, q), []) if fc_val is not None else []
            nc_cik = ncen_acc_to_cik.get(nc_acc, 0) if nc_acc else 0
            top_grouped[(icik, q)].append(
                [
                    f_idx,
                    round(float(v_usd), 0),
                    round(float(w_val) * 100.0, 4) if w_val is not None else None,
                    round(float(nf_q), 0) if nf_q is not None and full_3m else None,
                    round(float(fc_val), 2) if fc_val is not None else None,
                    tier_to_idx.get(l_tier, 0),
                    (l_acc, l_cik if l_cik != default_cik else 0) if l_acc else None,
                    [(fa, fc if fc != default_cik else 0) for fa, fc in f_accs] if f_accs else None,
                    (nc_acc, nc_cik if nc_cik != default_cik else 0) if nc_acc else None,
                ]
            )

        for (cik, q), rows in top_grouped.items():
            attrib_shards[cik[-2:]][cik][vint_key][q] = [
                rows,
                rest_map.get((cik, q)),
            ]

    attrib_header = {
        "tiers": tier_codes,
        "top_fields": [
            "fund_idx",
            "hold_usd",
            "weight_pct",
            "fund_net_flow_usd",
            "flow_contrib_usd",
            "tier_idx",
            "lag_acc_id",
            "flow_acc_ids",
            "ncen_acc_id",
        ],
        "other_fields": [
            "other_n_holders",
            "other_n_with_flows",
            "other_hold_usd",
            "other_flow_contrib_usd",
        ],
    }
    for key, mp in attrib_shards.items():
        acc_pool: list[list[Any]] = []
        acc_to_id: dict[tuple[str, int], int] = {}

        def _intern_acc(tup: tuple[str, int] | None) -> int | None:
            if tup is None:
                return None
            aid = acc_to_id.get(tup)
            if aid is None:
                aid = len(acc_pool)
                acc_to_id[tup] = aid
                acc_pool.append([tup[0], tup[1]] if tup[1] else [tup[0]])
            return aid

        def _intern_acc_list(tups: list[tuple[str, int]] | None) -> int | list[int] | None:
            if not tups:
                return None
            ids = [_intern_acc(t) for t in tups]
            clean_ids = [x for x in ids if x is not None]
            if not clean_ids:
                return None
            return clean_ids[0] if len(clean_ids) == 1 else clean_ids

        packed_issuers: dict[str, dict[str, dict[str, Any]]] = {}
        for cik, vdict in mp.items():
            packed_issuers[cik] = {}
            for vk, qdict in vdict.items():
                packed_issuers[cik][vk] = {}
                for q, pair in qdict.items():
                    trows, rrow = pair
                    packed_top = [
                        [
                            tr[0],
                            tr[1],
                            tr[2],
                            tr[3],
                            tr[4],
                            tr[5],
                            _intern_acc(tr[6]),
                            _intern_acc_list(tr[7]),
                            _intern_acc(tr[8]),
                        ]
                        for tr in trows
                    ]
                    packed_issuers[cik][vk][q] = [packed_top, rrow]

        _write_json(
            out_dir / "attrib" / f"{key}.json",
            {**attrib_header, "accs": acc_pool, "issuers": packed_issuers},
        )

    # Build sign-trap.json for the 8 flagship affected funds
    print("[Exporter] Building multi-fund sign-trap slice from raw N-PORT flows...", flush=True)
    target_uids = [u for u, _, _ in SIGN_TRAP_FUNDS]
    raw_returns = pl.read_parquet(ZIPLIME_NPORT_DIR / "data" / "returns" / "**" / "*.parquet")
    cleaned_returns = clean_returns(raw_returns, filings_ctx).filter(pl.col("fund_uid").is_in(target_uids))

    # Build both raw-sign and normalized-sign quarterly flows + monthly TNA reconciliation for the 8 funds
    sub_flows = cleaned_flows_with_raw.filter(pl.col("fund_uid").is_in(target_uids))

    raw_q_parts: list[pl.DataFrame] = []
    raw_reconcil_map: dict[tuple[str, str], float] = {}
    fq_target = fq_fp.filter(pl.col("fund_uid").is_in(target_uids))
    cand_map: dict[tuple[str, str], tuple[float, float]] = {
        (r["fund_uid"], r["quarter"]): (float(r["lagged_net_assets"]), float(r["ending_net_assets"]))
        for r in fq_target.filter(
            pl.col("is_calendar_fye").fill_null(False)
            & pl.col("has_full_3m_flows").fill_null(False)
            & (pl.col("lagged_net_assets") > 0)
            & pl.col("ending_net_assets").is_not_null()
        ).iter_rows(named=True)
    }

    for spec in quarters:
        q_label = spec["quarter"]
        cutoff = spec["cutoff_first_pub"]
        m_ends = spec["month_ends"]
        f_ded = dedup_flows(sub_flows.filter(pl.col("month_end").is_in(m_ends)), as_of_date=cutoff)
        r_ded = dedup_returns(
            cleaned_returns.filter(pl.col("month_end").is_in(m_ends)),
            as_of_date=cutoff,
            class_col="class_uid",
        )
        r_med = r_ded.group_by(["fund_uid", "month_end"]).agg(
            pl.col("total_return_pct").median().alias("med_ret")
        )

        # Rollup raw redemptions and raw net flow
        rq = (
            f_ded.group_by("fund_uid")
            .agg(
                pl.col("raw_redemption").sum().alias("raw_red_q"),
                pl.col("raw_net_flow").sum().alias("raw_net_q"),
                pl.col("redemption_was_negative").any().alias("had_neg_red"),
                pl.col("redemption_was_negative").sum().alias("n_neg_months"),
            )
            .with_columns(pl.lit(q_label).alias("quarter"))
        )
        raw_q_parts.append(rq)

        # Compute raw TNA reconciliation error
        fm = (
            f_ded.select(["fund_uid", "month_end", "raw_net_flow"])
            .join(r_med, on=["fund_uid", "month_end"], how="inner")
            .sort(["fund_uid", "month_end"])
        )
        for uid in target_uids:
            if (uid, q_label) not in cand_map:
                continue
            mrows = fm.filter(pl.col("fund_uid") == uid).to_dicts()
            if len(mrows) == 3 and all(x["med_ret"] is not None and x["raw_net_flow"] is not None for x in mrows):
                tna0, tna_end = cand_map[(uid, q_label)]
                tna_hat = tna0
                for x in mrows:
                    tna_hat = tna_hat * (1.0 + float(x["med_ret"]) / 100.0) + float(x["raw_net_flow"])
                raw_reconcil_map[(uid, q_label)] = round(abs(tna_end - tna_hat) / tna0 * 100.0, 2)

    raw_q_all = pl.concat(raw_q_parts, how="vertical")
    joined_trap = fq_target.join(raw_q_all, on=["fund_uid", "quarter"], how="left").sort(["fund_uid", "quarter"])

    # Also find #1 U.S. equity holding per (fund_uid, lagged_accession_number) for concrete stock impact!
    target_accs = sorted(set(fq_target["lagged_accession_number"].drop_nulls().to_list()))
    top_hold_df = (
        pl.scan_parquet(INTERIM_DIR / "eligible_holdings_resolved.parquet")
        .filter(
            pl.col("accession_number").is_in(target_accs)
            & (pl.col("asset_category") == "EC")
            & (pl.col("investment_country") == "US")
            & pl.col("issuer_cik").is_not_null()
        )
        .group_by(["accession_number", "issuer_cik"])
        .agg(pl.col("value_usd").sum().alias("value_usd"))
        .sort(["accession_number", "value_usd"], descending=[False, True])
        .unique(subset=["accession_number"], keep="first", maintain_order=True)
        .collect()
    )
    top_hold_map: dict[str, tuple[str, float]] = {
        r["accession_number"]: (r["issuer_cik"], float(r["value_usd"]))
        for r in top_hold_df.iter_rows(named=True)
    }

    sign_funds_out: list[dict[str, Any]] = []
    for uid, tk_override, default_q in SIGN_TRAP_FUNDS:
        f_idx = fund_uid_to_idx[uid]
        meta = fund_meta_rows[f_idx]
        sub = joined_trap.filter(pl.col("fund_uid") == uid).sort("quarter")
        q_dict: dict[str, dict[str, Any]] = {}
        for r in sub.iter_rows(named=True):
            q = r["quarter"]
            na = r["lagged_net_assets"]
            f_accs_list = [
                [fa, fc or meta[6]] for fa, fc in flow_accs_map.get((uid, q), [])
            ]
            th = top_hold_map.get(r["lagged_accession_number"]) if r["lagged_accession_number"] else None
            top_stock = None
            if th and na and na > 0 and r["raw_net_q"] is not None and r["net_flow_q"] is not None:
                scik, sval = th
                snm, stk = cik_label_map.get(scik, (f"CIK {scik}", ""))
                w = sval / na
                top_stock = {
                    "cik": scik,
                    "ticker": stk,
                    "name": snm,
                    "weight_pct": round(w * 100.0, 3),
                    "raw_exposure_usd": round(w * float(r["raw_net_q"]), 0),
                    "norm_exposure_usd": round(w * float(r["net_flow_q"]), 0),
                }
            q_dict[q] = {
                "had_neg": bool(r["had_neg_red"]),
                "n_neg_months": int(r["n_neg_months"] or 0),
                "lagged_na": round(float(na), 0) if na is not None else None,
                "ending_na": round(float(r["ending_net_assets"]), 0) if r["ending_net_assets"] is not None else None,
                "sales": round(float(r["sales_q"]), 0) if r["sales_q"] is not None else None,
                "reinv": round(float(r["reinvestment_q"]), 0) if r["reinvestment_q"] is not None else None,
                "raw_red": round(float(r["raw_red_q"]), 0) if r["raw_red_q"] is not None else None,
                "norm_red": round(float(r["redemption_q"]), 0) if r["redemption_q"] is not None else None,
                "raw_net": round(float(r["raw_net_q"]), 0) if r["raw_net_q"] is not None else None,
                "norm_net": round(float(r["net_flow_q"]), 0) if r["net_flow_q"] is not None else None,
                "return_pct": round(float(r["median_return_pct"]), 2) if r["median_return_pct"] is not None else None,
                "raw_err_pct": raw_reconcil_map.get((uid, q)),
                "norm_err_pct": round(float(r["flow_tna_reconcil_err_pct"]), 2)
                if r["flow_tna_reconcil_err_pct"] is not None
                else None,
                "flow_accs": f_accs_list,
                "flow_filed": str(r["flow_max_filed_date"]) if r["flow_max_filed_date"] is not None else None,
                "top_stock": top_stock,
            }
        # Ensure default_quarter actually exhibits negative redemptions for immediate demonstration
        eff_default_q = default_q
        if eff_default_q not in q_dict or not q_dict[eff_default_q]["had_neg"]:
            neg_qs = [
                q for q, d in q_dict.items() if d["had_neg"] and d["raw_net"] is not None
            ]
            if neg_qs:
                # Prefer a quarter where raw vs normalized flips sign, else largest abs redemption diff
                flipped = [q for q in neg_qs if (q_dict[q]["raw_net"] or 0) * (q_dict[q]["norm_net"] or 0) < 0]
                pool = flipped if flipped else neg_qs
                eff_default_q = max(
                    pool,
                    key=lambda q: abs((q_dict[q]["raw_net"] or 0) - (q_dict[q]["norm_net"] or 0)),
                )
        sign_funds_out.append(
            {
                "fund_uid": uid,
                "ticker": tk_override,
                "fund_name": meta[3],
                "fund_structure": meta[4],
                "default_quarter": eff_default_q,
                "quarters": q_dict,
            }
        )

    _write_json(
        out_dir / "sign-trap.json",
        {
            "panel_audit": {
                "non_null_monthly_redemption_rows": 977583,
                "negative_monthly_redemption_rows": 190264,
                "negative_share_pct": 19.46,
                "affected_cal_fye_fund_quarters": 2020,
                "raw_median_reconcil_err_pct": 19.68,
                "norm_median_reconcil_err_pct": 0.41,
                "panel_median_reconcil_err_pct": 0.35,
            },
            "funds": sign_funds_out,
        },
    )


def copy_licenses_and_readme(out_dir: Path) -> None:
    shutil.copyfile(REPO_ROOT / "LICENSE", out_dir / "LICENSE")
    shutil.copyfile(REPO_ROOT / "NOTICE", out_dir / "NOTICE")
    shutil.copyfile(ZIPLIME_SECMASTER_DIR / "LICENSE", out_dir / "ZipLime-security-master-LICENSE")
    shutil.copyfile(ZIPLIME_SECMASTER_DIR / "NOTICE", out_dir / "ZipLime-security-master-NOTICE")
    shutil.copyfile(PANEL_DIR / "SHA256SUMS.txt", out_dir / "SOURCE-SHA256SUMS.txt")

    readme = """# nport-panel v0.1.0 Static Dashboard Data Bundle

Generated reproducibly by `python scripts/build_dashboard_data.py` from the SHA-256-verified `v0.1.0` Parquet release (`SOURCE-SHA256SUMS.txt`).

## Files

- `aum-by-quarter.csv`: 24-quarter AUM and fund counts (`2020Q1`–`2025Q4`) decomposed into Standalone N-1A ETFs, Multi-Class Hybrid ETF+Mutual-Fund Series (e.g., Vanguard), Standalone N-1A Mutual Funds, and Recovered UIT ETFs (`SPY`, `QQQ`, `DIA`, `MDY`), alongside the strictly causal quarter-start vintage.
- `sign-trap.json`: Raw un-normalized vs. sign-normalized N-PORT flows, monthly-compounded TNA law-of-motion reconciliation errors, and #1 holding flow exposure across 8 affected funds (`MDY`, `IWF`, `IJH`, `IJR`, `USMV`, `PREIX`, `GSLC`, `COWZ`).
- `stock-index.json` & `stocks/00.json..99.json`: 6,286 SEC issuers searchable by name, ticker alias (from pinned `ZipLime/security-master` @ `020edda9cc5d`), or 10-digit CIK across both vintages (`first_published` and `realtime_pre_quarter`). Ticker aliases and names are a retrospective search aid; all panel joins use `issuer_cik`.
- `leaderboards.json`: Top quarterly passive stock inflows and outflows (% of matched passive holdings and USD) for both vintages.
- `attrib/00.json..99.json`: Sharded fund-to-stock flow attribution (top 6 contributing passive funds + residual summary + issuer-link tier + all contributing `registrant_cik` SEC EDGAR links) reconciling to `passive_flow_usd` within cent-level rounding.
- `fund-meta.json` & `fund-series.json`: Compact metadata and 24-quarter flow, return, asset, and reconciliation series for all 1,366 passive U.S. equity funds.

Retain `LICENSE`, `NOTICE`, `ZipLime-security-master-LICENSE`, and `ZipLime-security-master-NOTICE` when distributing these files.
"""
    (out_dir / "README.md").write_text(readme, encoding="utf-8")


DEFAULT_BUNDLE_VERSION = "v0.1.0-1"
FIXED_ZIP_DATETIME = (2026, 11, 26, 0, 0, 0)


def write_deterministic_data_zip(data_dir: Path, zip_path: Path) -> str:
    """Pack ``data_dir`` under ``data/`` prefix with deterministic ordering & timestamps."""
    zip_path.parent.mkdir(parents=True, exist_ok=True)
    files = sorted(p for p in data_dir.rglob("*") if p.is_file())
    if not files:
        raise FileNotFoundError(f"No exported files found under {data_dir}")

    with zipfile.ZipFile(zip_path, mode="w") as zf:
        for fpath in files:
            arcname = f"data/{fpath.relative_to(data_dir).as_posix()}"
            zi = zipfile.ZipInfo(filename=arcname, date_time=FIXED_ZIP_DATETIME)
            zi.compress_type = zipfile.ZIP_DEFLATED
            zi.create_system = 3
            zi.external_attr = 0o100644 << 16
            zf.writestr(zi, fpath.read_bytes(), compress_type=zipfile.ZIP_DEFLATED, compresslevel=9)

    h = hashlib.sha256()
    with zip_path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    digest = h.hexdigest()
    sha_file = zip_path.with_name(zip_path.name + ".sha256")
    sha_file.write_text(f"{digest}  {zip_path.name}\n", encoding="utf-8")
    return digest


def main() -> int:
    parser = argparse.ArgumentParser(description="Export static JSON/CSV slices for nport-panel dashboard")
    parser.add_argument("--out", default=str(REPO_ROOT / "site" / "data"), help="Output directory (default: site/data)")
    parser.add_argument(
        "--zip",
        default=str(REPO_ROOT / "dist" / f"nport-dashboard-data-{DEFAULT_BUNDLE_VERSION}.zip"),
        help="Deterministic release ZIP path (pass '' to skip)",
    )
    parser.add_argument(
        "--zip-only",
        action="store_true",
        help="Pack existing --out directory into --zip without rebuilding from Parquets",
    )
    args = parser.parse_args()
    out_dir = Path(args.out)

    if not args.zip_only:
        if out_dir.exists():
            shutil.rmtree(out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)

        quarters = generate_quarters((2020, 1), (2025, 4))
        print("[Exporter] Loading v0.1.0 panel Parquets...", flush=True)
        fq_fp = pl.read_parquet(PANEL_DIR / "fund_quarter_panel.parquet")
        fq_rt = pl.read_parquet(PANEL_DIR / "fund_quarter_panel_realtime.parquet")
        se_fp = pl.read_parquet(PANEL_DIR / "stock_passive_exposure.parquet")
        se_rt = pl.read_parquet(PANEL_DIR / "stock_passive_exposure_realtime.parquet")
        ncen_all = pl.read_parquet(INTERIM_DIR / "ncen_all.parquet")

        print("[Exporter] Loading raw N-PORT filings and flows context...", flush=True)
        raw_filings = pl.read_parquet(ZIPLIME_NPORT_DIR / "data" / "filings" / "**" / "*.parquet")
        filings_ctx = build_filings_context(clean_filings(raw_filings))

        raw_flows = pl.read_parquet(ZIPLIME_NPORT_DIR / "data" / "flows" / "**" / "*.parquet")
        joined_flows = (
            raw_flows.drop(["series_id", "filed_date"], strict=False)
            .join(
                filings_ctx.select(
                    ["accession_number", "registrant_cik", "series_id", "fund_uid", "form_type", "is_amendment", "filed_date"]
                ),
                on="accession_number",
                how="inner",
            )
            .with_columns(
                pl.col("sales").cast(pl.Float64),
                pl.col("reinvestment").cast(pl.Float64),
                pl.col("redemption").cast(pl.Float64).alias("raw_redemption"),
            )
            .with_columns(
                (pl.col("raw_redemption") < 0.0).fill_null(False).alias("redemption_was_negative"),
                pl.col("raw_redemption").abs().alias("redemption"),
            )
            .with_columns(
                pl.when(pl.col("sales").is_null() & pl.col("reinvestment").is_null() & pl.col("redemption").is_null())
                .then(None)
                .otherwise(
                    pl.col("sales").fill_null(0.0) + pl.col("reinvestment").fill_null(0.0) - pl.col("redemption").fill_null(0.0)
                )
                .alias("net_flow"),
                pl.when(pl.col("sales").is_null() & pl.col("reinvestment").is_null() & pl.col("raw_redemption").is_null())
                .then(None)
                .otherwise(
                    pl.col("sales").fill_null(0.0) + pl.col("reinvestment").fill_null(0.0) - pl.col("raw_redemption").fill_null(0.0)
                )
                .alias("raw_net_flow"),
            )
        )

        print("[Exporter] Writing aum-by-quarter.csv...", flush=True)
        build_aum_csv(fq_fp, fq_rt, out_dir)

        print("[Exporter] Writing stock-index.json, stocks/00..99.json, and leaderboards.json...", flush=True)
        cik_label_map = build_stock_index_and_shards(se_fp, se_rt, ZIPLIME_SECMASTER_DIR, out_dir)

        print("[Exporter] Writing fund-meta.json, fund-series.json, attrib/00..99.json, and sign-trap.json...", flush=True)
        build_funds_and_attribution(
            fq_fp=fq_fp,
            fq_rt=fq_rt,
            se_fp=se_fp,
            se_rt=se_rt,
            filings_ctx=filings_ctx,
            ncen_all=ncen_all,
            cleaned_flows_with_raw=joined_flows,
            quarters=quarters,
            cik_label_map=cik_label_map,
            out_dir=out_dir,
        )

        copy_licenses_and_readme(out_dir)

        stats = _measure_sizes(out_dir)
        tot_raw = sum(s[1] for s in stats)
        tot_gz = sum(s[2] for s in stats)
        print(f"\n[Exporter] COMPLETE -> {out_dir} ({len(stats)} files)", flush=True)
        print(f"  Total on disk: {tot_raw / 1e6:.2f} MB uncompressed | {tot_gz / 1e6:.2f} MB gzip -9", flush=True)
        for name, r_sz, g_sz in stats:
            if not name.startswith(("stocks/", "attrib/")) or name.endswith(("00.json", "85.json")):
                print(f"  {name:34s} {r_sz / 1024:8.1f} KB raw | {g_sz / 1024:7.1f} KB gz", flush=True)

    if args.zip:
        zp = Path(args.zip)
        digest = write_deterministic_data_zip(out_dir, zp)
        sz_mb = zp.stat().st_size / 1e6
        print(f"\n[Exporter] Deterministic ZIP -> {zp} ({sz_mb:.2f} MB)", flush=True)
        print(f"  SHA-256: {digest}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
