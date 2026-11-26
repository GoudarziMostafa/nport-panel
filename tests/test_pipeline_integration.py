"""End-to-end integration tests verifying built data/panel/ invariants and all 6 DESIGN.md traps."""

from __future__ import annotations

import polars as pl
import pytest

from nport_panel.calendar import generate_quarters
from nport_panel.config import BENCHMARK_FUNDS, PANEL_DIR


def _panel_exists() -> bool:
    return (PANEL_DIR / "fund_quarter_panel.parquet").exists()


pytestmark = [
    pytest.mark.realdata,
    pytest.mark.skipif(
        not _panel_exists(),
        reason="Full panel outputs not yet built in data/panel/",
    ),
]


def test_zero_duplicate_keys_across_all_panel_outputs() -> None:
    checks = [
        ("fund_quarter_panel.parquet", ["fund_uid", "quarter"]),
        ("fund_quarter_panel_realtime.parquet", ["fund_uid", "quarter"]),
        ("class_quarter_returns.parquet", ["fund_uid", "class_uid", "quarter"]),
        ("stock_passive_exposure.parquet", ["issuer_cik", "quarter"]),
        ("stock_passive_exposure_realtime.parquet", ["issuer_cik", "quarter"]),
    ]
    for fname, keys in checks:
        df = pl.read_parquet(PANEL_DIR / fname)
        assert df.height > 0, f"{fname} is empty"
        n_unique = df.select(pl.struct(keys).n_unique()).item()
        assert n_unique == df.height, f"Duplicate keys in {fname}: {df.height} rows vs {n_unique} unique"


def test_all_24_quarters_and_benchmark_funds_present_in_both_vintages() -> None:
    expected_quarters = [q["quarter"] for q in generate_quarters((2020, 1), (2025, 4))]
    assert len(expected_quarters) == 24

    for fname in ("fund_quarter_panel.parquet", "fund_quarter_panel_realtime.parquet"):
        df = pl.read_parquet(PANEL_DIR / fname)
        assert sorted(df["quarter"].unique().to_list()) == expected_quarters

        for label, fuid in {
            **BENCHMARK_FUNDS,
            "QQQ": "CIK:0001067839",
            "DIA": "CIK:0001041130",
            "MDY": "CIK:0000936958",
        }.items():
            sub = df.filter(pl.col("fund_uid") == fuid)
            assert sub.height == 24, f"{label} ({fuid}) missing quarters in {fname}: {sub.height}/24"


def test_strict_point_in_time_cutoffs_enforced() -> None:
    q_map = {q["quarter"]: q for q in generate_quarters((2020, 1), (2025, 4))}
    q_df = pl.DataFrame(
        {
            "quarter": list(q_map.keys()),
            "q_start": [q["q_start"] for q in q_map.values()],
            "cutoff_realtime": [q["cutoff_realtime"] for q in q_map.values()],
            "cutoff_first_pub": [q["cutoff_first_pub"] for q in q_map.values()],
        }
    )

    # First-published vintage: lagged_filed_date <= cutoff_first_pub, ncen_filing_date <= cutoff_first_pub,
    # lagged_report_date < q_start, staleness in [1, 95]
    fp = pl.read_parquet(PANEL_DIR / "fund_quarter_panel.parquet").join(q_df, on="quarter", how="inner")
    assert fp.filter(pl.col("lagged_filed_date") > pl.col("cutoff_first_pub")).height == 0
    assert fp.filter(pl.col("ncen_filing_date") > pl.col("cutoff_first_pub")).height == 0
    assert fp.filter(pl.col("lagged_report_date") >= pl.col("q_start")).height == 0
    assert fp.filter((pl.col("holdings_staleness_days") < 1) | (pl.col("holdings_staleness_days") > 95)).height == 0

    # Real-time vintage: lagged_filed_date <= q_start AND ncen_filing_date <= q_start
    rt = pl.read_parquet(PANEL_DIR / "fund_quarter_panel_realtime.parquet").join(q_df, on="quarter", how="inner")
    assert rt.filter(pl.col("lagged_filed_date") > pl.col("cutoff_realtime")).height == 0
    assert rt.filter(pl.col("ncen_filing_date") > pl.col("cutoff_realtime")).height == 0
    assert rt.filter(pl.col("lagged_report_date") >= pl.col("q_start")).height == 0
    assert rt.filter((pl.col("holdings_staleness_days") < 1) | (pl.col("holdings_staleness_days") > 95)).height == 0


def test_eligibility_invariants_and_no_excluded_fund_types() -> None:
    fq = pl.read_parquet(PANEL_DIR / "fund_quarter_panel.parquet")
    assert fq.filter(pl.col("lagged_us_equity_share") < 0.80).height == 0
    assert fq.filter(pl.col("is_multi_inverse_index").fill_null(False)).height == 0
    assert fq.filter(pl.col("is_money_market").fill_null(False)).height == 0
    assert fq.filter(pl.col("is_fund_of_fund").fill_null(False)).height == 0
    assert set(fq["fund_structure"].unique().to_list()) == {"N1A_ETF", "N1A_MUTUAL_FUND", "UIT_ETF"}
    # No unstripped sentinel strings in fund_uid or fund_name
    assert fq.filter(pl.col("fund_uid").is_in(["N/A", "n/a", "NA", "XX", ""])).height == 0
    assert fq.filter(pl.col("fund_name").is_in(["N/A", "n/a", "NA", "XX", ""])).height == 0


def test_vanguard_500_classes_separate_and_tight_spread() -> None:
    cr = pl.read_parquet(PANEL_DIR / "class_quarter_returns.parquet")
    v500 = cr.filter(pl.col("fund_uid") == "S000002839")
    # 4 active share classes across 24 quarters
    assert v500["class_uid"].n_unique() >= 4
    spreads = (
        v500.filter(pl.col("has_full_3m_returns"))
        .group_by("quarter")
        .agg((pl.col("quarterly_return_pct").max() - pl.col("quarterly_return_pct").min()).alias("spread_pct"))
    )
    # Quarterly spread across 4 Vanguard 500 share classes should be <= 15 bps/quarter (<=5 bps/mo)
    assert spreads["spread_pct"].max() <= 0.15


def test_stock_exposure_no_nan_inf_and_alphabet_facebook_present() -> None:
    se = pl.read_parquet(PANEL_DIR / "stock_passive_exposure.parquet")
    for col in [
        "passive_holdings_lag_usd",
        "passive_flow_usd",
        "passive_flow_sr_usd",
        "passive_flow_to_holdings_ratio",
    ]:
        s = se[col].drop_nulls()
        assert not s.is_nan().any(), f"NaN detected in {col}"
        assert not s.is_infinite().any(), f"Inf detected in {col}"

    # Verify Meta/FB (0001326801) and Alphabet (0001652044) present in all 24 quarters,
    # and legacy Google Inc. (0001288776) NOT present in 2020Q1-2025Q4!
    assert se.filter(pl.col("issuer_cik") == "0001326801").height == 24
    assert se.filter(pl.col("issuer_cik") == "0001652044").height == 24
    assert se.filter(pl.col("issuer_cik") == "0001288776").height == 0


def test_benchmark_tna_reconciliation_and_issuer_resolution_quality() -> None:
    fq = pl.read_parquet(PANEL_DIR / "fund_quarter_panel.parquet")
    # Median cross-panel flow-TNA reconciliation error after redemption sign normalization < 0.50%
    med_err = fq["flow_tna_reconcil_err_pct"].drop_nulls().median()
    assert med_err < 0.50, f"Median TNA reconciliation error too high: {med_err:.4f}%"

    # Benchmarks median value-weighted issuer resolution >= 99.5% (XBI >= 98.0%)
    for name, fuid in BENCHMARK_FUNDS.items():
        med_res = fq.filter(pl.col("fund_uid") == fuid)["issuer_resolution_vw_pct"].median()
        thresh = 98.0 if name == "XBI" else 99.5
        assert med_res >= thresh, f"{name} median issuer resolution {med_res:.4f}% < {thresh}%"


def test_tier5_lei_zero_lookahead_and_exposure_coverage_columns() -> None:
    from nport_panel.config import INTERIM_DIR

    # 1. Verify Tier 5 LEI fallback has ZERO look-ahead (earliest_filed_date <= row.filed_date)
    hld = pl.read_parquet(INTERIM_DIR / "eligible_holdings_resolved.parquet")
    lei_map = pl.read_parquet(INTERIM_DIR / "lei_fallback_map.parquet")
    assert "earliest_filed_date" in lei_map.columns
    t5 = hld.filter(pl.col("issuer_link_tier") == "tier5_lei_fallback").join(
        lei_map.select("issuer_lei", "earliest_filed_date"), on="issuer_lei", how="left"
    )
    assert t5.filter(pl.col("earliest_filed_date") > pl.col("filed_date")).height == 0

    # 2. Verify matched-denominator coverage columns, count invariant, & max_flow_filed_date
    for fname in ("stock_passive_exposure.parquet", "stock_passive_exposure_realtime.parquet"):
        se = pl.read_parquet(PANEL_DIR / fname)
        for col in (
            "passive_holdings_with_flows_lag_usd",
            "flow_coverage_value_share",
            "passive_flow_to_matched_holdings_ratio",
            "max_flow_filed_date",
        ):
            assert col in se.columns, f"Missing {col} in {fname}"
        cov = se["flow_coverage_value_share"].drop_nulls()
        assert (cov >= 0.0).all() and (cov <= 1.0 + 1e-9).all()
        assert se.filter(pl.col("n_passive_funds_with_flows") > pl.col("n_passive_funds")).height == 0

    # 3. Verify strict causal issuer-evidence invariant on quarter-start holdings table:
    #    - Exact Astra edge cases (2023Q3 Ferguson, 2024Q3 Ferguson LEI, 2025Q4 Alphabet GOOG)
    #    - Full truncated-future replay on real 2024Q3 data (deleting all post-2024-07-01
    #      observations, post-2024-07-01 cusip_map rows, all retrospective cusip_map columns,
    #      and all post-2024-07-01 holdings must yield 100% row-for-row identical assignments!)
    from datetime import date

    from nport_panel.config import ZIPLIME_SECMASTER_DIR
    from nport_panel.issuer_link import (
        load_secmaster_observations,
        resolve_holdings_issuers_by_quarter,
    )

    causal_hld = pl.read_parquet(INTERIM_DIR / "eligible_holdings_resolved_causal.parquet")
    assert "quarter" in causal_hld.columns

    # Edge case 1: May 26, 2023 Ferguson (G3421J106) in 2023Q3 must remain unresolved (ticker began Oct 2023)
    ferg_2023 = causal_hld.filter(
        (pl.col("quarter") == "2023Q3")
        & (pl.col("cusip") == "G3421J106")
        & (pl.col("filed_date") == date(2023, 5, 26))
    )
    assert ferg_2023.height > 0
    assert ferg_2023.filter(pl.col("issuer_cik").is_not_null()).height == 0

    # Edge case 2: June 27, 2024 CUSIP-less U.S. EC Ferguson ($923,769.90, LEI 213800DU1LGY3R2S2X42) in 2024Q3
    # must resolve to 0001832433 via causal Tier 5 LEI (not erased by Sept 2024 redomiciliation conflict!)
    ferg_2024 = causal_hld.filter(
        (pl.col("quarter") == "2024Q3")
        & (pl.col("asset_category") == "EC")
        & (pl.col("investment_country") == "US")
        & (pl.col("filed_date") == date(2024, 6, 27))
        & (pl.col("issuer_lei") == "213800DU1LGY3R2S2X42")
        & pl.col("cusip").is_null()
    )
    assert ferg_2024.height > 0
    assert ferg_2024["issuer_cik"].unique().to_list() == ["0001832433"]
    assert ferg_2024["issuer_link_tier"].unique().to_list() == ["tier5_lei_fallback"]

    # Edge case 3: June 30, 2025 Alphabet GOOG (02079K107) in 2025Q4 resolves causally to 0001652044
    goog_2025 = causal_hld.filter(
        (pl.col("quarter") == "2025Q4")
        & (pl.col("asset_category") == "EC")
        & (pl.col("investment_country") == "US")
        & (pl.col("cusip") == "02079K107")
        & (pl.col("report_date") == date(2025, 6, 30))
    )
    assert goog_2025.height > 0
    assert goog_2025["issuer_cik"].unique().to_list() == ["0001652044"]

    # Edge case 4: 2023Q1 System1 (0001805833) must NOT include SPDR ETF 78468R101 (reused ticker SST);
    # published 2023Q1 realtime flow exposure for 0001805833 must be positive (~+$88,385)
    assert (
        causal_hld.filter(
            (pl.col("quarter") == "2023Q1")
            & (pl.col("cusip") == "78468R101")
            & (pl.col("issuer_cik") == "0001805833")
        ).height
        == 0
    )
    se_rt = pl.read_parquet(PANEL_DIR / "stock_passive_exposure_realtime.parquet")
    sys1_23q1 = se_rt.filter(
        (pl.col("issuer_cik") == "0001805833") & (pl.col("quarter") == "2023Q1")
    )
    assert sys1_23q1.height == 1
    assert sys1_23q1["passive_flow_usd"][0] > 0.0

    # Edge case 5: 2024Q1 Hallmark Financial (40624Q302, FTD first_seen=2023-12-19, published ~Jan 15)
    # must NOT resolve via Tier 1 by 2024-01-01; resolves via causal Tier 3 (40624Q) to 0000819913
    hall_24q1 = causal_hld.filter(
        (pl.col("quarter") == "2024Q1")
        & (pl.col("asset_category") == "EC")
        & (pl.col("investment_country") == "US")
        & (pl.col("cusip") == "40624Q302")
    )
    assert hall_24q1.height > 0
    assert hall_24q1.filter(pl.col("issuer_link_tier") == "tier1_cusip_ticker_dated").height == 0
    assert hall_24q1["issuer_cik"].unique().to_list() == ["0000819913"]

    # Edge case 6: ProShares ETFs (74347R206, 74347R107) must NEVER resolve to Pluri (0001158780)
    assert (
        causal_hld.filter(
            pl.col("cusip").is_in(["74347R206", "74347R107"])
            & (pl.col("issuer_cik") == "0001158780")
        ).height
        == 0
    )
    # Edge case 7: Same-year XBRL former_name (Krispy Kreme 0001857154, Apr 26 2021 in Aug 18 10-Q)
    # must be omitted from causal bridge at 2021-07-01
    from nport_panel.issuer_link import build_causal_bridge_as_of, ftd_published_date_expr

    obs_all_chk = load_secmaster_observations(ZIPLIME_SECMASTER_DIR)
    b_21q3 = build_causal_bridge_as_of(
        date(2021, 7, 1),
        observations=obs_all_chk.filter(pl.col("cik") == "0001857154"),
        cusip_map=pl.DataFrame(schema={"cusip": pl.String, "ticker": pl.String, "first_seen": pl.Date}),
    )
    assert b_21q3.cik_names is not None
    assert "0001857154" not in b_21q3.cik_names

    # Direct publication-date truncated-future replay on real 2024Q3 (q_start = 2024-07-01)
    cutoff_24q3 = date(2024, 7, 1)
    obs_trunc = obs_all_chk.filter(
        (pl.col("kind") != "former_name")
        & (pl.col("observed_on") <= cutoff_24q3)
        & (pl.col("pub_date") <= cutoff_24q3)
    )
    cm_trunc = (
        pl.read_parquet(ZIPLIME_SECMASTER_DIR / "data" / "cusip_map" / "*.parquet")
        .select("cusip", "ticker", "first_seen")
        .filter(ftd_published_date_expr("first_seen") <= cutoff_24q3)
    )
    rt_panel = pl.read_parquet(PANEL_DIR / "fund_quarter_panel_realtime.parquet")
    quarters_upto_24q3 = generate_quarters((2020, 1), (2024, 3))
    q_labels_upto = [q["quarter"] for q in quarters_upto_24q3]
    qa_trunc = (
        rt_panel.filter(pl.col("quarter").is_in(q_labels_upto))
        .select("quarter", pl.col("lagged_accession_number").alias("accession_number"))
        .unique()
    )
    # Use ONLY holdings from quarters <= 2024Q3 (filed_date <= 2024-07-01)
    h_trunc_in = (
        causal_hld.filter(pl.col("quarter").is_in(q_labels_upto))
        .drop(["quarter", "issuer_cik", "issuer_link_tier"])
        .unique(subset=["accession_number", "holding_id"])
    )
    # Build just 2024Q3 using all seen accessions <= 2024Q3 (same causal inputs as full build)
    replay_24q3 = resolve_holdings_issuers_by_quarter(
        holdings=h_trunc_in,
        quarter_accessions=qa_trunc.with_columns(
            pl.when(pl.col("quarter") == "2024Q3")
            .then(pl.lit("2024Q3"))
            .otherwise(pl.lit("2024Q2"))
            .alias("quarter")
        ),
        quarters=[
            {"quarter": "2024Q2", "q_start": date(2024, 4, 1)},
            {"quarter": "2024Q3", "q_start": cutoff_24q3},
        ],
        observations=obs_trunc,
        cusip_map=cm_trunc,
    ).filter(pl.col("quarter") == "2024Q3")

    saved_24q3 = causal_hld.filter(pl.col("quarter") == "2024Q3").select(
        "accession_number",
        "holding_id",
        pl.col("issuer_cik").alias("saved_cik"),
        pl.col("issuer_link_tier").alias("saved_tier"),
    )
    cmp_24q3 = saved_24q3.join(
        replay_24q3.select("accession_number", "holding_id", "issuer_cik", "issuer_link_tier"),
        on=["accession_number", "holding_id"],
        how="full",
        coalesce=True,
    )
    assert cmp_24q3.height == saved_24q3.height
    n_diff_24q3 = cmp_24q3.filter(
        (pl.col("saved_cik").fill_null("__NONE__") != pl.col("issuer_cik").fill_null("__NONE__"))
        | (pl.col("saved_tier").fill_null("__NONE__") != pl.col("issuer_link_tier").fill_null("__NONE__"))
    ).height
    assert n_diff_24q3 == 0, f"Truncated-future replay differed on {n_diff_24q3} rows in 2024Q3"

    # 4. Verify SHA256SUMS.txt exists and covers all 5 Parquet files
    sha_file = PANEL_DIR / "SHA256SUMS.txt"
    assert sha_file.exists()
    lines = [ln.strip() for ln in sha_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert len(lines) == 5
