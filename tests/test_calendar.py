"""Unit tests for Module 6: calendar-quarter alignment and stock passive exposure."""

from __future__ import annotations

import math
from datetime import date, timedelta

import polars as pl
import pytest

from nport_panel.calendar import (
    aggregate_series_quarter_returns,
    compound_quarterly_class_returns,
    compute_stock_passive_exposure,
    generate_quarters,
    pair_lagged_holdings,
    quarter_spec,
    rollup_quarterly_flows,
)

# ---------------------------------------------------------------------------
# 1 & 2. quarter_spec & generate_quarters
# ---------------------------------------------------------------------------


def test_quarter_spec_leap_and_non_leap_years() -> None:
    q2020 = quarter_spec(2020, 1)
    assert q2020 == {
        "quarter": "2020Q1",
        "year": 2020,
        "q_num": 1,
        "q_start": date(2020, 1, 1),
        "q_end": date(2020, 3, 31),
        "month_ends": [date(2020, 1, 31), date(2020, 2, 29), date(2020, 3, 31)],
        "cutoff_realtime": date(2020, 1, 1),
        "cutoff_first_pub": date(2020, 3, 31) + timedelta(days=90),
    }

    q2024 = quarter_spec(2024, 1)
    assert q2024["month_ends"] == [date(2024, 1, 31), date(2024, 2, 29), date(2024, 3, 31)]

    q2021 = quarter_spec(2021, 1)
    assert q2021["month_ends"] == [date(2021, 1, 31), date(2021, 2, 28), date(2021, 3, 31)]

    q2025q4 = quarter_spec(2025, 4)
    assert q2025q4["q_start"] == date(2025, 10, 1)
    assert q2025q4["q_end"] == date(2025, 12, 31)
    assert q2025q4["month_ends"] == [date(2025, 10, 31), date(2025, 11, 30), date(2025, 12, 31)]
    assert q2025q4["cutoff_first_pub"] == date(2026, 3, 31)

    with pytest.raises(ValueError):
        quarter_spec(2020, 5)


def test_generate_quarters_default_24_quarters() -> None:
    qs = generate_quarters()
    assert len(qs) == 24
    assert qs[0]["quarter"] == "2020Q1"
    assert qs[-1]["quarter"] == "2025Q4"
    # Strictly ordered and unique
    labels = [q["quarter"] for q in qs]
    assert len(set(labels)) == 24
    for prev, curr in zip(qs, qs[1:]):
        assert prev["q_end"] + timedelta(days=1) == curr["q_start"]

    with pytest.raises(ValueError):
        generate_quarters((2025, 1), (2024, 4))


# ---------------------------------------------------------------------------
# 3. rollup_quarterly_flows
# ---------------------------------------------------------------------------


def test_rollup_quarterly_flows_full_partial_and_all_null() -> None:
    quarters = generate_quarters((2020, 1), (2020, 2))
    flows = pl.DataFrame(
        {
            "fund_uid": [
                # Fund A: full 3 months in 2020Q1
                "S000001", "S000001", "S000001",
                # Fund B: 2 months in 2020Q1 (partial)
                "S000002", "S000002",
                # Fund C: 3 rows in 2020Q1, all NULL -> net_flow_q MUST be NULL (not 0.0!)
                "S000003", "S000003", "S000003",
                # Fund D: genuine 0.0 flows -> net_flow_q == 0.0
                "S000004", "S000004", "S000004",
                # Out-of-range month (2019-12-31) -> excluded
                "S000001",
            ],
            "month_end": [
                date(2020, 1, 31), date(2020, 2, 29), date(2020, 3, 31),
                date(2020, 1, 31), date(2020, 3, 31),
                date(2020, 1, 31), date(2020, 2, 29), date(2020, 3, 31),
                date(2020, 1, 31), date(2020, 2, 29), date(2020, 3, 31),
                date(2019, 12, 31),
            ],
            "sales": [
                100.0, 200.0, 300.0,
                50.0, 75.0,
                None, None, None,
                0.0, 0.0, 0.0,
                999.0,
            ],
            "reinvestment": [
                10.0, 20.0, 30.0,
                5.0, 5.0,
                None, None, None,
                0.0, 0.0, 0.0,
                999.0,
            ],
            "redemption": [
                40.0, 50.0, 60.0,
                20.0, 10.0,
                None, None, None,
                0.0, 0.0, 0.0,
                999.0,
            ],
            "net_flow": [
                70.0, 170.0, 270.0,
                35.0, 70.0,
                None, None, None,
                0.0, 0.0, 0.0,
                999.0,
            ],
        }
    )

    res = rollup_quarterly_flows(flows, quarters)
    assert res.height == 4
    assert res.select(["fund_uid", "quarter"]).n_unique() == res.height

    rows = {r["fund_uid"]: r for r in res.to_dicts()}

    # Fund A: full 3 months, derived sales_minus_redemption_q = 600 - 150 = 450
    assert rows["S000001"]["quarter"] == "2020Q1"
    assert rows["S000001"]["sales_q"] == pytest.approx(600.0)
    assert rows["S000001"]["reinvestment_q"] == pytest.approx(60.0)
    assert rows["S000001"]["redemption_q"] == pytest.approx(150.0)
    assert rows["S000001"]["net_flow_q"] == pytest.approx(510.0)
    assert rows["S000001"]["sales_minus_redemption_q"] == pytest.approx(450.0)
    assert rows["S000001"]["n_flow_months"] == 3
    assert rows["S000001"]["has_full_3m_flows"] is True

    # Fund B: 2 months partial
    assert rows["S000002"]["net_flow_q"] == pytest.approx(105.0)
    assert rows["S000002"]["sales_minus_redemption_q"] == pytest.approx(95.0)
    assert rows["S000002"]["n_flow_months"] == 2
    assert rows["S000002"]["has_full_3m_flows"] is False

    # Fund C: all-NULL -> NULL, NOT 0.0
    assert rows["S000003"]["sales_q"] is None
    assert rows["S000003"]["reinvestment_q"] is None
    assert rows["S000003"]["redemption_q"] is None
    assert rows["S000003"]["net_flow_q"] is None
    assert rows["S000003"]["sales_minus_redemption_q"] is None
    assert rows["S000003"]["n_flow_months"] == 0
    assert rows["S000003"]["has_full_3m_flows"] is False

    # Fund D: genuine 0.0 -> 0.0 with 3 months
    assert rows["S000004"]["net_flow_q"] == pytest.approx(0.0)
    assert rows["S000004"]["n_flow_months"] == 3
    assert rows["S000004"]["has_full_3m_flows"] is True

    # Explicit sales_minus_redemption column is preserved directly
    flows_with_sr = flows.with_columns(pl.lit(11.0).alias("sales_minus_redemption"))
    res_sr = rollup_quarterly_flows(flows_with_sr, quarters)
    sr_rows = {r["fund_uid"]: r for r in res_sr.to_dicts()}
    assert sr_rows["S000001"]["sales_minus_redemption_q"] == pytest.approx(33.0)


# ---------------------------------------------------------------------------
# 4 & 5. compound_quarterly_class_returns & aggregate_series_quarter_returns
# ---------------------------------------------------------------------------


def test_compound_quarterly_class_returns_and_series_aggregate() -> None:
    quarters = generate_quarters((2020, 1), (2020, 1))
    returns = pl.DataFrame(
        {
            "fund_uid": [
                # Multi-class fund S000002839: Class A (full 3m), Class B (full 3m), Class C (2m partial)
                "S000002839", "S000002839", "S000002839",
                "S000002839", "S000002839", "S000002839",
                "S000002839", "S000002839",
                # Fund with all-NULL class
                "S999999999", "S999999999",
            ],
            "class_uid": [
                "C0001", "C0001", "C0001",
                "C0002", "C0002", "C0002",
                "C0003", "C0003",
                "SINGLE", "SINGLE",
            ],
            "month_end": [
                date(2020, 1, 31), date(2020, 2, 29), date(2020, 3, 31),
                date(2020, 1, 31), date(2020, 2, 29), date(2020, 3, 31),
                date(2020, 1, 31), date(2020, 2, 29),
                date(2020, 1, 31), date(2020, 2, 29),
            ],
            "total_return_pct": [
                10.0, -5.0, 2.0,
                10.05, -5.0, 2.0,
                1.0, 2.0,
                None, None,
            ],
        }
    )

    class_q = compound_quarterly_class_returns(returns, quarters)
    assert class_q.height == 4
    assert class_q.select(["fund_uid", "class_uid", "quarter"]).n_unique() == class_q.height

    by_key = {(r["fund_uid"], r["class_uid"]): r for r in class_q.to_dicts()}

    # Exact compounding: (1.10 * 0.95 * 1.02 - 1) * 100 = 6.59%
    expected_c1 = (1.10 * 0.95 * 1.02 - 1.0) * 100.0
    expected_c2 = (1.1005 * 0.95 * 1.02 - 1.0) * 100.0
    expected_c3 = (1.01 * 1.02 - 1.0) * 100.0

    assert by_key[("S000002839", "C0001")]["quarterly_return_pct"] == pytest.approx(expected_c1)
    assert by_key[("S000002839", "C0001")]["n_return_months"] == 3
    assert by_key[("S000002839", "C0001")]["has_full_3m_returns"] is True

    assert by_key[("S000002839", "C0002")]["quarterly_return_pct"] == pytest.approx(expected_c2)
    assert by_key[("S000002839", "C0002")]["has_full_3m_returns"] is True

    assert by_key[("S000002839", "C0003")]["quarterly_return_pct"] == pytest.approx(expected_c3)
    assert by_key[("S000002839", "C0003")]["n_return_months"] == 2
    assert by_key[("S000002839", "C0003")]["has_full_3m_returns"] is False

    # All-NULL returns -> NULL (not 0.0!)
    assert by_key[("S999999999", "SINGLE")]["quarterly_return_pct"] is None
    assert by_key[("S999999999", "SINGLE")]["n_return_months"] == 0
    assert by_key[("S999999999", "SINGLE")]["has_full_3m_returns"] is False

    # Series-level aggregate: median/min/max use full-3m classes (C0001, C0002) over partial C0003
    series_q = aggregate_series_quarter_returns(class_q)
    assert series_q.height == 2
    assert series_q.select(["fund_uid", "quarter"]).n_unique() == series_q.height

    s_rows = {r["fund_uid"]: r for r in series_q.to_dicts()}
    v500 = s_rows["S000002839"]
    assert v500["n_classes"] == 3
    assert v500["median_return_pct"] == pytest.approx((expected_c1 + expected_c2) / 2.0)
    assert v500["min_return_pct"] == pytest.approx(expected_c1)
    assert v500["max_return_pct"] == pytest.approx(expected_c2)
    assert v500["max_class_spread_bps"] == pytest.approx((expected_c2 - expected_c1) * 100.0)

    assert s_rows["S999999999"]["n_classes"] == 1
    assert s_rows["S999999999"]["median_return_pct"] is None
    assert s_rows["S999999999"]["max_class_spread_bps"] is None

    # Fallback when NO class has full 3m returns -> aggregates across all partial classes
    partial_only = class_q.filter(
        (pl.col("fund_uid") == "S000002839") & (~pl.col("has_full_3m_returns"))
    )
    series_partial = aggregate_series_quarter_returns(partial_only)
    assert series_partial.height == 1
    row_p = series_partial.to_dicts()[0]
    assert row_p["n_classes"] == 1
    assert row_p["median_return_pct"] == pytest.approx(expected_c3)
    assert row_p["max_class_spread_bps"] == pytest.approx(0.0)


# ---------------------------------------------------------------------------
# 6. pair_lagged_holdings
# ---------------------------------------------------------------------------


def test_pair_lagged_holdings_staleness_ties_and_vintage_cutoffs() -> None:
    quarters = generate_quarters((2020, 1), (2020, 1))  # q_start=2020-01-01, first_pub=2020-06-29

    filings = pl.DataFrame(
        {
            "fund_uid": [
                # Calendar-FYE fund: 2019-12-31 original (filed 2020-02-28) + later amendment (filed 2020-09-15)
                # Plus earlier 2019-09-30 report (staleness=93d, filed 2019-11-29 <= realtime 2020-01-01)
                "CAL_FUND", "CAL_FUND", "CAL_FUND",
                # Staggered-FYE fund: 2019-10-31 (staleness = 62d, filed 2019-12-20 <= realtime)
                "STAG_FUND",
                # Stale fund: 2019-09-27 (staleness = 96d > 95d -> excluded!)
                "STALE_FUND",
                # Tie-break fund: two filings for same report_date and filed_date (original vs amendment)
                "TIE_FUND", "TIE_FUND",
                # Boundary exact 95d: 2019-09-28 -> staleness = 95d (included)
                "BOUND_95",
            ],
            "accession_number": [
                "ACC_CAL_SEP", "ACC_CAL_ORIG", "ACC_CAL_AMEND_LATE",
                "ACC_STAG",
                "ACC_STALE",
                "ACC_TIE_ORIG", "ACC_TIE_AMEND",
                "ACC_BOUND_95",
            ],
            "report_date": [
                date(2019, 9, 30), date(2019, 12, 31), date(2019, 12, 31),
                date(2019, 10, 31),
                date(2019, 9, 27),
                date(2019, 12, 31), date(2019, 12, 31),
                date(2019, 9, 28),
            ],
            "filed_date": [
                date(2019, 11, 29), date(2020, 2, 28), date(2020, 9, 15),
                date(2019, 12, 20),
                date(2019, 11, 20),
                date(2020, 2, 25), date(2020, 2, 25),
                date(2019, 11, 25),
            ],
            "is_amendment": [
                False, False, True,
                False,
                False,
                False, True,
                False,
            ],
            "net_assets": [
                900.0, 1000.0, 1050.0,
                500.0,
                300.0,
                700.0, 710.0,
                400.0,
            ],
            "us_equity_share": [
                0.98, 0.99, 0.995,
                0.95,
                0.90,
                0.92, 0.93,
                0.91,
            ],
        }
    )

    # 1. No cutoff (ex-post latest): CAL_FUND picks late amendment; STALE_FUND excluded
    unfiltered = pair_lagged_holdings(filings, quarters, max_staleness_days=95, cutoff_field=None)
    assert unfiltered.select(["fund_uid", "quarter"]).n_unique() == unfiltered.height
    u_rows = {r["fund_uid"]: r for r in unfiltered.to_dicts()}
    assert set(u_rows.keys()) == {"CAL_FUND", "STAG_FUND", "TIE_FUND", "BOUND_95"}
    assert u_rows["CAL_FUND"]["lagged_accession_number"] == "ACC_CAL_AMEND_LATE"
    assert u_rows["CAL_FUND"]["holdings_staleness_days"] == 1
    assert u_rows["CAL_FUND"]["is_calendar_fye"] is True
    assert u_rows["CAL_FUND"]["lagged_us_equity_share"] == pytest.approx(0.995)

    assert u_rows["STAG_FUND"]["lagged_accession_number"] == "ACC_STAG"
    assert u_rows["STAG_FUND"]["holdings_staleness_days"] == 62
    assert u_rows["STAG_FUND"]["is_calendar_fye"] is False

    # Same-day tie broken by is_amendment DESC -> amendment wins
    assert u_rows["TIE_FUND"]["lagged_accession_number"] == "ACC_TIE_AMEND"
    assert u_rows["TIE_FUND"]["lagged_net_assets"] == pytest.approx(710.0)

    # Exact 95-day boundary included
    assert u_rows["BOUND_95"]["holdings_staleness_days"] == 95
    assert u_rows["BOUND_95"]["is_calendar_fye"] is False

    # 2. First-published vintage cutoff (2020-06-29):
    # CAL_FUND gets ACC_CAL_ORIG (filed 2020-02-28 <= 2020-06-29), NOT late 2020-09-15 amendment!
    first_pub = pair_lagged_holdings(
        filings, quarters, max_staleness_days=95, cutoff_field="cutoff_first_pub"
    )
    fp_rows = {r["fund_uid"]: r for r in first_pub.to_dicts()}
    assert fp_rows["CAL_FUND"]["lagged_accession_number"] == "ACC_CAL_ORIG"
    assert fp_rows["CAL_FUND"]["lagged_net_assets"] == pytest.approx(1000.0)
    assert fp_rows["CAL_FUND"]["holdings_staleness_days"] == 1
    assert fp_rows["CAL_FUND"]["is_calendar_fye"] is True

    # 3. Strict real-time cutoff (2020-01-01):
    # CAL_FUND's 2019-12-31 filing (filed 2020-02-28) is NOT yet observable -> falls back to
    # 2019-09-30 (filed 2019-11-29 <= 2020-01-01, staleness = 93d <= 95d).
    # TIE_FUND's filings were filed in Feb 2020 -> completely excluded under realtime cutoff!
    realtime = pair_lagged_holdings(
        filings, quarters, max_staleness_days=95, cutoff_field="cutoff_realtime"
    )
    rt_rows = {r["fund_uid"]: r for r in realtime.to_dicts()}
    assert set(rt_rows.keys()) == {"CAL_FUND", "STAG_FUND", "BOUND_95"}
    assert rt_rows["CAL_FUND"]["lagged_accession_number"] == "ACC_CAL_SEP"
    assert rt_rows["CAL_FUND"]["holdings_staleness_days"] == 93
    assert rt_rows["CAL_FUND"]["is_calendar_fye"] is False
    assert rt_rows["STAG_FUND"]["lagged_accession_number"] == "ACC_STAG"

    # 4. report_date == q_start excluded, accession_number DESC tie-break, all optional cols preserved
    extra_filings = pl.DataFrame(
        {
            "fund_uid": ["ON_QSTART", "ACC_TIE", "ACC_TIE"],
            "accession_number": ["ACC_ON_QSTART", "0001-20-000001", "0001-20-000002"],
            "report_date": [date(2020, 1, 1), date(2019, 12, 31), date(2019, 12, 31)],
            "filed_date": [date(2020, 2, 1), date(2020, 2, 1), date(2020, 2, 1)],
            "is_amendment": [False, True, True],
            "net_assets": [100.0, 200.0, 210.0],
            "total_assets": [105.0, 205.0, 215.0],
            "cash_not_reported": [1.0, 2.0, 3.0],
            "us_equity_share": [0.9, 0.91, 0.92],
            "us_equity_value_usd": [90.0, 182.0, 193.2],
            "total_holdings_value_usd": [99.0, 198.0, 207.0],
        }
    )
    extra_out = pair_lagged_holdings(extra_filings, quarters)
    assert extra_out.height == 1
    row = extra_out.to_dicts()[0]
    assert row["fund_uid"] == "ACC_TIE"
    assert row["lagged_accession_number"] == "0001-20-000002"
    assert row["lagged_total_assets"] == pytest.approx(215.0)
    assert row["lagged_cash_not_reported"] == pytest.approx(3.0)
    assert row["lagged_us_equity_share"] == pytest.approx(0.92)
    assert row["lagged_us_equity_value_usd"] == pytest.approx(193.2)
    assert row["lagged_total_holdings_value_usd"] == pytest.approx(207.0)


# ---------------------------------------------------------------------------
# 7. compute_stock_passive_exposure
# ---------------------------------------------------------------------------


def test_compute_stock_passive_exposure_dual_class_zero_value_and_cal_fye() -> None:
    panel = pl.DataFrame(
        {
            "fund_uid": ["F_CAL", "F_STAG", "F_ZERO_NAV", "F_NO_FLOW"],
            "quarter": ["2020Q1", "2020Q1", "2020Q1", "2020Q1"],
            "lagged_accession_number": ["ACC1", "ACC2", "ACC3", "ACC4"],
            "lagged_net_assets": [1000.0, 2000.0, 0.0, 500.0],
            "net_flow_q": [100.0, -200.0, 50.0, 80.0],
            "sales_minus_redemption_q": [90.0, -210.0, 50.0, 80.0],
            "has_full_3m_flows": [True, True, True, False],
            "holdings_staleness_days": [1, 62, 1, 1],
            "is_calendar_fye": [True, False, True, True],
            "fund_structure": ["N1A_ETF", "N1A_MF", "N1A_ETF", "UIT_ETF"],
            "flow_max_filed_date": [
                date(2020, 5, 20),
                date(2020, 6, 15),
                date(2020, 5, 18),
                date(2020, 6, 29),
            ],
        }
    )

    holdings = pl.DataFrame(
        {
            "accession_number": [
                # F_CAL holds GOOG ($100) + GOOGL ($150) -> collapsed to $250 for 0001652044
                "ACC1", "ACC1",
                # F_CAL holds a non-US equity (filtered out) and a bond (filtered out) and NULL cik (filtered out)
                "ACC1", "ACC1", "ACC1",
                # F_STAG holds Alphabet ($400) and a zero-valued position in AAPL ($0.0)
                "ACC2", "ACC2",
                # F_ZERO_NAV holds Alphabet ($0.0 -> w=0.0, no NaN!) and MSFT ($50.0 -> nav<=0 so w=None, no Inf!)
                "ACC3", "ACC3",
                # F_NO_FLOW holds Alphabet ($50.0), but has_full_3m_flows == False -> no flow contrib
                "ACC4",
            ],
            "asset_category": [
                "EC", "EC",
                "EC", "DBT", "EC",
                "EC", "EC",
                "EC", "EC",
                "EC",
            ],
            "investment_country": [
                "US", "US",
                "GB", "US", "US",
                "US", "US",
                "US", "US",
                "US",
            ],
            "issuer_cik": [
                "0001652044", "0001652044",
                "0009999999", "0001652044", None,
                "0001652044", "0000320193",
                "0001652044", "0000789019",
                "0001652044",
            ],
            "value_usd": [
                100.0, 150.0,
                500.0, 999.0, 300.0,
                400.0, 0.0,
                0.0, 50.0,
                50.0,
            ],
        }
    )

    out = compute_stock_passive_exposure(panel, holdings)
    assert out.select(["issuer_cik", "quarter"]).n_unique() == out.height
    rows = {r["issuer_cik"]: r for r in out.to_dicts()}
    assert set(rows.keys()) == {"0001652044", "0000320193", "0000789019"}

    # --- Alphabet (0001652044) ---
    # F_CAL: value=250 (100+150), w=250/1000=0.25, flow=0.25*100=25.0, sr=0.25*90=22.5, cal_fye=True, stale=1
    # F_STAG: value=400, w=400/2000=0.20, flow=0.20*(-200)=-40.0, sr=0.20*(-210)=-42.0, cal_fye=False, stale=62
    # F_ZERO_NAV: value=0.0, w=0.0 (safe!), flow=0.0*50=0.0, sr=0.0*50=0.0, cal_fye=True, stale=1
    # F_NO_FLOW: value=50, w=50/500=0.10, has_full_3m_flows=False -> flow=None, cal_fye=True, stale=1
    goog = rows["0001652044"]
    assert goog["passive_holdings_lag_usd"] == pytest.approx(700.0)
    # Matched holdings denominator excludes F_NO_FLOW ($50) whose flow_contrib is None!
    assert goog["passive_holdings_with_flows_lag_usd"] == pytest.approx(650.0)
    assert goog["flow_coverage_value_share"] == pytest.approx(650.0 / 700.0)
    assert goog["passive_flow_usd"] == pytest.approx(25.0 - 40.0 + 0.0)
    assert goog["passive_flow_sr_usd"] == pytest.approx(22.5 - 42.0 + 0.0)
    assert goog["passive_flow_cal_fye_usd"] == pytest.approx(25.0 + 0.0)
    assert goog["passive_holdings_cal_fye_lag_usd"] == pytest.approx(250.0 + 0.0 + 50.0)
    assert goog["passive_flow_to_holdings_ratio"] == pytest.approx(-15.0 / 700.0)
    assert goog["passive_flow_to_matched_holdings_ratio"] == pytest.approx(-15.0 / 650.0)
    assert goog["n_passive_funds"] == 3  # F_CAL, F_STAG, F_NO_FLOW have value_usd > 0
    assert goog["n_passive_funds_total_rows"] == 4  # includes F_ZERO_NAV (value_usd == 0)
    assert goog["n_passive_funds_with_flows"] == 2  # F_CAL, F_STAG (positive positions with flows)
    assert goog["n_passive_funds_with_flows"] <= goog["n_passive_funds"]
    # max_flow_filed_date is max across positive contributing funds only (excludes F_NO_FLOW)
    assert goog["max_flow_filed_date"] == date(2020, 6, 15)
    # Value-weighted staleness: (250*1 + 400*62 + 50*1) / 700
    assert goog["mean_staleness_days"] == pytest.approx((250.0 * 1 + 400.0 * 62 + 50.0 * 1) / 700.0)

    # --- AAPL (0000320193): only zero-value holding by F_STAG ---
    aapl = rows["0000320193"]
    assert aapl["passive_holdings_lag_usd"] == pytest.approx(0.0)
    assert aapl["passive_flow_usd"] == pytest.approx(0.0)
    assert not math.isnan(aapl["passive_flow_usd"])
    assert aapl["passive_flow_to_holdings_ratio"] is None
    assert aapl["n_passive_funds"] == 0
    assert aapl["n_passive_funds_total_rows"] == 1
    assert aapl["n_passive_funds_with_flows"] == 0
    assert aapl["max_flow_filed_date"] is None
    assert aapl["mean_staleness_days"] is None
    assert aapl["passive_holdings_cal_fye_lag_usd"] == pytest.approx(0.0)
    assert aapl["passive_flow_cal_fye_usd"] is None

    # --- MSFT (0000789019): held by F_ZERO_NAV ($50 > 0, nav=0 -> w=None, no Inf!) ---
    msft = rows["0000789019"]
    assert msft["passive_holdings_lag_usd"] == pytest.approx(50.0)
    assert msft["passive_flow_usd"] is None
    assert msft["passive_flow_sr_usd"] is None
    assert msft["passive_flow_cal_fye_usd"] is None
    assert msft["passive_flow_to_holdings_ratio"] is None
    assert msft["n_passive_funds"] == 1
    assert msft["n_passive_funds_total_rows"] == 1
    assert msft["n_passive_funds_with_flows"] == 0
    assert msft["mean_staleness_days"] == pytest.approx(1.0)


def test_empty_inputs_return_valid_schemas() -> None:
    quarters = generate_quarters((2020, 1), (2020, 1))

    empty_flows = pl.DataFrame(
        schema={
            "fund_uid": pl.String,
            "month_end": pl.Date,
            "sales": pl.Float64,
            "reinvestment": pl.Float64,
            "redemption": pl.Float64,
            "net_flow": pl.Float64,
        }
    )
    rf = rollup_quarterly_flows(empty_flows, quarters)
    assert rf.is_empty()
    assert "net_flow_q" in rf.columns and "has_full_3m_flows" in rf.columns

    empty_returns = pl.DataFrame(
        schema={
            "fund_uid": pl.String,
            "class_uid": pl.String,
            "month_end": pl.Date,
            "total_return_pct": pl.Float64,
        }
    )
    cr = compound_quarterly_class_returns(empty_returns, quarters)
    assert cr.is_empty()
    sr = aggregate_series_quarter_returns(cr)
    assert sr.is_empty()

    empty_filings = pl.DataFrame(
        schema={
            "fund_uid": pl.String,
            "accession_number": pl.String,
            "report_date": pl.Date,
            "filed_date": pl.Date,
            "is_amendment": pl.Boolean,
            "net_assets": pl.Float64,
            "us_equity_share": pl.Float64,
        }
    )
    lh = pair_lagged_holdings(empty_filings, quarters)
    assert lh.is_empty()
    assert "lagged_us_equity_share" in lh.columns

    empty_panel = pl.DataFrame(
        schema={
            "fund_uid": pl.String,
            "quarter": pl.String,
            "lagged_accession_number": pl.String,
            "lagged_net_assets": pl.Float64,
            "net_flow_q": pl.Float64,
            "sales_minus_redemption_q": pl.Float64,
            "has_full_3m_flows": pl.Boolean,
            "holdings_staleness_days": pl.Int32,
            "is_calendar_fye": pl.Boolean,
            "fund_structure": pl.String,
        }
    )
    empty_holdings = pl.DataFrame(
        schema={
            "accession_number": pl.String,
            "asset_category": pl.String,
            "investment_country": pl.String,
            "issuer_cik": pl.String,
            "value_usd": pl.Float64,
        }
    )
    exp = compute_stock_passive_exposure(empty_panel, empty_holdings)
    assert exp.is_empty()
    assert "passive_flow_usd" in exp.columns
