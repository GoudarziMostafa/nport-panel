"""Unit tests for strict point-in-time deterministic deduplication (Module 3)."""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from nport_panel.dedup import (
    dedup_filings,
    dedup_flows,
    dedup_holdings,
    dedup_returns,
    select_as_of_filings_by_cutoff,
)


def _as_frame(df: pl.DataFrame, lazy: bool) -> pl.DataFrame | pl.LazyFrame:
    return df.lazy() if lazy else df


def _materialize(frame: pl.DataFrame | pl.LazyFrame, lazy: bool) -> pl.DataFrame:
    if lazy:
        assert isinstance(frame, pl.LazyFrame)
        return frame.collect()
    assert isinstance(frame, pl.DataFrame)
    return frame


# ---------------------------------------------------------------------------
# Trap #3: Deterministic same-day tie-breaking
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("lazy", [False, True])
def test_trap3_same_day_nport_p_vs_amendment(lazy: bool) -> None:
    """Same-day NPORT-P/A must beat NPORT-P even if NPORT-P has a higher accession_number."""
    df = pl.DataFrame(
        {
            "fund_uid": ["S000010018", "S000010018"],
            "report_date": [date(2023, 12, 31), date(2023, 12, 31)],
            "filed_date": [date(2024, 2, 20), date(2024, 2, 20)],
            "form_type": ["NPORT-P", "NPORT-P/A"],
            "is_amendment": [False, True],
            "accession_number": ["0001752724-24-999999", "0001752724-24-000001"],
            "net_assets": [100.0, 105.0],
        }
    )

    # Check both forward and reversed row orders for complete determinism.
    for candidate in (df, df.reverse()):
        out = _materialize(dedup_filings(_as_frame(candidate, lazy)), lazy)
        assert out.height == 1
        assert out["accession_number"].to_list() == ["0001752724-24-000001"]
        assert out["is_amendment"].to_list() == [True]
        assert out["net_assets"].to_list() == [105.0]


@pytest.mark.parametrize("lazy", [False, True])
def test_trap3_same_day_two_amendments_accession_tiebreak(lazy: bool) -> None:
    """Among two same-day NPORT-P/A filings, the lexicographically greater accession_number wins."""
    df = pl.DataFrame(
        {
            "fund_uid": ["S000006415", "S000006415", "S000006415"],
            "report_date": [date(2023, 12, 31)] * 3,
            "filed_date": [date(2024, 2, 25)] * 3,
            "form_type": ["NPORT-P/A", "NPORT-P/A", "NPORT-P"],
            "is_amendment": [True, True, False],
            "accession_number": [
                "0001752724-24-010001",
                "0001752724-24-010009",
                "0001752724-24-099999",
            ],
            "net_assets": [200.0, 210.0, 195.0],
        }
    )

    for candidate in (df, df.reverse()):
        out = _materialize(dedup_filings(_as_frame(candidate, lazy)), lazy)
        assert out.height == 1
        assert out["accession_number"].to_list() == ["0001752724-24-010009"]
        assert out["net_assets"].to_list() == [210.0]


def test_trap3_later_filed_date_beats_earlier_amendment() -> None:
    """filed_date DESC takes precedence over is_amendment DESC."""
    df = pl.DataFrame(
        {
            "fund_uid": ["CIK:0000884394", "CIK:0000884394"],
            "report_date": [date(2023, 12, 31), date(2023, 12, 31)],
            "filed_date": [date(2024, 2, 10), date(2024, 2, 20)],
            "is_amendment": [True, False],
            "accession_number": ["0001752724-24-099999", "0001752724-24-000001"],
            "net_assets": [400.0, 405.0],
        }
    )
    out = dedup_filings(df)
    assert out.height == 1
    assert out["filed_date"].to_list() == [date(2024, 2, 20)]
    assert out["accession_number"].to_list() == ["0001752724-24-000001"]


# ---------------------------------------------------------------------------
# Trap #4: Overlapping MON1..MON3 flow & return months on FYE change
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("lazy", [False, True])
def test_trap4_flows_overlapping_months_fye_change(lazy: bool) -> None:
    """Emulate S000000008 FYE change in late 2023: overlapping month_end across two report_dates."""
    # Filing A (report_date 2023-10-31, filed 2023-12-20): Aug, Sep, Oct 2023
    # Filing B (report_date 2023-12-31, filed 2024-02-20): Oct, Nov, Dec 2023 (overlaps Oct!)
    # Filing B/A (same-day amendment on 2024-02-20): revises Oct..Dec 2023
    flows = pl.DataFrame(
        {
            "fund_uid": ["S000000008"] * 9,
            "report_date": [
                date(2023, 10, 31),
                date(2023, 10, 31),
                date(2023, 10, 31),
                date(2023, 12, 31),
                date(2023, 12, 31),
                date(2023, 12, 31),
                date(2023, 12, 31),
                date(2023, 12, 31),
                date(2023, 12, 31),
            ],
            "month_end": [
                date(2023, 8, 31),
                date(2023, 9, 30),
                date(2023, 10, 31),
                date(2023, 10, 31),
                date(2023, 11, 30),
                date(2023, 12, 31),
                date(2023, 10, 31),
                date(2023, 11, 30),
                date(2023, 12, 31),
            ],
            "filed_date": [
                date(2023, 12, 20),
                date(2023, 12, 20),
                date(2023, 12, 20),
                date(2024, 2, 20),
                date(2024, 2, 20),
                date(2024, 2, 20),
                date(2024, 2, 20),
                date(2024, 2, 20),
                date(2024, 2, 20),
            ],
            "is_amendment": [
                False,
                False,
                False,
                False,
                False,
                False,
                True,
                True,
                True,
            ],
            "accession_number": [
                "0000000008-23-000100",
                "0000000008-23-000100",
                "0000000008-23-000100",
                "0000000008-24-000200",
                "0000000008-24-000200",
                "0000000008-24-000200",
                "0000000008-24-000199",
                "0000000008-24-000199",
                "0000000008-24-000199",
            ],
            "net_flow": [10.0, 20.0, 30.0, 31.0, 40.0, 50.0, 32.0, 41.0, 51.0],
        }
    )

    # Full history: 5 unique months, zero duplicate (fund_uid, month_end), Oct uses 2024-02-20 amendment.
    out_all = _materialize(dedup_flows(_as_frame(flows, lazy)), lazy).sort("month_end")
    assert out_all.height == 5
    assert out_all.select(["fund_uid", "month_end"]).n_unique() == out_all.height
    oct_row = out_all.filter(pl.col("month_end") == date(2023, 10, 31))
    assert oct_row["accession_number"].to_list() == ["0000000008-24-000199"]
    assert oct_row["net_flow"].to_list() == [32.0]

    # Point-in-time cutoff 2024-01-15: only Filing A is visible; Oct retains 30.0.
    out_pit = _materialize(
        dedup_flows(_as_frame(flows, lazy), as_of_date=date(2024, 1, 15)), lazy
    ).sort("month_end")
    assert out_pit.height == 3
    assert out_pit.select(["fund_uid", "month_end"]).n_unique() == out_pit.height
    assert out_pit["month_end"].to_list() == [
        date(2023, 8, 31),
        date(2023, 9, 30),
        date(2023, 10, 31),
    ]
    assert out_pit.filter(pl.col("month_end") == date(2023, 10, 31))["net_flow"].to_list() == [30.0]


@pytest.mark.parametrize("lazy", [False, True])
def test_trap4_returns_overlapping_months_by_class(lazy: bool) -> None:
    """Overlapping return months across FYE change deduplicate at (fund_uid, class_uid, month_end)."""
    returns = pl.DataFrame(
        {
            "fund_uid": ["S000000008"] * 8,
            "class_uid": [
                "C000000001",
                "C000000001",
                "C000000002",
                "C000000002",
                "C000000001",
                "C000000001",
                "C000000002",
                "C000000002",
            ],
            "month_end": [
                date(2023, 9, 30),
                date(2023, 10, 31),
                date(2023, 9, 30),
                date(2023, 10, 31),
                date(2023, 10, 31),
                date(2023, 11, 30),
                date(2023, 10, 31),
                date(2023, 11, 30),
            ],
            "filed_date": [
                date(2023, 12, 20),
                date(2023, 12, 20),
                date(2023, 12, 20),
                date(2023, 12, 20),
                date(2024, 2, 20),
                date(2024, 2, 20),
                date(2024, 2, 20),
                date(2024, 2, 20),
            ],
            "is_amendment": [False] * 8,
            "accession_number": [
                "0000000008-23-000100",
                "0000000008-23-000100",
                "0000000008-23-000100",
                "0000000008-23-000100",
                "0000000008-24-000200",
                "0000000008-24-000200",
                "0000000008-24-000200",
                "0000000008-24-000200",
            ],
            "total_return_pct": [1.0, -2.0, 1.02, -1.98, -2.05, 4.5, -2.03, 4.52],
        }
    )

    out = _materialize(dedup_returns(_as_frame(returns, lazy)), lazy).sort(
        ["class_uid", "month_end"]
    )
    assert out.height == 6  # 2 classes x 3 months (Sep, Oct, Nov)
    assert out.select(["fund_uid", "class_uid", "month_end"]).n_unique() == out.height

    oct_c1 = out.filter(
        (pl.col("class_uid") == "C000000001") & (pl.col("month_end") == date(2023, 10, 31))
    )
    oct_c2 = out.filter(
        (pl.col("class_uid") == "C000000002") & (pl.col("month_end") == date(2023, 10, 31))
    )
    assert oct_c1["total_return_pct"].to_list() == [-2.05]
    assert oct_c2["total_return_pct"].to_list() == [-2.03]

    # Verify custom class_col parameter works cleanly.
    renamed = returns.rename({"class_uid": "class_id"})
    out_custom = _materialize(
        dedup_returns(_as_frame(renamed, lazy), class_col="class_id"), lazy
    )
    assert out_custom.height == 6
    assert out_custom.select(["fund_uid", "class_id", "month_end"]).n_unique() == 6


# ---------------------------------------------------------------------------
# Trap #6: Holdings dedup preserves value_usd == 0.0 and never mixes filings
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("lazy", [False, True])
def test_trap6_dedup_holdings_preserves_zero_value_and_drops_superseded(lazy: bool) -> None:
    """Winning filing retains all rows (including value_usd == 0.0); losing filing dropped entirely."""
    holdings = pl.DataFrame(
        {
            "fund_uid": ["S000010018"] * 5,
            "report_date": [date(2024, 9, 30)] * 5,
            "filed_date": [
                date(2024, 11, 20),
                date(2024, 11, 20),
                date(2024, 11, 20),
                date(2025, 1, 10),
                date(2025, 1, 10),
            ],
            "is_amendment": [False, False, False, True, True],
            "accession_number": [
                "0001752724-24-000100",
                "0001752724-24-000100",
                "0001752724-24-000100",
                "0001752724-25-000005",
                "0001752724-25-000005",
            ],
            "cusip": ["111111111", "222222222", "333333333", "111111111", "444444444"],
            "value_usd": [1000.0, 500.0, 0.0, 1050.0, 0.0],
        }
    )

    # Before amendment (as_of_date = 2024-12-31): original filing's 3 rows (including 0.0) preserved.
    pre = _materialize(
        dedup_holdings(_as_frame(holdings, lazy), as_of_date=date(2024, 12, 31)), lazy
    ).sort("cusip")
    assert pre.height == 3
    assert pre["accession_number"].unique().to_list() == ["0001752724-24-000100"]
    assert pre["cusip"].to_list() == ["111111111", "222222222", "333333333"]
    assert pre["value_usd"].to_list() == [1000.0, 500.0, 0.0]

    # After amendment (as_of_date = 2025-01-10 or None): amended filing's 2 rows (including 0.0)
    # are kept, and position 222222222 from the superseded filing is completely gone.
    for cutoff in (date(2025, 1, 10), None):
        post = _materialize(dedup_holdings(_as_frame(holdings, lazy), as_of_date=cutoff), lazy).sort(
            "cusip"
        )
        assert post.height == 2
        assert post["accession_number"].unique().to_list() == ["0001752724-25-000005"]
        assert post["cusip"].to_list() == ["111111111", "444444444"]
        assert post["value_usd"].to_list() == [1050.0, 0.0]


# ---------------------------------------------------------------------------
# Strict as-of vintage isolation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("lazy", [False, True])
def test_strict_as_of_vintage_isolation(lazy: bool) -> None:
    """Future NPORT-P/A amendments remain invisible until as_of_date reaches their filed_date."""
    filings = pl.DataFrame(
        {
            "fund_uid": ["S000002839", "S000002839"],
            "report_date": [date(2019, 12, 31), date(2019, 12, 31)],
            "filed_date": [date(2020, 2, 25), date(2020, 9, 15)],
            "is_amendment": [False, True],
            "accession_number": ["0001752724-20-001000", "0001752724-20-009000"],
            "net_assets": [500_000.0, 501_250.0],
        }
    )

    # Day before original filing: invisible.
    r0 = _materialize(dedup_filings(_as_frame(filings, lazy), as_of_date=date(2020, 2, 24)), lazy)
    assert r0.height == 0

    # Exact filing date of original: original visible (inclusive <=).
    r1 = _materialize(dedup_filings(_as_frame(filings, lazy), as_of_date=date(2020, 2, 25)), lazy)
    assert r1["accession_number"].to_list() == ["0001752724-20-001000"]

    # Day before amendment: original still visible, amendment strictly invisible.
    r2 = _materialize(dedup_filings(_as_frame(filings, lazy), as_of_date=date(2020, 9, 14)), lazy)
    assert r2["accession_number"].to_list() == ["0001752724-20-001000"]
    assert r2["net_assets"].to_list() == [500_000.0]

    # Exact filing date of amendment: amendment becomes visible.
    r3 = _materialize(dedup_filings(_as_frame(filings, lazy), as_of_date=date(2020, 9, 15)), lazy)
    assert r3["accession_number"].to_list() == ["0001752724-20-009000"]
    assert r3["net_assets"].to_list() == [501_250.0]

    # Unbounded (None): latest amendment wins.
    r4 = _materialize(dedup_filings(_as_frame(filings, lazy), as_of_date=None), lazy)
    assert r4["accession_number"].to_list() == ["0001752724-20-009000"]


# ---------------------------------------------------------------------------
# Multi-quarter vintage helper: select_as_of_filings_by_cutoff
# ---------------------------------------------------------------------------


def test_select_as_of_filings_by_cutoff_q_start_and_q_end_plus_90d() -> None:
    """Multi-quarter cutoffs preserve strict vintage isolation for both q_start and q_end+90d."""
    filings = pl.DataFrame(
        {
            "fund_uid": ["S000010018", "S000010018", "S000010018", "CIK:0000884394"],
            "report_date": [
                date(2019, 12, 31),
                date(2019, 12, 31),
                date(2020, 3, 31),
                date(2019, 12, 31),
            ],
            "filed_date": [
                date(2020, 2, 20),  # 2019Q4 original
                date(2020, 9, 10),  # 2019Q4 restatement (must NOT leak into Q1/Q2/Q3 cutoffs)
                date(2020, 5, 22),  # 2020Q1 original
                date(2020, 2, 28),  # SPY 2019Q4 original
            ],
            "is_amendment": [False, True, False, False],
            "accession_number": [
                "0001752724-20-000010",
                "0001752724-20-000999",
                "0001752724-20-000200",
                "0000884394-20-000001",
            ],
            "net_assets": [4_000.0, 4_100.0, 3_500.0, 300_000.0],
        }
    )

    # Real-time q_start cutoffs
    cutoffs_q_start = pl.DataFrame(
        {
            "quarter": ["2020Q1", "2020Q2", "2020Q3", "2020Q4"],
            "as_of_date": [
                date(2020, 1, 1),
                date(2020, 4, 1),
                date(2020, 7, 1),
                date(2020, 10, 1),
            ],
        }
    )
    out = select_as_of_filings_by_cutoff(filings, cutoffs_q_start)

    # Zero duplicate (quarter, fund_uid, report_date) keys.
    assert out.select(["quarter", "fund_uid", "report_date"]).n_unique() == out.height

    # 2020Q1 (as_of 2020-01-01): nothing filed yet.
    assert out.filter(pl.col("quarter") == "2020Q1").height == 0

    # 2020Q2 (as_of 2020-04-01): both 2019-12-31 originals visible; 2020-03-31 & restatement hidden.
    q2 = out.filter(pl.col("quarter") == "2020Q2").sort("fund_uid")
    assert q2["fund_uid"].to_list() == ["CIK:0000884394", "S000010018"]
    assert q2.filter(pl.col("fund_uid") == "S000010018")["accession_number"].to_list() == [
        "0001752724-20-000010"
    ]

    # 2020Q3 (as_of 2020-07-01): 2020-03-31 now visible, 2019-12-31 still original (restatement hidden).
    q3_xbi_2019 = out.filter(
        (pl.col("quarter") == "2020Q3")
        & (pl.col("fund_uid") == "S000010018")
        & (pl.col("report_date") == date(2019, 12, 31))
    )
    assert q3_xbi_2019["accession_number"].to_list() == ["0001752724-20-000010"]
    assert out.filter(
        (pl.col("quarter") == "2020Q3") & (pl.col("report_date") == date(2020, 3, 31))
    ).height == 1

    # 2020Q4 (as_of 2020-10-01): 2019-12-31 restatement filed 2020-09-10 is now visible.
    q4_xbi_2019 = out.filter(
        (pl.col("quarter") == "2020Q4")
        & (pl.col("fund_uid") == "S000010018")
        & (pl.col("report_date") == date(2019, 12, 31))
    )
    assert q4_xbi_2019["accession_number"].to_list() == ["0001752724-20-000999"]
    assert q4_xbi_2019["net_assets"].to_list() == [4_100.0]

    # First-published outcome vintage (q_end + 90d): 2020Q1 outcome cutoff 2020-06-29
    # sees 2020-03-31 original and 2019-12-31 original, NOT the 2020-09-10 restatement.
    cutoffs_outcome = pl.DataFrame(
        {
            "quarter": ["2020Q1"],
            "as_of_date": [date(2020, 6, 29)],
        }
    )
    out_outcome = select_as_of_filings_by_cutoff(filings, cutoffs_outcome)
    assert out_outcome.height == 3
    xbi_2019_outcome = out_outcome.filter(
        (pl.col("fund_uid") == "S000010018") & (pl.col("report_date") == date(2019, 12, 31))
    )
    assert xbi_2019_outcome["accession_number"].to_list() == ["0001752724-20-000010"]


def test_select_as_of_filings_by_cutoff_edge_cases() -> None:
    """Empty inputs, duplicate quarters, and missing columns are handled cleanly."""
    filings = pl.DataFrame(
        schema={
            "fund_uid": pl.String,
            "report_date": pl.Date,
            "filed_date": pl.Date,
            "is_amendment": pl.Boolean,
            "accession_number": pl.String,
        }
    )
    cutoffs = pl.DataFrame({"quarter": ["2020Q1"], "as_of_date": [date(2020, 4, 1)]})

    out_empty = select_as_of_filings_by_cutoff(filings, cutoffs)
    assert out_empty.is_empty()
    assert out_empty.columns == [
        "quarter",
        "as_of_date",
        "fund_uid",
        "report_date",
        "filed_date",
        "is_amendment",
        "accession_number",
    ]

    dup_cutoffs = pl.DataFrame(
        {
            "quarter": ["2020Q1", "2020Q1"],
            "as_of_date": [date(2020, 1, 1), date(2020, 4, 1)],
        }
    )
    with pytest.raises(ValueError, match="unique 'quarter'"):
        select_as_of_filings_by_cutoff(filings, dup_cutoffs)

    with pytest.raises(ValueError, match="missing required column"):
        dedup_filings(pl.DataFrame({"fund_uid": ["S1"]}))
