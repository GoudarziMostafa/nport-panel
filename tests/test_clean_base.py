"""Unit tests for base N-PORT cleaning helpers (Module 2)."""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from nport_panel.clean_base import (
    build_filings_context,
    clean_filings,
    clean_flows,
    clean_holdings,
    clean_returns,
)


def _materialize(frame: pl.DataFrame | pl.LazyFrame) -> pl.DataFrame:
    return frame.collect() if isinstance(frame, pl.LazyFrame) else frame


def _sample_filings() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "accession_number": [
                "0001-20-000001",
                "0001-20-000002",
                "0001-20-000003",
                "0001-20-000004",
                "0001-20-000005",
            ],
            "registrant_cik": ["1064642", "884394", "1067839", "1041130", "936958"],
            "registrant_name": [
                "SPDR Series Trust",
                "SPDR S&P 500 ETF Trust",
                "N/A",
                "XX",
                "",
            ],
            "registrant_lei": ["549300REG1", "n/a", "NA", "XX", ""],
            "series_id": ["S000010018", None, "N/A", "", "XX"],
            "series_name": ["SPDR S&P Biotech ETF", "N/A", "n/a", "NA", "XX"],
            "series_lei": ["549300SER1", "N/A", "n/a", "NA", ""],
            "form_type": ["NPORT-P", "NPORT-P", "NPORT-P/A", "NPORT-P", "NPORT-P"],
            "is_amendment": [False, False, True, False, False],
            "report_date": [date(2019, 12, 31)] * 5,
            "filed_date": [
                date(2020, 2, 20),
                date(2020, 2, 21),
                date(2020, 2, 25),
                date(2020, 2, 22),
                date(2020, 2, 23),
            ],
            "net_assets": [4e9, 300e9, 90e9, 25e9, 18e9],
            "total_assets": [4.1e9, 301e9, 90.5e9, 25.1e9, 18.1e9],
            "total_liabilities": [0.1e9, 1e9, 0.5e9, 0.1e9, 0.1e9],
            "cash_not_reported": [1e6, 5e6, 2e6, 0.0, None],
        }
    )


@pytest.mark.parametrize("as_lazy", [False, True])
def test_clean_filings_sentinels_cik_and_fund_uid(as_lazy: bool) -> None:
    """Trap #1 sentinel cleanup, 10-digit CIK normalization, and canonical fund_uid."""
    raw = _sample_filings()
    frame = raw.lazy() if as_lazy else raw

    out_frame = clean_filings(frame)
    assert isinstance(out_frame, pl.LazyFrame) is as_lazy
    out = _materialize(out_frame)

    assert out["registrant_cik"].to_list() == [
        "0001064642",
        "0000884394",
        "0001067839",
        "0001041130",
        "0000936958",
    ]
    assert out["series_id"].to_list() == ["S000010018", None, None, None, None]
    assert out["fund_uid"].to_list() == [
        "S000010018",
        "CIK:0000884394",
        "CIK:0001067839",
        "CIK:0001041130",
        "CIK:0000936958",
    ]
    assert out["series_name"].to_list() == [
        "SPDR S&P Biotech ETF",
        None,
        None,
        None,
        None,
    ]
    assert out["series_lei"].to_list() == ["549300SER1", None, None, None, None]
    assert out["registrant_lei"].to_list() == ["549300REG1", None, None, None, None]
    assert out["registrant_name"].to_list() == [
        "SPDR Series Trust",
        "SPDR S&P 500 ETF Trust",
        None,
        None,
        None,
    ]


@pytest.mark.parametrize("as_lazy", [False, True])
def test_clean_filings_partial_schema(as_lazy: bool) -> None:
    """clean_filings handles schemas missing optional sentinel columns."""
    raw = pl.DataFrame(
        {
            "accession_number": ["0001-20-000001"],
            "registrant_cik": ["884394"],
            "series_id": ["N/A"],
        }
    )
    frame = raw.lazy() if as_lazy else raw
    out = _materialize(clean_filings(frame))
    assert out["registrant_cik"].to_list() == ["0000884394"]
    assert out["series_id"].to_list() == [None]
    assert out["fund_uid"].to_list() == ["CIK:0000884394"]


@pytest.mark.parametrize("as_lazy", [False, True])
def test_build_filings_context_dedups_by_accession(as_lazy: bool) -> None:
    filings = clean_filings(_sample_filings())
    # Duplicate first row and add an extra non-context column
    duplicated = pl.concat([filings, filings.head(1)]).with_columns(
        pl.lit("2020q1").alias("source_quarter")
    )
    frame = duplicated.lazy() if as_lazy else duplicated

    ctx_frame = build_filings_context(frame)
    assert isinstance(ctx_frame, pl.LazyFrame) is as_lazy
    ctx = _materialize(ctx_frame)

    assert ctx.height == 5
    assert ctx["accession_number"].n_unique() == 5
    assert "source_quarter" not in ctx.columns
    assert set(ctx.columns) == {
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
    }


@pytest.mark.parametrize("as_lazy", [False, True])
def test_clean_holdings_sentinels_dummy_cusips_trap6_and_static_cik_drop(
    as_lazy: bool,
) -> None:
    """Trap #1 (sentinels & dummy CUSIPs), Trap #6 (zero value_usd), static issuer_cik drop."""
    ctx = build_filings_context(clean_filings(_sample_filings()))

    holdings = pl.DataFrame(
        {
            "holding_id": ["h1", "h2", "h3", "h4", "h_orphan"],
            "accession_number": [
                "0001-20-000001",
                "0001-20-000002",
                "0001-20-000002",
                "0001-20-000003",
                "9999-99-999999",  # orphan not in filings_ctx
            ],
            "series_id": ["S000010018", "N/A", "N/A", "N/A", "S999999999"],
            "report_date": [date(2019, 12, 31)] * 5,
            "issuer_name": ["Apple Inc", "N/A", "Zero Valued Corp", "XX", "Orphan"],
            "issuer_title": ["Common Stock", "n/a", "", "NA", "Common"],
            "issuer_lei": ["549300AAPL", "N/A", "XX", "", "549300ORPH"],
            "cusip": ["037833100", "000000000", "999999999", " 59491810a ", "123456789"],
            "isin": ["us0378331005", "N/A", "XX", "us5949181045", "US1234567890"],
            "ticker": ["aapl", "n/a", "", "msft", "ORPH"],
            "other_identifier": ["N/A", "XX", "SEDOL123", "", "NA"],
            "investment_country": ["us", "XX", "N/A", "gb", "US"],
            "asset_category": ["ec", "dbt", "ec", "n/a", "EC"],
            "payoff_profile": ["Long", "N/A", "Short", "XX", "Long"],
            "issuer_cik": ["0000320193", "0000000001", None, "0000789019", "0000000002"],
            "issuer_cik_confidence": ["high", "low", None, "high", "high"],
            "value_usd": [1_000_000.0, 500_000.0, 0.0, -25_000.0, 100.0],
        }
    )

    h_frame = holdings.lazy() if as_lazy else holdings
    c_frame = ctx.lazy() if as_lazy else ctx

    out_frame = clean_holdings(h_frame, c_frame)
    assert isinstance(out_frame, pl.LazyFrame) is as_lazy
    out = _materialize(out_frame).sort("holding_id")

    # Inner join drops orphan accession; retains all 4 matched rows including value_usd == 0.0
    assert out["holding_id"].to_list() == ["h1", "h2", "h3", "h4"]
    assert 0.0 in out["value_usd"].to_list()
    assert out.filter(pl.col("holding_id") == "h3")["value_usd"].item() == 0.0

    # ZipLime static undated issuer_cik columns must be dropped
    assert "issuer_cik" not in out.columns
    assert "issuer_cik_confidence" not in out.columns

    # Sentinels stripped, uppercased, and dummy CUSIPs nullified
    assert out["issuer_name"].to_list() == ["Apple Inc", None, "Zero Valued Corp", None]
    assert out["issuer_title"].to_list() == ["Common Stock", None, None, None]
    assert out["issuer_lei"].to_list() == ["549300AAPL", None, None, None]
    assert out["cusip"].to_list() == ["037833100", None, None, "59491810A"]
    assert out["isin"].to_list() == ["US0378331005", None, None, "US5949181045"]
    assert out["ticker"].to_list() == ["AAPL", None, None, "MSFT"]
    assert out["other_identifier"].to_list() == [None, None, "SEDOL123", None]
    assert out["investment_country"].to_list() == ["US", None, None, "GB"]
    assert out["asset_category"].to_list() == ["EC", "DBT", "EC", None]
    assert out["payoff_profile"].to_list() == ["Long", None, "Short", None]

    # Filing context joined cleanly, replacing raw series_id
    assert out["registrant_cik"].to_list() == [
        "0001064642",
        "0000884394",
        "0000884394",
        "0001067839",
    ]
    assert out["series_id"].to_list() == ["S000010018", None, None, None]
    assert out["fund_uid"].to_list() == [
        "S000010018",
        "CIK:0000884394",
        "CIK:0000884394",
        "CIK:0001067839",
    ]
    assert out["is_amendment"].to_list() == [False, False, False, True]
    assert out["form_type"].to_list() == ["NPORT-P", "NPORT-P", "NPORT-P", "NPORT-P/A"]
    assert out["filed_date"].to_list() == [
        date(2020, 2, 20),
        date(2020, 2, 21),
        date(2020, 2, 21),
        date(2020, 2, 25),
    ]


def test_clean_holdings_mixed_frame_types() -> None:
    """Supports DataFrame with LazyFrame context and LazyFrame with DataFrame context."""
    ctx = build_filings_context(clean_filings(_sample_filings()))
    holdings = pl.DataFrame(
        {
            "accession_number": ["0001-20-000002"],
            "series_id": ["N/A"],
            "cusip": ["037833100"],
            "value_usd": [0.0],
        }
    )

    df_out = clean_holdings(holdings, ctx.lazy())
    assert isinstance(df_out, pl.DataFrame)
    assert df_out["fund_uid"].to_list() == ["CIK:0000884394"]

    lf_out = clean_holdings(holdings.lazy(), ctx)
    assert isinstance(lf_out, pl.LazyFrame)
    assert lf_out.collect()["fund_uid"].to_list() == ["CIK:0000884394"]


@pytest.mark.parametrize("as_lazy", [False, True])
def test_clean_flows_trap2_and_context_join(as_lazy: bool) -> None:
    """Trap #2: fabricated net_flow=0.0 becomes NULL when all 3 components are NULL,
    while partial non-null (including reinvestment-only) computes accurately."""
    ctx = build_filings_context(clean_filings(_sample_filings()))

    flows = pl.DataFrame(
        {
            "row_id": [1, 2, 3, 4, 5, 6, 7],
            "accession_number": [
                "0001-20-000001",  # all NULL -> net_flow=None, smr=None
                "0001-20-000001",  # genuine zeros -> net_flow=0.0, smr=0.0
                "0001-20-000002",  # reinvestment-only -> net_flow=250.0, smr=None
                "0001-20-000002",  # sales-only -> net_flow=1000.0, smr=1000.0
                "0001-20-000003",  # redemption-only -> net_flow=-400.0, smr=-400.0
                "0001-20-000004",  # all three present -> net_flow=700.0, smr=600.0
                "9999-99-999999",  # orphan dropped by inner join
            ],
            "series_id": ["S000010018", "S000010018", "N/A", "N/A", "N/A", "", "S999"],
            "filed_date": [date(1999, 1, 1)] * 7,  # stale raw filed_date replaced by ctx
            "month_end": [date(2019, 12, 31)] * 7,
            "sales": [None, 0.0, None, 1000.0, None, 1000.0, 50.0],
            "reinvestment": [None, 0.0, 250.0, None, None, 100.0, 10.0],
            "redemption": [None, 0.0, None, None, 400.0, 400.0, 5.0],
            # ZipLime fabricated 0.0 for the all-NULL row
            "net_flow": [0.0, 0.0, 250.0, 1000.0, -400.0, 700.0, 55.0],
        }
    )

    f_frame = flows.lazy() if as_lazy else flows
    c_frame = ctx.lazy() if as_lazy else ctx

    out_frame = clean_flows(f_frame, c_frame)
    assert isinstance(out_frame, pl.LazyFrame) is as_lazy
    out = _materialize(out_frame).sort("row_id")

    assert out["row_id"].to_list() == [1, 2, 3, 4, 5, 6]
    assert out["net_flow"].to_list() == [None, 0.0, 250.0, 1000.0, -400.0, 700.0]
    assert out["redemption_was_negative"].to_list() == [False, False, False, False, False, False]
    assert out["sales_minus_redemption"].to_list() == [
        None,
        0.0,
        None,
        1000.0,
        -400.0,
        600.0,
    ]
    assert out["fund_uid"].to_list() == [
        "S000010018",
        "S000010018",
        "CIK:0000884394",
        "CIK:0000884394",
        "CIK:0001067839",
        "CIK:0001041130",
    ]
    # filed_date comes from filings_ctx, not stale raw value
    assert out["filed_date"].to_list() == [
        date(2020, 2, 20),
        date(2020, 2, 20),
        date(2020, 2, 21),
        date(2020, 2, 21),
        date(2020, 2, 25),
        date(2020, 2, 22),
    ]


@pytest.mark.parametrize("as_lazy", [False, True])
def test_clean_flows_normalizes_negative_redemptions(as_lazy: bool) -> None:
    """Negative redemption sign convention (iShares / T. Rowe Price / MDY) is normalized to
    non-negative outflow magnitude so redemptions are subtracted, never added as inflows."""
    ctx = build_filings_context(clean_filings(_sample_filings()))
    flows = pl.DataFrame(
        {
            "accession_number": ["0001-20-000001", "0001-20-000002"],
            "series_id": ["S000010018", "N/A"],
            "filed_date": [date(1999, 1, 1), date(1999, 1, 1)],
            "month_end": [date(2023, 12, 31), date(2023, 12, 31)],
            "sales": [3_682_900_000.0, 1_000.0],
            "reinvestment": [0.0, 100.0],
            "redemption": [-5_661_400_000.0, 400.0],
            "net_flow": [9_344_300_000.0, 700.0],  # ZipLime double-counted negative redemption
        }
    )
    out = _materialize(clean_flows(flows.lazy() if as_lazy else flows, ctx)).sort("accession_number")
    assert out["redemption_was_negative"].to_list() == [True, False]
    assert out["redemption"].to_list() == [5_661_400_000.0, 400.0]
    assert out["net_flow"].to_list() == pytest.approx([-1_978_500_000.0, 700.0])
    assert out["sales_minus_redemption"].to_list() == pytest.approx([-1_978_500_000.0, 600.0])


@pytest.mark.parametrize("as_lazy", [False, True])
def test_clean_returns_class_uid_and_context_join(as_lazy: bool) -> None:
    """clean_returns strips sentinels on class_id, maps NULL/sentinel -> 'SINGLE',
    and joins filing context."""
    ctx = build_filings_context(clean_filings(_sample_filings()))

    returns = pl.DataFrame(
        {
            "row_id": [1, 2, 3, 4, 5, 6, 7],
            "accession_number": [
                "0001-20-000001",
                "0001-20-000001",
                "0001-20-000002",
                "0001-20-000003",
                "0001-20-000004",
                "0001-20-000005",
                "9999-99-999999",
            ],
            "series_id": ["S000010018", "S000010018", "N/A", "n/a", "", "XX", "S999"],
            "filed_date": [date(1999, 1, 1)] * 7,
            "class_id": [" C000001111 ", "C000002222", None, "N/A", "XX", "", "C999"],
            "month_end": [date(2019, 12, 31)] * 7,
            "total_return_pct": [2.5, 2.52, 3.0, 3.5, 1.2, 1.8, 0.0],
        }
    )

    r_frame = returns.lazy() if as_lazy else returns
    c_frame = ctx.lazy() if as_lazy else ctx

    out_frame = clean_returns(r_frame, c_frame)
    assert isinstance(out_frame, pl.LazyFrame) is as_lazy
    out = _materialize(out_frame).sort("row_id")

    assert out["row_id"].to_list() == [1, 2, 3, 4, 5, 6]
    assert out["class_id"].to_list() == [
        "C000001111",
        "C000002222",
        None,
        None,
        None,
        None,
    ]
    assert out["class_uid"].to_list() == [
        "C000001111",
        "C000002222",
        "SINGLE",
        "SINGLE",
        "SINGLE",
        "SINGLE",
    ]
    assert out["fund_uid"].to_list() == [
        "S000010018",
        "S000010018",
        "CIK:0000884394",
        "CIK:0001067839",
        "CIK:0001041130",
        "CIK:0000936958",
    ]
    assert out["filed_date"].to_list() == [
        date(2020, 2, 20),
        date(2020, 2, 20),
        date(2020, 2, 21),
        date(2020, 2, 25),
        date(2020, 2, 22),
        date(2020, 2, 23),
    ]
