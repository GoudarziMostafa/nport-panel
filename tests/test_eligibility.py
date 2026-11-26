"""Unit and integration tests for Module 4 (src/nport_panel/eligibility.py)."""

from __future__ import annotations

import zipfile
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from nport_panel.config import SEC_NCEN_DIR
from nport_panel.eligibility import (
    NCEN_COLUMNS,
    classify_eligibility,
    compute_us_equity_share,
    load_all_ncen,
    parse_ncen_zip,
    rank_ncen_as_of,
)

NCEN_2020Q1 = SEC_NCEN_DIR / "2020q1_ncen.zip"
NCEN_2025Q1 = SEC_NCEN_DIR / "2025q1_ncen.zip"


def _write_synthetic_ncen_zip(
    zip_path: Path,
    *,
    submissions: list[dict[str, str]],
    registrants: list[dict[str, str]],
    funds: list[dict[str, str]] | None = None,
    etfs: list[dict[str, str]] | None = None,
    shares: list[dict[str, str]] | None = None,
    uits: list[dict[str, str]] | None = None,
) -> Path:
    """Create a minimal synthetic SEC Form N-CEN ZIP archive for deterministic tests."""

    def _to_tsv(rows: list[dict[str, str]], headers: list[str]) -> str:
        lines = ["\t".join(headers)]
        for r in rows:
            lines.append("\t".join(r.get(h, "") for h in headers))
        return "\n".join(lines) + "\n"

    sub_hdr = [
        "ACCESSION_NUMBER",
        "SUBMISSION_TYPE",
        "CIK",
        "FILING_DATE",
        "REPORT_ENDING_PERIOD",
    ]
    reg_hdr = [
        "ACCESSION_NUMBER",
        "REGISTRANT_NAME",
        "CIK",
        "INVESTMENT_COMPANY_TYPE",
    ]
    fri_hdr = [
        "FUND_ID",
        "ACCESSION_NUMBER",
        "FUND_NAME",
        "SERIES_ID",
        "IS_ETF",
        "IS_INDEX",
        "IS_MULTI_INVERSE_INDEX",
        "IS_INTERVAL",
        "IS_FUND_OF_FUND",
        "IS_MASTER_FEEDER",
        "IS_MONEY_MARKET",
        "IS_TARGET_DATE",
    ]
    etf_hdr = ["FUND_ID", "FUND_NAME", "SERIES_ID"]
    shr_hdr = ["FUND_ID", "CLASS_NAME", "CLASS_ID", "TICKER"]
    uit_hdr = ["ACCESSION_NUMBER", "SERIES_ID", "IS_SEPERATE_ACCT"]

    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("SUBMISSION.tsv", _to_tsv(submissions, sub_hdr))
        zf.writestr("REGISTRANT.tsv", _to_tsv(registrants, reg_hdr))
        zf.writestr("FUND_REPORTED_INFO.tsv", _to_tsv(funds or [], fri_hdr))
        zf.writestr("ETF.tsv", _to_tsv(etfs or [], etf_hdr))
        zf.writestr("SHARES_OUTSTANDING.tsv", _to_tsv(shares or [], shr_hdr))
        zf.writestr("UIT.tsv", _to_tsv(uits or [], uit_hdr))
    return zip_path


# ---------------------------------------------------------------------------
# Trap #5: Cross-quarter N-CEN amendments & strict point-in-time observability
# ---------------------------------------------------------------------------


def test_cross_quarter_ncen_amendment_no_lookahead(tmp_path: Path) -> None:
    """Trap #5: N-CEN/A in a later receipt quarter supersedes ONLY on/after its filing_date."""
    q1_zip = _write_synthetic_ncen_zip(
        tmp_path / "2020q1_ncen.zip",
        submissions=[
            {
                "ACCESSION_NUMBER": "0001000001-20-000010",
                "SUBMISSION_TYPE": "N-CEN",
                "CIK": "0001000001",
                "FILING_DATE": "15-MAR-2020",
                "REPORT_ENDING_PERIOD": "31-DEC-2019",
            }
        ],
        registrants=[
            {
                "ACCESSION_NUMBER": "0001000001-20-000010",
                "REGISTRANT_NAME": "Test Index Trust",
                "CIK": "0001000001",
                "INVESTMENT_COMPANY_TYPE": "N-1A",
            }
        ],
        funds=[
            {
                "FUND_ID": "0001000001-20-000010_0001000001_S000099001",
                "ACCESSION_NUMBER": "0001000001-20-000010",
                "FUND_NAME": "Test Index Fund",
                "SERIES_ID": "S000099001",
                "IS_INDEX": "N",  # Initial erroneous filing omitted IS_INDEX=Y
                "IS_ETF": "N",
            }
        ],
    )

    # Later receipt quarter (2020q3) contains an amendment for the same 31-DEC-2019 period
    q3_zip = _write_synthetic_ncen_zip(
        tmp_path / "2020q3_ncen.zip",
        submissions=[
            {
                "ACCESSION_NUMBER": "0001000001-20-000099",
                "SUBMISSION_TYPE": "N-CEN/A",
                "CIK": "0001000001",
                "FILING_DATE": "2020-07-10",  # ISO fallback format also tested here
                "REPORT_ENDING_PERIOD": "2019-12-31",
            }
        ],
        registrants=[
            {
                "ACCESSION_NUMBER": "0001000001-20-000099",
                "REGISTRANT_NAME": "Test Index Trust",
                "CIK": "0001000001",
                "INVESTMENT_COMPANY_TYPE": "N-1A",
            }
        ],
        funds=[
            {
                "FUND_ID": "0001000001-20-000099_0001000001_S000099001",
                "ACCESSION_NUMBER": "0001000001-20-000099",
                "FUND_NAME": "Test Index Fund",
                "SERIES_ID": "S000099001",
                "IS_INDEX": "Y",  # Corrected in amendment
                "IS_ETF": "N",
            }
        ],
    )

    all_ncen = load_all_ncen(tmp_path, zip_paths=[q1_zip, q3_zip])
    assert all_ncen.height == 2
    assert all_ncen.columns == NCEN_COLUMNS

    # Before original filing: fund not yet observable
    before_orig = rank_ncen_as_of(all_ncen, date(2020, 3, 14))
    assert before_orig.height == 0

    # After original filing, BEFORE amendment (e.g. 2020-07-09): MUST NOT leak amendment
    before_amend = rank_ncen_as_of(all_ncen, date(2020, 7, 9))
    assert before_amend.height == 1
    row_before = before_amend.to_dicts()[0]
    assert row_before["accession_number"] == "0001000001-20-000010"
    assert row_before["is_amendment"] is False
    assert row_before["is_index"] is False
    assert row_before["is_ncen_passive_candidate"] is False
    assert row_before["source_quarter"] == "2020q1"

    # On/after amendment filing_date (2020-07-10): amendment supersedes cross-quarter!
    on_amend = rank_ncen_as_of(all_ncen, date(2020, 7, 10))
    assert on_amend.height == 1
    row_after = on_amend.to_dicts()[0]
    assert row_after["accession_number"] == "0001000001-20-000099"
    assert row_after["is_amendment"] is True
    assert row_after["is_index"] is True
    assert row_after["is_ncen_passive_candidate"] is True
    assert row_after["source_quarter"] == "2020q3"


def test_rank_ncen_tiebreaks_and_newer_period(tmp_path: Path) -> None:
    """Verify deterministic tie-breaks: report_ending_period > filing_date > is_amendment > accession."""
    z = _write_synthetic_ncen_zip(
        tmp_path / "2021q1_ncen.zip",
        submissions=[
            # Same day N-CEN vs N-CEN/A for 2020-12-31
            {
                "ACCESSION_NUMBER": "0001000002-21-000050",
                "SUBMISSION_TYPE": "N-CEN",
                "CIK": "0001000002",
                "FILING_DATE": "10-MAR-2021",
                "REPORT_ENDING_PERIOD": "31-DEC-2020",
            },
            {
                "ACCESSION_NUMBER": "0001000002-21-000010",  # Lower accession, but IS amendment
                "SUBMISSION_TYPE": "N-CEN/A",
                "CIK": "0001000002",
                "FILING_DATE": "10-MAR-2021",
                "REPORT_ENDING_PERIOD": "31-DEC-2020",
            },
            # Later filing_date for an OLDER report_ending_period should NOT beat newer period
            {
                "ACCESSION_NUMBER": "0001000002-21-000099",
                "SUBMISSION_TYPE": "N-CEN/A",
                "CIK": "0001000002",
                "FILING_DATE": "20-MAR-2021",
                "REPORT_ENDING_PERIOD": "31-DEC-2019",
            },
        ],
        registrants=[
            {
                "ACCESSION_NUMBER": acc,
                "REGISTRANT_NAME": "Tie Trust",
                "CIK": "0001000002",
                "INVESTMENT_COMPANY_TYPE": "N-1A",
            }
            for acc in [
                "0001000002-21-000050",
                "0001000002-21-000010",
                "0001000002-21-000099",
            ]
        ],
        funds=[
            {
                "FUND_ID": f"{acc}_0001000002_S000099002",
                "ACCESSION_NUMBER": acc,
                "FUND_NAME": "Tie Fund",
                "SERIES_ID": "S000099002",
                "IS_INDEX": "Y",
            }
            for acc in [
                "0001000002-21-000050",
                "0001000002-21-000010",
                "0001000002-21-000099",
            ]
        ],
    )

    df = parse_ncen_zip(z)
    ranked = rank_ncen_as_of(df, date(2021, 4, 1))
    assert ranked.height == 1
    assert ranked["accession_number"][0] == "0001000002-21-000010"
    assert ranked["report_ending_period"][0] == date(2020, 12, 31)
    assert ranked["is_amendment"][0] is True


# ---------------------------------------------------------------------------
# Exclusion flags: leveraged/inverse, money market, fund-of-funds, non-N-1A
# ---------------------------------------------------------------------------


def test_exclusion_flags_override_is_index(tmp_path: Path) -> None:
    """Leveraged/inverse, money market, and fund-of-funds are excluded even when IS_INDEX=Y."""
    z = _write_synthetic_ncen_zip(
        tmp_path / "2022q1_ncen.zip",
        submissions=[
            {
                "ACCESSION_NUMBER": "0002000001-22-000001",
                "SUBMISSION_TYPE": "N-CEN",
                "CIK": "0002000001",
                "FILING_DATE": "01-MAR-2022",
                "REPORT_ENDING_PERIOD": "31-DEC-2021",
            },
            {
                "ACCESSION_NUMBER": "0002000002-22-000001",
                "SUBMISSION_TYPE": "N-CEN",
                "CIK": "0002000002",
                "FILING_DATE": "01-MAR-2022",
                "REPORT_ENDING_PERIOD": "31-DEC-2021",
            },
        ],
        registrants=[
            {
                "ACCESSION_NUMBER": "0002000001-22-000001",
                "REGISTRANT_NAME": "Open End Trust",
                "CIK": "0002000001",
                "INVESTMENT_COMPANY_TYPE": "N-1A",
            },
            {
                "ACCESSION_NUMBER": "0002000002-22-000001",
                "REGISTRANT_NAME": "Closed End Trust",
                "CIK": "0002000002",
                "INVESTMENT_COMPANY_TYPE": "N-2",
            },
        ],
        funds=[
            # Clean passive index mutual fund (null exclusion flags -> not excluded)
            {
                "FUND_ID": "0002000001-22-000001_0002000001_S000010001",
                "ACCESSION_NUMBER": "0002000001-22-000001",
                "FUND_NAME": "Clean Index MF",
                "SERIES_ID": "S000010001",
                "IS_INDEX": "Y",
            },
            # Clean passive index ETF
            {
                "FUND_ID": "0002000001-22-000001_0002000001_S000010002",
                "ACCESSION_NUMBER": "0002000001-22-000001",
                "FUND_NAME": "Clean Index ETF",
                "SERIES_ID": "S000010002",
                "IS_INDEX": "Y",
                "IS_ETF": "Y",
            },
            # Leveraged/inverse index ETF -> EXCLUDED
            {
                "FUND_ID": "0002000001-22-000001_0002000001_S000010003",
                "ACCESSION_NUMBER": "0002000001-22-000001",
                "FUND_NAME": "3x Leveraged Index ETF",
                "SERIES_ID": "S000010003",
                "IS_INDEX": "Y",
                "IS_ETF": "Y",
                "IS_MULTI_INVERSE_INDEX": "Y",
            },
            # Money market index -> EXCLUDED
            {
                "FUND_ID": "0002000001-22-000001_0002000001_S000010004",
                "ACCESSION_NUMBER": "0002000001-22-000001",
                "FUND_NAME": "Index Money Market",
                "SERIES_ID": "S000010004",
                "IS_INDEX": "Y",
                "IS_MONEY_MARKET": "Y",
            },
            # Fund of funds index -> EXCLUDED
            {
                "FUND_ID": "0002000001-22-000001_0002000001_S000010005",
                "ACCESSION_NUMBER": "0002000001-22-000001",
                "FUND_NAME": "Target Date Index FoF",
                "SERIES_ID": "S000010005",
                "IS_INDEX": "Y",
                "IS_FUND_OF_FUND": "Y",
                "IS_TARGET_DATE": "Y",
            },
            # Active N-1A equity fund -> EXCLUDED
            {
                "FUND_ID": "0002000001-22-000001_0002000001_S000010006",
                "ACCESSION_NUMBER": "0002000001-22-000001",
                "FUND_NAME": "Active Growth Fund",
                "SERIES_ID": "S000010006",
                "IS_INDEX": "",
            },
            # Closed-end N-2 with IS_INDEX=Y -> OTHER, EXCLUDED
            {
                "FUND_ID": "0002000002-22-000001_0002000002_S000020001",
                "ACCESSION_NUMBER": "0002000002-22-000001",
                "FUND_NAME": "Closed End Index",
                "SERIES_ID": "S000020001",
                "IS_INDEX": "Y",
            },
        ],
    )

    df = parse_ncen_zip(z)
    by_uid = {r["fund_uid"]: r for r in df.to_dicts()}

    assert by_uid["S000010001"]["fund_structure"] == "N1A_MUTUAL_FUND"
    assert by_uid["S000010001"]["is_ncen_passive_candidate"] is True

    assert by_uid["S000010002"]["fund_structure"] == "N1A_ETF"
    assert by_uid["S000010002"]["is_ncen_passive_candidate"] is True

    assert by_uid["S000010003"]["is_multi_inverse_index"] is True
    assert by_uid["S000010003"]["is_ncen_passive_candidate"] is False

    assert by_uid["S000010004"]["is_money_market"] is True
    assert by_uid["S000010004"]["is_ncen_passive_candidate"] is False

    assert by_uid["S000010005"]["is_fund_of_fund"] is True
    assert by_uid["S000010005"]["is_target_date"] is True
    assert by_uid["S000010005"]["is_ncen_passive_candidate"] is False

    assert by_uid["S000010006"]["is_index"] is None
    assert by_uid["S000010006"]["is_ncen_passive_candidate"] is False

    assert by_uid["S000020001"]["fund_structure"] == "OTHER"
    assert by_uid["S000020001"]["is_ncen_passive_candidate"] is False


# ---------------------------------------------------------------------------
# Real SEC N-CEN archives: UIT ETFs (SPY, QQQ, DIA, MDY) & Vanguard 500
# ---------------------------------------------------------------------------


@pytest.mark.realdata
@pytest.mark.skipif(
    not (NCEN_2020Q1.exists() and NCEN_2025Q1.exists()),
    reason="Raw SEC N-CEN control archives not present locally",
)
@pytest.mark.parametrize(
    "zip_path,expected_quarter",
    [
        (NCEN_2020Q1, "2020q1"),
        (NCEN_2025Q1, "2025q1"),
    ],
)
def test_real_ncen_uit_etfs_and_vanguard_500(
    zip_path: Path, expected_quarter: str
) -> None:
    """Verify SPY, QQQ, DIA, MDY (UIT_ETF) and Vanguard 500 (S000002839) in real SEC ZIPs."""
    assert zip_path.exists(), f"Expected real SEC N-CEN ZIP at {zip_path}"
    df = parse_ncen_zip(zip_path)
    assert df.columns == NCEN_COLUMNS
    assert df.height > 6000
    assert df["source_quarter"].unique().to_list() == [expected_quarter]

    # No duplicate (accession_number, fund_uid) rows
    assert df.select(["accession_number", "fund_uid"]).n_unique() == df.height

    # All 4 major UIT equity ETFs must be recovered with canonical CIK: fund_uid
    uit_expected = {
        "CIK:0000884394": "SPDR S&P 500",
        "CIK:0001067839": "QQQ",
        "CIK:0001041130": "DOW JONES",
        "CIK:0000936958": "MIDCAP 400",
    }
    for uid, name_substr in uit_expected.items():
        rows = df.filter(pl.col("fund_uid") == uid)
        assert rows.height >= 1, f"Missing UIT ETF {uid} in {zip_path.name}"
        row = rows.to_dicts()[0]
        assert row["investment_company_type"] == "S-6"
        assert row["fund_structure"] == "UIT_ETF"
        assert row["is_etf"] is True
        assert row["is_ncen_passive_candidate"] is True
        assert name_substr.lower() in (row["fund_name"] or "").lower()
        assert row["filing_date"] is not None
        assert row["report_ending_period"] is not None

    # Vanguard 500 Index Fund (S000002839): multi-class N-1A index fund with ETF share class (VOO)
    v500_rows = df.filter(pl.col("fund_uid") == "S000002839")
    assert v500_rows.height == 1
    v500 = v500_rows.to_dicts()[0]
    assert v500["investment_company_type"] == "N-1A"
    assert v500["fund_structure"] == "N1A_ETF"
    assert v500["is_index"] is True
    assert v500["is_etf"] is True
    assert v500["is_ncen_passive_candidate"] is True
    assert v500["n_share_classes"] >= 3
    assert v500["is_hybrid_etf_share_class"] is True
    assert "VOO" in (v500["tickers"] or "")
    assert "VFIAX" in (v500["tickers"] or "")


@pytest.mark.realdata
@pytest.mark.skipif(
    not (NCEN_2020Q1.exists() and NCEN_2025Q1.exists()),
    reason="Raw SEC N-CEN control archives not present locally",
)
def test_real_ncen_load_and_rank_across_two_quarters() -> None:
    """Loading 2020q1 + 2025q1 and ranking as-of 2020 vs 2025 selects the proper vintage."""
    combined = load_all_ncen(SEC_NCEN_DIR, zip_paths=[NCEN_2020Q1, NCEN_2025Q1])

    # As of 2020-04-01: only 2020q1 filings are observable
    asof_2020 = rank_ncen_as_of(combined, date(2020, 4, 1))
    assert asof_2020["fund_uid"].n_unique() == asof_2020.height
    assert (asof_2020["filing_date"] <= date(2020, 4, 1)).all()
    spy_2020 = asof_2020.filter(pl.col("fund_uid") == "CIK:0000884394").to_dicts()[0]
    assert spy_2020["source_quarter"] == "2020q1"
    assert spy_2020["report_ending_period"] == date(2019, 12, 31)

    # As of 2025-04-01: 2025q1 supersedes 2020q1 for SPY and Vanguard 500
    asof_2025 = rank_ncen_as_of(combined, date(2025, 4, 1))
    assert asof_2025["fund_uid"].n_unique() == asof_2025.height
    spy_2025 = asof_2025.filter(pl.col("fund_uid") == "CIK:0000884394").to_dicts()[0]
    assert spy_2025["source_quarter"] == "2025q1"
    assert spy_2025["report_ending_period"] == date(2024, 12, 31)

    v500_2025 = asof_2025.filter(pl.col("fund_uid") == "S000002839").to_dicts()[0]
    assert v500_2025["source_quarter"] == "2025q1"


# ---------------------------------------------------------------------------
# Lagged U.S. equity share & eligibility classification (70% / 80% / 90%)
# ---------------------------------------------------------------------------


def test_compute_us_equity_share_and_edge_cases() -> None:
    """Test U.S. equity share calculation, zero-value holdings (Trap #6), net_assets==0, and LazyFrame."""
    filings = pl.DataFrame(
        {
            "accession_number": ["ACC1", "ACC2", "ACC3", "ACC4", "ACC5"],
            "registrant_cik": ["0000884394", "0000036405", "0000036405", "0000036405", "0000036405"],
            "series_id": [None, "S000000001", "S000000002", "S000000003", "S000000004"],
            "report_date": [date(2024, 12, 31)] * 5,
            "net_assets": [1000.0, 1000.0, 0.0, None, 500.0],
        }
    )

    holdings = pl.DataFrame(
        {
            "accession_number": [
                # ACC1 (SPY): 950 US EC + 0-value US EC (Trap #6) + 50 non-US EC -> 0.95
                "ACC1",
                "ACC1",
                "ACC1",
                # ACC2: 750 US EC + 200 US DBT + 50 XX -> 0.75
                "ACC2",
                "ACC2",
                "ACC2",
                # ACC3: net_assets == 0 -> us_equity_share NULL
                "ACC3",
                # ACC4: net_assets is NULL -> us_equity_share NULL
                "ACC4",
                # ACC5: no holdings rows at all -> 0.0
            ],
            "asset_category": ["EC", "EC", "EC", "EC", "DBT", "EC", "EC", "EC"],
            "investment_country": ["US", "US", "GB", "US", "US", "XX", "US", "US"],
            "value_usd": [950.0, 0.0, 50.0, 750.0, 200.0, 50.0, 100.0, 100.0],
        }
    )

    # Eager DataFrame path
    res = compute_us_equity_share(holdings, filings)
    assert isinstance(res, pl.DataFrame)
    by_acc = {r["accession_number"]: r for r in res.to_dicts()}

    assert by_acc["ACC1"]["fund_uid"] == "CIK:0000884394"
    assert by_acc["ACC1"]["us_equity_value_usd"] == pytest.approx(950.0)
    assert by_acc["ACC1"]["total_holdings_value_usd"] == pytest.approx(1000.0)
    assert by_acc["ACC1"]["n_holdings"] == 3  # Zero-valued holding retained!
    assert by_acc["ACC1"]["n_us_ec_holdings"] == 2
    assert by_acc["ACC1"]["us_equity_share"] == pytest.approx(0.95)

    assert by_acc["ACC2"]["us_equity_value_usd"] == pytest.approx(750.0)
    assert by_acc["ACC2"]["us_equity_share"] == pytest.approx(0.75)

    assert by_acc["ACC3"]["us_equity_share"] is None
    assert by_acc["ACC4"]["us_equity_share"] is None

    assert by_acc["ACC5"]["n_holdings"] == 0
    assert by_acc["ACC5"]["us_equity_value_usd"] == pytest.approx(0.0)
    assert by_acc["ACC5"]["us_equity_share"] == pytest.approx(0.0)

    # LazyFrame path preserves LazyFrame type and produces identical results
    res_lazy = compute_us_equity_share(holdings.lazy(), filings.lazy())
    assert isinstance(res_lazy, pl.LazyFrame)
    assert res_lazy.collect().equals(res)


def test_classify_eligibility_thresholds_and_sensitivity() -> None:
    """Verify 70%/80%/90% flags and custom min_us_equity_share threshold."""
    ncen_as_of = pl.DataFrame(
        {
            "accession_number": ["NC1", "NC2", "NC3", "NC4", "NC5", "NC6"],
            "fund_uid": ["F_95", "F_82", "F_75", "F_NONPASSIVE", "F_ZERO_NAV", "F_NO_NPORT"],
            "fund_structure": [
                "UIT_ETF",
                "N1A_ETF",
                "N1A_MUTUAL_FUND",
                "N1A_MUTUAL_FUND",
                "N1A_ETF",
                "UIT_ETF",
            ],
            "is_ncen_passive_candidate": [True, True, True, False, True, True],
        }
    )

    lagged_eq = pl.DataFrame(
        {
            "accession_number": ["NP1", "NP2", "NP3", "NP4", "NP5"],
            "fund_uid": ["F_95", "F_82", "F_75", "F_NONPASSIVE", "F_ZERO_NAV"],
            "report_date": [date(2024, 12, 31)] * 5,
            "net_assets": [1000.0, 1000.0, 1000.0, 1000.0, 0.0],
            "us_equity_value_usd": [950.0, 820.0, 750.0, 990.0, 100.0],
            "total_holdings_value_usd": [1000.0, 1000.0, 1000.0, 1000.0, 100.0],
            "n_holdings": [10, 10, 10, 10, 1],
            "n_us_ec_holdings": [9, 8, 7, 10, 1],
            "us_equity_share": [0.95, 0.82, 0.75, 0.99, None],
        }
    )

    # Default 80% threshold
    elig_80 = classify_eligibility(ncen_as_of, lagged_eq, min_us_equity_share=0.80)
    assert "ncen_accession_number" in elig_80.columns
    assert "nport_accession_number" in elig_80.columns
    by_uid = {r["fund_uid"]: r for r in elig_80.to_dicts()}

    # F_95: passes 70, 80, 90 and eligible
    assert by_uid["F_95"]["passes_us_eq_70"] is True
    assert by_uid["F_95"]["passes_us_eq_80"] is True
    assert by_uid["F_95"]["passes_us_eq_90"] is True
    assert by_uid["F_95"]["is_eligible_passive_us_equity"] is True

    # F_82: passes 70, 80 (not 90) and eligible at 0.80
    assert by_uid["F_82"]["passes_us_eq_70"] is True
    assert by_uid["F_82"]["passes_us_eq_80"] is True
    assert by_uid["F_82"]["passes_us_eq_90"] is False
    assert by_uid["F_82"]["is_eligible_passive_us_equity"] is True

    # F_75: passes 70 only, NOT eligible at 0.80
    assert by_uid["F_75"]["passes_us_eq_70"] is True
    assert by_uid["F_75"]["passes_us_eq_80"] is False
    assert by_uid["F_75"]["passes_us_eq_90"] is False
    assert by_uid["F_75"]["is_eligible_passive_us_equity"] is False

    # F_NONPASSIVE: passes 70/80/90 on equity share, but NOT passive candidate
    assert by_uid["F_NONPASSIVE"]["passes_us_eq_90"] is True
    assert by_uid["F_NONPASSIVE"]["is_eligible_passive_us_equity"] is False

    # F_ZERO_NAV and F_NO_NPORT: null equity share -> False everywhere (never NULL)
    for uid in ["F_ZERO_NAV", "F_NO_NPORT"]:
        assert by_uid[uid]["passes_us_eq_70"] is False
        assert by_uid[uid]["passes_us_eq_80"] is False
        assert by_uid[uid]["passes_us_eq_90"] is False
        assert by_uid[uid]["is_eligible_passive_us_equity"] is False

    # Sensitivity check: 70% threshold makes F_75 eligible; 90% threshold excludes F_82
    elig_70 = classify_eligibility(ncen_as_of, lagged_eq, min_us_equity_share=0.70)
    assert elig_70.filter(pl.col("fund_uid") == "F_75")["is_eligible_passive_us_equity"][0] is True

    elig_90 = classify_eligibility(ncen_as_of, lagged_eq, min_us_equity_share=0.90)
    assert elig_90.filter(pl.col("fund_uid") == "F_82")["is_eligible_passive_us_equity"][0] is False
    assert elig_90.filter(pl.col("fund_uid") == "F_95")["is_eligible_passive_us_equity"][0] is True
