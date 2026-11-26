"""Unit and integration tests for nport_panel.issuer_link."""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from nport_panel.calendar import quarter_spec
from nport_panel.config import BENCHMARK_FUNDS, ZIPLIME_NPORT_DIR, ZIPLIME_SECMASTER_DIR
from nport_panel.fund_identity import make_fund_uid_expr
from nport_panel.issuer_link import (
    TIER_1_CUSIP_TICKER_DATED,
    TIER_2_CUSIP_DIRECT_DATED,
    TIER_3_CUSIP6_DATED,
    TIER_4_TICKER_DATED,
    TIER_5_LEI_FALLBACK,
    DatedIssuerBridge,
    build_causal_bridge_as_of,
    build_dated_bridge,
    build_lei_fallback_map,
    ftd_published_date_expr,
    resolve_holdings_issuers,
    resolve_holdings_issuers_by_quarter,
)


def _make_cusip_map(rows: list[dict]) -> pl.DataFrame:
    schema = {
        "cusip": pl.String,
        "cusip6": pl.String,
        "ticker": pl.String,
        "cik": pl.String,
        "first_seen": pl.Date,
        "last_seen": pl.Date,
        "observations": pl.Int32,
        "match_method": pl.String,
        "match_confidence": pl.String,
        "looks_like_fund": pl.Boolean,
        "standard_symbol": pl.Boolean,
    }
    defaults = {
        "cusip6": None,
        "cik": None,
        "observations": 100,
        "match_method": "ticker_and_dates",
        "match_confidence": "high",
        "looks_like_fund": False,
        "standard_symbol": True,
    }
    normalized = []
    for r in rows:
        item = {**defaults, **r}
        if item["cusip6"] is None and item["cusip"] and len(item["cusip"]) >= 6:
            item["cusip6"] = item["cusip"][:6]
        normalized.append(item)
    return pl.DataFrame(normalized, schema=schema)


def _make_identifiers(rows: list[dict]) -> pl.DataFrame:
    schema = {
        "cik": pl.String,
        "kind": pl.String,
        "value": pl.String,
        "valid_from": pl.Date,
        "valid_to": pl.Date,
        "observations": pl.Int32,
    }
    defaults = {"kind": "ticker", "observations": 100}
    return pl.DataFrame([{**defaults, **r} for r in rows], schema=schema)


def test_zero_fanout_with_overlapping_spans() -> None:
    """Multiple overlapping CUSIP/ticker candidate spans must never cause join fan-out."""
    cm = _make_cusip_map(
        [
            {
                "cusip": "111111101",
                "ticker": "REUSE",
                "cik": "0000000100",
                "first_seen": date(2018, 1, 1),
                "last_seen": date(2022, 12, 31),
                "observations": 50,
            },
            {
                "cusip": "111111101",
                "ticker": "REUSE",
                "cik": "0000000200",
                "first_seen": date(2019, 1, 1),
                "last_seen": date(2023, 12, 31),
                "observations": 200,
            },
        ]
    )
    idf = _make_identifiers(
        [
            {
                "cik": "100",
                "value": "REUSE",
                "valid_from": date(2018, 1, 1),
                "valid_to": date(2021, 12, 31),
                "observations": 500,
            },
            {
                "cik": "200",
                "value": "REUSE",
                "valid_from": date(2019, 6, 1),
                "valid_to": date(2023, 12, 31),
                "observations": 1500,
            },
            {
                "cik": "300",
                "value": "REUSE",
                "valid_from": date(2019, 1, 1),
                "valid_to": date(2023, 12, 31),
                "observations": 1500,
            },
        ]
    )
    bridge = build_dated_bridge(cusip_map=cm, identifiers=idf, tolerance_days=200)
    assert isinstance(bridge, DatedIssuerBridge)
    assert bridge.cm_t1.height >= 4

    holdings = pl.DataFrame(
        {
            "holding_id": ["h1", "h2", "h3"],
            "cusip": ["111111101", "111111101", "111111101"],
            "report_date": [date(2020, 6, 30), date(2020, 6, 30), date(2018, 6, 30)],
            "issuer_cik": ["9999999999", "9999999999", "9999999999"],  # static poisoned col
        }
    )

    out = resolve_holdings_issuers(holdings, bridge, tolerance_days=200)
    assert out.height == holdings.height
    assert "_rid" not in out.columns
    # On 2020-06-30, CIK 0000000200 is exact_in_span, matches cm_cik, and has 1500 obs
    assert out["issuer_cik"][0] == "0000000200"
    assert out["issuer_cik"][1] == "0000000200"
    # On 2018-06-30, only CIK 0000000100 is exact_in_span
    assert out["issuer_cik"][2] == "0000000100"
    assert out["issuer_link_tier"].to_list() == [TIER_1_CUSIP_TICKER_DATED] * 3


def test_goog_pre_and_post_reorg_resolution() -> None:
    """GOOG 02079K107 resolves to Google Inc (2014) vs Alphabet Inc (2019) and ignores static CIK."""
    cm = _make_cusip_map(
        [
            {
                "cusip": "02079K107",
                "ticker": "GOOG",
                # Mirrors real ZipLime cusip_map where static cik points to pre-reorg Google Inc
                "cik": "0001288776",
                "first_seen": date(2014, 4, 3),
                "last_seen": date(2026, 10, 30),
                "observations": 1659,
                "match_method": "ticker_and_dates",
                "match_confidence": "high",
            }
        ]
    )
    idf = _make_identifiers(
        [
            {
                "cik": "0001288776",
                "value": "GOOG",
                "valid_from": date(2006, 1, 4),
                "valid_to": date(2015, 10, 5),
                "observations": 4379,
            },
            {
                "cik": "0001652044",
                "value": "GOOG",
                "valid_from": date(2015, 10, 8),
                "valid_to": date(2026, 11, 23),
                "observations": 1324,
            },
        ]
    )
    bridge = build_dated_bridge(cusip_map=cm, identifiers=idf)

    holdings = pl.DataFrame(
        {
            "cusip": ["02079K107", "02079K107", "02079K107"],
            "report_date": [date(2014, 12, 31), date(2015, 10, 31), date(2019, 12, 31)],
            # Deliberately wrong static ZipLime issuer_cik to verify it is never used
            "issuer_cik": ["0001652044", "0001288776", "0001288776"],
        }
    )

    out = resolve_holdings_issuers(holdings, bridge)
    assert out.height == 3
    assert out["issuer_cik"].to_list() == ["0001288776", "0001652044", "0001652044"]
    assert out["issuer_link_tier"].to_list() == [TIER_1_CUSIP_TICKER_DATED] * 3


def test_date_outside_tolerance_returns_none() -> None:
    """Dates beyond ±200 days of valid span must return None (zero undated leakage)."""
    cm = _make_cusip_map(
        [
            {
                "cusip": "222222101",
                "ticker": "ACME",
                "cik": "0000001234",
                "first_seen": date(2020, 1, 1),
                "last_seen": date(2020, 12, 31),
            }
        ]
    )
    idf = _make_identifiers(
        [
            {
                "cik": "0000001234",
                "value": "ACME",
                "valid_from": date(2020, 1, 1),
                "valid_to": date(2020, 12, 31),
                "observations": 50,
            }
        ]
    )
    bridge = build_dated_bridge(cusip_map=cm, identifiers=idf, tolerance_days=200)

    # 2020-01-01 - 200d = 2019-06-15; 2020-12-31 + 200d = 2021-07-19
    holdings = pl.DataFrame(
        {
            "cusip": ["222222101"] * 4,
            "ticker": ["ACME"] * 4,
            "report_date": [
                date(2019, 6, 14),  # 201 days before start -> None
                date(2019, 6, 15),  # exactly 200 days before start -> matches
                date(2021, 7, 19),  # exactly 200 days after end -> matches
                date(2021, 7, 20),  # 201 days after end -> None
            ],
        }
    )

    out = resolve_holdings_issuers(holdings, bridge, tolerance_days=200)
    assert out["issuer_cik"].to_list() == [None, "0000001234", "0000001234", None]
    assert out["issuer_link_tier"].to_list() == [
        None,
        TIER_1_CUSIP_TICKER_DATED,
        TIER_1_CUSIP_TICKER_DATED,
        None,
    ]


def test_tier2_direct_cusip_ranking_and_cik_lifespan_bound() -> None:
    """Tier 2 ranks high over medium, observations DESC, cik ASC, bounded by CIK lifespan."""
    cm = _make_cusip_map(
        [
            {
                "cusip": "333333101",
                "ticker": "NONSTD",
                "cik": "0000000500",
                "first_seen": date(2019, 1, 1),
                "last_seen": date(2023, 12, 31),
                "observations": 500,
                "match_confidence": "medium",
                "standard_symbol": False,
            },
            {
                "cusip": "333333101",
                "ticker": "NONSTD",
                "cik": "0000000400",
                "first_seen": date(2019, 1, 1),
                "last_seen": date(2023, 12, 31),
                "observations": 50,
                "match_confidence": "high",
                "standard_symbol": False,
            },
        ]
    )
    # CIK 400 ends in 2020-06-30; CIK 500 spans 2019..2023
    idf = _make_identifiers(
        [
            {
                "cik": "0000000400",
                "kind": "name",
                "value": "CO FOUR HUNDRED",
                "valid_from": date(2019, 1, 1),
                "valid_to": date(2020, 6, 30),
            },
            {
                "cik": "0000000500",
                "kind": "name",
                "value": "CO FIVE HUNDRED",
                "valid_from": date(2019, 1, 1),
                "valid_to": date(2023, 12, 31),
            },
        ]
    )
    bridge = build_dated_bridge(cusip_map=cm, identifiers=idf)
    assert bridge.cm_t1.height == 0

    holdings = pl.DataFrame(
        {
            "cusip": ["333333101", "333333101", "333333101"],
            "report_date": [date(2020, 3, 31), date(2022, 6, 30), date(2025, 6, 30)],
        }
    )
    out = resolve_holdings_issuers(holdings, bridge)
    # 2020-03-31: high confidence (400) beats medium (500) despite fewer observations
    # 2022-06-30: 400 is outside cik_life + 200d, so 500 wins
    # 2025-06-30: both expired -> None
    assert out["issuer_cik"].to_list() == ["0000000400", "0000000500", None]
    assert out["issuer_link_tier"].to_list() == [
        TIER_2_CUSIP_DIRECT_DATED,
        TIER_2_CUSIP_DIRECT_DATED,
        None,
    ]


def test_tier3_cusip6_unambiguous_vs_ambiguous() -> None:
    """Tier 3 resolves unambiguous non-fund cusip6 and rejects ambiguous or fund cusip6."""
    cm = _make_cusip_map(
        [
            # Unambiguous non-fund cusip6: 68218J -> 0001846253
            {
                "cusip": "68218J103",
                "ticker": "OABI",
                "cik": "0001846253",
                "first_seen": date(2022, 11, 1),
                "last_seen": date(2025, 12, 31),
                "looks_like_fund": False,
            },
            # Ambiguous cusip6: 777777 maps to 2 active CIKs at the same date
            {
                "cusip": "777777101",
                "ticker": "AMBA1",
                "cik": "0000000701",
                "first_seen": date(2020, 1, 1),
                "last_seen": date(2025, 12, 31),
                "looks_like_fund": False,
            },
            {
                "cusip": "777777200",
                "ticker": "AMBA2",
                "cik": "0000000702",
                "first_seen": date(2020, 1, 1),
                "last_seen": date(2025, 12, 31),
                "looks_like_fund": False,
            },
            # Fund cusip6: excluded from c6_spans
            {
                "cusip": "888888101",
                "ticker": "FNDX",
                "cik": "0000000801",
                "first_seen": date(2020, 1, 1),
                "last_seen": date(2025, 12, 31),
                "looks_like_fund": True,
            },
        ]
    )
    idf = _make_identifiers(
        [
            {
                "cik": "0001846253",
                "value": "OABI",
                "valid_from": date(2022, 11, 1),
                "valid_to": date(2025, 12, 31),
            },
            {
                "cik": "0000000701",
                "value": "AMBA1",
                "valid_from": date(2020, 1, 1),
                "valid_to": date(2025, 12, 31),
            },
            {
                "cik": "0000000702",
                "value": "AMBA2",
                "valid_from": date(2020, 1, 1),
                "valid_to": date(2025, 12, 31),
            },
            {
                "cik": "0000000801",
                "value": "FNDX",
                "valid_from": date(2020, 1, 1),
                "valid_to": date(2025, 12, 31),
            },
        ]
    )
    bridge = build_dated_bridge(cusip_map=cm, identifiers=idf)

    holdings = pl.DataFrame(
        {
            "cusip": [
                "68218J202",  # earnout line sharing unambiguous cusip6 -> resolves via Tier 3
                "777777309",  # ambiguous cusip6 (2 active CIKs) -> None
                "888888200",  # fund cusip6 -> excluded -> None
                "000000000",  # dummy sentinel CUSIP -> None
                "999999999",  # dummy sentinel CUSIP -> None
            ],
            "report_date": [date(2024, 9, 30)] * 5,
        }
    )

    out = resolve_holdings_issuers(holdings, bridge)
    assert out["issuer_cik"].to_list() == ["0001846253", None, None, None, None]
    assert out["issuer_link_tier"].to_list() == [TIER_3_CUSIP6_DATED, None, None, None, None]


def test_tier4_ticker_dated_fallback() -> None:
    """Tier 4 resolves clean holding tickers within ±tol and rejects ambiguous ties."""
    cm = _make_cusip_map([])
    idf = _make_identifiers(
        [
            # Clean unambiguous ticker
            {
                "cik": "0000009001",
                "value": "SOLO",
                "valid_from": date(2020, 1, 1),
                "valid_to": date(2023, 12, 31),
                "observations": 100,
            },
            # Two CIKs sharing ticker: one clearly dominant (1000 vs 5)
            {
                "cik": "0000009010",
                "value": "DOMT",
                "valid_from": date(2020, 1, 1),
                "valid_to": date(2023, 12, 31),
                "observations": 1000,
            },
            {
                "cik": "0000009011",
                "value": "DOMT",
                "valid_from": date(2020, 1, 1),
                "valid_to": date(2023, 12, 31),
                "observations": 5,
            },
            # Two CIKs sharing ticker with comparable observations -> ambiguous -> None
            {
                "cik": "0000009020",
                "value": "TIE",
                "valid_from": date(2020, 1, 1),
                "valid_to": date(2023, 12, 31),
                "observations": 100,
            },
            {
                "cik": "0000009021",
                "value": "TIE",
                "valid_from": date(2020, 1, 1),
                "valid_to": date(2023, 12, 31),
                "observations": 80,
            },
        ]
    )
    bridge = build_dated_bridge(cusip_map=cm, identifiers=idf)

    holdings = pl.DataFrame(
        {
            "cusip": [None, None, None, None, None],
            "ticker": ["solo", "DOMT", "TIE", "N/A", "SOLO"],
            "report_date": [
                date(2022, 6, 30),
                date(2022, 6, 30),
                date(2022, 6, 30),
                date(2022, 6, 30),
                date(2025, 12, 31),  # outside ±200d of SOLO span
            ],
        }
    )

    out = resolve_holdings_issuers(holdings, bridge)
    assert out["issuer_cik"].to_list() == ["0000009001", "0000009010", None, None, None]
    assert out["issuer_link_tier"].to_list() == [
        TIER_4_TICKER_DATED,
        TIER_4_TICKER_DATED,
        None,
        None,
        None,
    ]


def test_tier5_lei_fallback_unambiguous_and_rejects_ambiguous() -> None:
    """build_lei_fallback_map keeps unambiguous Tier 1/2 LEIs and rejects ambiguous or Tier 3/4."""
    resolved = pl.DataFrame(
        {
            "issuer_lei": [
                "5493001EZN4ZTB4Z5887",  # Abiomed unambiguous (Tier 1)
                "5493001EZN4ZTB4Z5887",  # repeated same CIK (Tier 2)
                "AMBIGLEI000000000001",  # maps to 2 different CIKs -> rejected
                "AMBIGLEI000000000001",
                "TIER3LEI000000000001",  # Tier 3 only -> excluded from fallback builder
                "N/A",  # sentinel -> excluded
                "00000000000000000000",  # all-zero placeholder -> excluded
            ],
            "issuer_cik": [
                "0000815094",
                "815094",  # unpadded -> normalizes to 0000815094 (still 1 unique CIK)
                "0000000001",
                "0000000002",
                "0000000003",
                "0000000004",
                "0000000005",
            ],
            "issuer_link_tier": [
                TIER_1_CUSIP_TICKER_DATED,
                TIER_2_CUSIP_DIRECT_DATED,
                TIER_1_CUSIP_TICKER_DATED,
                TIER_1_CUSIP_TICKER_DATED,
                TIER_3_CUSIP6_DATED,
                TIER_1_CUSIP_TICKER_DATED,
                TIER_1_CUSIP_TICKER_DATED,
            ],
        }
    )

    lei_map = build_lei_fallback_map(resolved)
    assert lei_map.to_dicts() == [
        {
            "issuer_lei": "5493001EZN4ZTB4Z5887",
            "issuer_cik": "0000815094",
            "earliest_filed_date": None,
        }
    ]

    empty_bridge = build_dated_bridge(
        cusip_map=_make_cusip_map([]), identifiers=_make_identifiers([])
    )
    holdings = pl.DataFrame(
        {
            "cusip": [None, None, None, None],
            "issuer_lei": [
                "5493001ezn4ztb4z5887",  # lowercase -> cleaned and matched via Tier 5
                "AMBIGLEI000000000001",
                "TIER3LEI000000000001",
                "N/A",
            ],
            "report_date": [date(2024, 9, 30)] * 4,
        }
    )
    out = resolve_holdings_issuers(holdings, empty_bridge, lei_fallback=lei_map)
    assert out["issuer_cik"].to_list() == ["0000815094", None, None, None]
    assert out["issuer_link_tier"].to_list() == [TIER_5_LEI_FALLBACK, None, None, None]


def test_tier5_lei_fallback_enforces_earliest_filed_date_no_lookahead() -> None:
    """Tier 5 LEI fallback must never resolve a holding using an LEI->CIK link first filed later."""
    resolved = pl.DataFrame(
        {
            "issuer_lei": ["Q7C315HKI8VX0SSKBS64", "Q7C315HKI8VX0SSKBS64"],
            "issuer_cik": ["0001614184", "0001614184"],
            "issuer_link_tier": [TIER_1_CUSIP_TICKER_DATED, TIER_1_CUSIP_TICKER_DATED],
            "filed_date": [date(2021, 12, 21), date(2022, 5, 20)],
        }
    )
    lei_map = build_lei_fallback_map(resolved)
    assert lei_map["earliest_filed_date"].to_list() == [date(2021, 12, 21)]

    empty_bridge = build_dated_bridge(
        cusip_map=_make_cusip_map([]), identifiers=_make_identifiers([])
    )
    holdings = pl.DataFrame(
        {
            "cusip": [None, None, None],
            "issuer_lei": ["Q7C315HKI8VX0SSKBS64"] * 3,
            "report_date": [date(2019, 9, 30), date(2021, 10, 31), date(2022, 3, 31)],
            "filed_date": [date(2019, 11, 25), date(2021, 12, 21), date(2022, 5, 25)],
        }
    )
    out = resolve_holdings_issuers(holdings, empty_bridge, lei_fallback=lei_map)
    # 2019-11-25 < 2021-12-21 -> MUST NOT resolve (no future look-ahead!)
    # 2021-12-21 == 2021-12-21 and 2022-05-25 > 2021-12-21 -> allowed!
    assert out["issuer_cik"].to_list() == [None, "0001614184", "0001614184"]
    assert out["issuer_link_tier"].to_list() == [None, TIER_5_LEI_FALLBACK, TIER_5_LEI_FALLBACK]


def test_strict_causal_evidence_rejects_post_filing_spans() -> None:
    """strict_causal_evidence=True blocks ±200d post-filing spans (e.g. Ferguson May 2023 -> Oct 2023)."""
    cm = _make_cusip_map(
        [
            {
                "cusip": "G3421J106",
                "ticker": "FERG",
                "cik": "0001832433",
                "first_seen": date(2022, 5, 12),
                "last_seen": date(2025, 12, 31),
                "match_confidence": "high",
            }
        ]
    )
    idf = _make_identifiers(
        [
            {
                "cik": "0001832433",
                "kind": "ticker",
                "value": "FERG",
                "valid_from": date(2023, 10, 4),
                "valid_to": date(2025, 12, 31),
                "observations": 150,
            }
        ]
    )
    bridge = build_dated_bridge(cusip_map=cm, identifiers=idf)
    holdings = pl.DataFrame(
        {
            "cusip": ["G3421J106", "G3421J106"],
            "report_date": [date(2023, 3, 31), date(2023, 9, 30)],
            "filed_date": [date(2023, 5, 26), date(2023, 11, 20)],
        }
    )

    # Retrospective ±200d mode resolves both (2023-03-31 is within 200d of 2023-10-04)
    retro = resolve_holdings_issuers(holdings, bridge, strict_causal_evidence=False)
    assert retro["issuer_cik"].to_list() == ["0001832433", "0001832433"]

    # Strict causal mode rejects the May 26 filing because valid_from=2023-10-04 > 2023-05-26,
    # while resolving the Nov 20 filing because valid_from=2023-10-04 <= 2023-11-20.
    causal = resolve_holdings_issuers(holdings, bridge, strict_causal_evidence=True)
    assert causal["issuer_cik"].to_list() == [None, "0001832433"]


def test_causal_bridge_future_append_invariance() -> None:
    """Appending post-cutoff observations, cusip_map rows, retrospective cusip_map edits,
    or later LEI-conflicting filings MUST leave earlier quarter-start assignments identical.
    """
    obs_base = pl.DataFrame(
        {
            "cik": [
                # Ferguson-like issuer: first ticker obs AFTER 2023Q3 q_start (2023-07-01),
                # but BEFORE 2024Q3 q_start (2024-07-01)
                "0001832433",
                "0001832433",
                # Dead/inactive issuer: both Form 4 and XBRL ended 2023-01-01 (>200d before 2024-04-30)
                "0000001111",
                # Active dual-class issuer (Alphabet-like): Form 4 ticker stopped 2023-06-01,
                # but XBRL name filing was active on 2024-05-01 <= 2024-07-01
                "0001652044",
                "0001652044",
            ],
            "kind": ["ticker", "name", "ticker", "ticker", "name"],
            "value": ["FERG", "FERGUSON PLC", "DEAD", "GOOG", "ALPHABET INC"],
            "observed_on": [
                date(2023, 10, 4),
                date(2024, 3, 15),
                date(2023, 1, 1),
                date(2023, 6, 1),
                date(2024, 5, 1),
            ],
        }
    )
    cm_base = _make_cusip_map(
        [
            {
                "cusip": "G3421J106",
                "ticker": "FERG",
                "cik": "0001832433",
                "first_seen": date(2022, 5, 12),
                "last_seen": date(2024, 6, 30),
            },
            {
                "cusip": "111111101",
                "ticker": "DEAD",
                "cik": "0000001111",
                "first_seen": date(2020, 1, 1),
                "last_seen": date(2023, 1, 1),
            },
            {
                "cusip": "02079K107",
                "ticker": "GOOG",
                "cik": "0001652044",
                "first_seen": date(2015, 10, 8),
                "last_seen": date(2024, 6, 30),
            },
        ]
    )
    holdings_base = pl.DataFrame(
        {
            "holding_id": [1, 2, 3, 4, 5],
            "accession_number": ["ACC_23Q3", "ACC_24Q3_A", "ACC_24Q3_B", "ACC_24Q3_C", "ACC_24Q3_D"],
            "report_date": [
                date(2023, 3, 31),
                date(2024, 4, 30),
                date(2024, 4, 30),
                date(2024, 4, 30),
                date(2024, 4, 30),
            ],
            "filed_date": [
                date(2023, 5, 26),
                date(2024, 6, 26),
                date(2024, 6, 27),
                date(2024, 6, 27),
                date(2024, 6, 27),
            ],
            "cusip": ["G3421J106", "G3421J106", None, "111111101", "02079K107"],
            "ticker": [None, None, None, None, None],
            "issuer_lei": [
                "213800DU1LGY3R2S2X42",
                "213800DU1LGY3R2S2X42",
                "213800DU1LGY3R2S2X42",
                None,
                None,
            ],
            "asset_category": ["EC"] * 5,
            "investment_country": ["US"] * 5,
            "value_usd": [859_540_000.0, 10_000_000.0, 923_769.90, 500_000.0, 50_000_000.0],
        }
    )
    qa_base = pl.DataFrame(
        {
            "quarter": ["2023Q3", "2024Q3", "2024Q3", "2024Q3", "2024Q3"],
            "accession_number": ["ACC_23Q3", "ACC_24Q3_A", "ACC_24Q3_B", "ACC_24Q3_C", "ACC_24Q3_D"],
        }
    )
    quarters_base = [quarter_spec(2023, 3), quarter_spec(2024, 3)]

    res_base = resolve_holdings_issuers_by_quarter(
        holdings=holdings_base,
        quarter_accessions=qa_base,
        quarters=quarters_base,
        observations=obs_base,
        cusip_map=cm_base,
    ).sort("holding_id")

    # Verify exact expected causal assignments before any future data exists:
    # 1 (2023Q3 Ferguson): None (ticker first observed Oct 4, 2023 > July 1, 2023)
    # 2 (2024Q3 Ferguson CUSIP): 0001832433 (Tier 1)
    # 3 (2024Q3 Ferguson CUSIP-less LEI): 0001832433 (Tier 5 LEI, unique as of 2024-07-01!)
    # 4 (2024Q3 DEAD): None (inactive since 2023-01-01, >200d before 2024-04-30)
    # 5 (2024Q3 GOOG): 0001652044 (Tier 1, active XBRL on 2024-05-01 <= 2024-07-01)
    assert res_base["issuer_cik"].to_list() == [
        None,
        "0001832433",
        "0001832433",
        None,
        "0001652044",
    ]
    assert res_base["issuer_link_tier"].to_list() == [
        None,
        TIER_1_CUSIP_TICKER_DATED,
        TIER_5_LEI_FALLBACK,
        None,
        TIER_1_CUSIP_TICKER_DATED,
    ]

    # NOW append future post-2024-07-01 data simulating ALL possible look-ahead vectors:
    # (a) Future observations extending DEAD to 2026-11-23 + new Ferguson CIK 0002011641 on 2024-08-27
    obs_future = pl.concat(
        [
            obs_base,
            pl.DataFrame(
                {
                    "cik": ["0000001111", "0002011641", "0001652044"],
                    "kind": ["ticker", "ticker", "ticker"],
                    "value": ["DEAD", "FERG", "GOOG"],
                    "observed_on": [date(2026, 11, 23), date(2024, 8, 27), date(2026, 11, 23)],
                }
            ),
        ]
    )
    # (b) Scramble ALL retrospective columns of cm_base (last_seen, observations, cik, match_method,
    #     match_confidence, looks_like_fund) + append a new post-cutoff cusip_map row
    cm_future = pl.concat(
        [
            cm_base.with_columns(
                pl.lit(date(2026, 10, 30)).alias("last_seen"),
                pl.lit(999_999, dtype=pl.Int32).alias("observations"),
                pl.lit("9999999999").alias("cik"),
                pl.lit("name_conflict").alias("match_method"),
                pl.lit("none").alias("match_confidence"),
                pl.lit(True).alias("looks_like_fund"),
            ),
            _make_cusip_map(
                [
                    {
                        "cusip": "31488V107",
                        "ticker": "FERG",
                        "cik": "0002011641",
                        "first_seen": date(2024, 8, 1),
                        "last_seen": date(2026, 10, 30),
                    }
                ]
            ),
        ]
    )
    # (c) Append a 2024Q4 holding filed 2024-09-24 that maps Ferguson's LEI to conflicting CIK 0002011641
    holdings_future = pl.concat(
        [
            holdings_base,
            pl.DataFrame(
                {
                    "holding_id": [6],
                    "accession_number": ["ACC_24Q4"],
                    "report_date": [date(2024, 8, 31)],
                    "filed_date": [date(2024, 9, 24)],
                    "cusip": ["31488V107"],
                    "ticker": [None],
                    "issuer_lei": ["213800DU1LGY3R2S2X42"],
                    "asset_category": ["EC"],
                    "investment_country": ["US"],
                    "value_usd": [5_000_000.0],
                }
            ),
        ]
    )
    qa_future = pl.concat(
        [
            qa_base,
            pl.DataFrame({"quarter": ["2024Q4"], "accession_number": ["ACC_24Q4"]}),
        ]
    )
    quarters_future = [quarter_spec(2023, 3), quarter_spec(2024, 3), quarter_spec(2024, 4)]

    res_future = resolve_holdings_issuers_by_quarter(
        holdings=holdings_future,
        quarter_accessions=qa_future,
        quarters=quarters_future,
        observations=obs_future,
        cusip_map=cm_future,
    )
    res_future_earlier = res_future.filter(
        pl.col("quarter").is_in(["2023Q3", "2024Q3"])
    ).sort("holding_id")

    # Strong causal invariance: EVERY earlier quarter assignment is bit-for-bit identical!
    assert res_future_earlier["issuer_cik"].to_list() == res_base["issuer_cik"].to_list()
    assert res_future_earlier["issuer_link_tier"].to_list() == res_base["issuer_link_tier"].to_list()


def test_causal_bridge_ranking_uses_only_as_of_observations() -> None:
    """Later Form 4 observation counts must not alter Tier 1 or Tier 4 tie-break ranking."""
    as_of = date(2022, 1, 1)
    # Before 2022-01-01: CIK A has 3 observations of ticker DUP; CIK B has 1 observation.
    obs_before = pl.DataFrame(
        {
            "cik": ["0000000001", "0000000001", "0000000001", "0000000002"],
            "kind": ["ticker"] * 4,
            "value": ["DUP"] * 4,
            "observed_on": [
                date(2021, 1, 10),
                date(2021, 5, 10),
                date(2021, 11, 10),
                date(2021, 11, 15),
            ],
        }
    )
    # After 2022-01-01: append 10 observations for CIK B on DUP.
    obs_after = pl.concat(
        [
            obs_before,
            pl.DataFrame(
                {
                    "cik": ["0000000002"] * 10,
                    "kind": ["ticker"] * 10,
                    "value": ["DUP"] * 10,
                    "observed_on": [date(2022, 6, i + 1) for i in range(10)],
                }
            ),
        ]
    )
    cm = _make_cusip_map(
        [{"cusip": "999111101", "ticker": "DUP", "first_seen": date(2020, 1, 1), "last_seen": date(2025, 1, 1)}]
    )
    holdings = pl.DataFrame(
        {
            "cusip": ["999111101", None],
            "ticker": [None, "DUP"],
            "report_date": [date(2021, 9, 30), date(2021, 9, 30)],
            "filed_date": [date(2021, 11, 20), date(2021, 11, 20)],
        }
    )

    b1 = build_causal_bridge_as_of(as_of, observations=obs_before, cusip_map=cm)
    b2 = build_causal_bridge_as_of(as_of, observations=obs_after, cusip_map=cm)

    r1 = resolve_holdings_issuers(holdings, b1, strict_causal_evidence=True)
    r2 = resolve_holdings_issuers(holdings, b2, strict_causal_evidence=True)

    assert r1["issuer_cik"].to_list() == ["0000000001", "0000000001"]
    assert r2["issuer_cik"].to_list() == r1["issuer_cik"].to_list()
    assert r2["issuer_link_tier"].to_list() == r1["issuer_link_tier"].to_list()


def test_causal_bridge_blocks_reused_ticker_and_fund_collisions() -> None:
    """Reused tickers, retired CIK tickers, and ETF/RF holdings must not match unrelated issuers."""
    as_of = date(2023, 1, 1)
    obs = pl.DataFrame(
        {
            "cik": [
                # System1 Inc began trading as SST in 2022
                "0001805833",
                "0001805833",
                # Unrelated stock NEWCO began trading as OLDX in 2022
                "0001999999",
                "0001999999",
                # Eversource Energy retired NU in 2015 and switched to ES (>=2 obs)
                "0000072741",
                "0000072741",
                "0000072741",
                "0000072741",
                "0000072741",
                # Legitimate asset manager sometimes tagged RF
                "0001176948",
                "0001176948",
            ],
            "kind": [
                "ticker",
                "name",
                "ticker",
                "name",
                "ticker",
                "ticker",
                "ticker",
                "name",
                "name",
                "ticker",
                "name",
            ],
            "value": [
                "SST",
                "SYSTEM1, INC.",
                "OLDX",
                "NEWCO BIOTECH INC",
                "NU",
                "ES",
                "ES",
                "EVERSOURCE ENERGY",
                "EVERSOURCE ENERGY",
                "ARES",
                "ARES MANAGEMENT CORP",
            ],
            "observed_on": [
                date(2022, 1, 28),
                date(2022, 11, 15),
                date(2022, 3, 1),
                date(2022, 11, 1),
                date(2015, 2, 5),
                date(2015, 2, 20),
                date(2022, 11, 10),
                date(2015, 2, 20),
                date(2022, 11, 10),
                date(2022, 6, 1),
                date(2022, 11, 1),
            ],
        }
    )
    cm = _make_cusip_map(
        [
            # SPDR ETF 78468R101 used SST in 2011, superseded by SPTS in 2017
            {"cusip": "78468R101", "ticker": "SST", "first_seen": date(2011, 12, 6), "last_seen": date(2017, 10, 12)},
            {"cusip": "78468R101", "ticker": "SPTS", "first_seen": date(2017, 10, 24), "last_seen": date(2025, 1, 1)},
            # Real System1 CUSIP
            {"cusip": "87200P109", "ticker": "SST", "first_seen": date(2022, 1, 28), "last_seen": date(2025, 1, 1)},
            # Single-ticker ETF (no superseding ticker!) colliding with NEWCO via OLDX
            {"cusip": "555555101", "ticker": "OLDX", "first_seen": date(2014, 1, 10), "last_seen": date(2019, 1, 1)},
            # NU Holdings CUSIP (ticker NU, foreign private issuer not yet in Form 4)
            {"cusip": "G6683N103", "ticker": "NU", "first_seen": date(2021, 12, 13), "last_seen": date(2025, 1, 1)},
            # Legitimate Ares Management CUSIP
            {"cusip": "03990B101", "ticker": "ARES", "first_seen": date(2018, 1, 1), "last_seen": date(2025, 1, 1)},
        ]
    )
    bridge = build_causal_bridge_as_of(as_of, observations=obs, cusip_map=cm)

    holdings = pl.DataFrame(
        {
            "cusip": ["78468R101", "87200P109", "555555101", "G6683N103", "03990B101"],
            "issuer_name": [
                "SPDR Portfolio Short Term Treasury ETF",
                "System1, Inc.",
                "Old ETF Fund",
                "NU Holdings Ltd/Cayman Islands",
                "Ares Management Corp.",
            ],
            "issuer_category": ["RF", "CORP", "RF", "CORP", "RF"],
            "report_date": [date(2022, 10, 31)] * 5,
            "filed_date": [date(2022, 12, 29)] * 5,
        }
    )
    res = resolve_holdings_issuers(holdings, bridge, strict_causal_evidence=True)
    # 78468R101 -> None (superseded + RF name guard); 87200P109 -> System1;
    # 555555101 -> None (RF + reused-ticker name guard); G6683N103 -> None (Eversource NU retired);
    # 03990B101 -> Ares (RF name matches ARES MANAGEMENT CORP!)
    assert res["issuer_cik"].to_list() == [None, "0001805833", None, None, "0001176948"]


def test_causal_bridge_enforces_publication_dates_ftd_and_former_name() -> None:
    """Enforce SEC FTD semi-monthly publication lag and exclude future-filed XBRL former_name."""
    # Verify exact conservative FTD publication schedule
    d_check = pl.DataFrame({"d": [date(2023, 12, 15), date(2023, 12, 19)]}).select(
        ftd_published_date_expr("d").alias("pub")
    )
    assert d_check["pub"].to_list() == [date(2024, 1, 5), date(2024, 1, 20)]

    # 1. Hallmark Financial: new CUSIP 40624Q302 first seen Dec 19, 2023 (published ~Jan 15, 2024)
    #    must NOT resolve via Tier 1 by 2024-01-01; resolves via Tier 3 from older 40624Q203!
    obs_hall = pl.DataFrame(
        {
            "cik": ["0000819913", "0000819913"],
            "kind": ["ticker", "name"],
            "value": ["HALL", "HALLMARK FINANCIAL SERVICES INC"],
            "observed_on": [date(2023, 10, 1), date(2023, 11, 1)],
            "source_ref": ["0000819913-23-000010", "0000819913-23-000011"],
        }
    )
    cm_hall = _make_cusip_map(
        [
            {"cusip": "40624Q203", "ticker": "HALL", "first_seen": date(2009, 7, 9), "last_seen": date(2023, 12, 18)},
            {"cusip": "40624Q302", "ticker": "HALL", "first_seen": date(2023, 12, 19), "last_seen": date(2024, 10, 15)},
        ]
    )
    bridge_24q1 = build_causal_bridge_as_of(date(2024, 1, 1), observations=obs_hall, cusip_map=cm_hall)
    h_hall = pl.DataFrame(
        {
            "cusip": ["40624Q302"],
            "issuer_name": ["Hallmark Financial Services Inc"],
            "issuer_category": ["CORP"],
            "report_date": [date(2023, 10, 31)],
            "filed_date": [date(2023, 12, 28)],
        }
    )
    res_hall = resolve_holdings_issuers(h_hall, bridge_24q1, strict_causal_evidence=True)
    assert res_hall["issuer_cik"].to_list() == ["0000819913"]
    assert res_hall["issuer_link_tier"].to_list() == [TIER_3_CUSIP6_DATED]

    # 2. XBRL former_name with historical observed_on=2019-06-01 reported in a 2021 accession
    #    must NOT extend a dead ticker's cik_life at as_of=2020-01-01!
    obs_fn = pl.DataFrame(
        {
            "cik": ["0000007777", "0000007777"],
            "kind": ["ticker", "former_name"],
            "value": ["ZOMB", "OLD ZOMBIE CORP"],
            "observed_on": [date(2017, 1, 1), date(2019, 10, 1)],
            "source_ref": ["0000007777-17-000001", "0000007777-21-000099"],
        }
    )
    cm_fn = _make_cusip_map(
        [{"cusip": "777000101", "ticker": "ZOMB", "first_seen": date(2017, 1, 1), "last_seen": date(2021, 1, 1)}]
    )
    bridge_20q1 = build_causal_bridge_as_of(date(2020, 1, 1), observations=obs_fn, cusip_map=cm_fn)
    h_fn = pl.DataFrame(
        {
            "cusip": ["777000101"],
            "issuer_name": ["Zombie Corp"],
            "issuer_category": ["CORP"],
            "report_date": [date(2019, 9, 30)],
            "filed_date": [date(2019, 11, 20)],
        }
    )
    res_fn = resolve_holdings_issuers(h_fn, bridge_20q1, strict_causal_evidence=True)
    assert res_fn["issuer_cik"].to_list() == [None]


def test_causal_bridge_blocks_proshares_pt_acronym_and_omits_same_year_former_name() -> None:
    """ProShares Trust ETFs must never match Pluristem Therapeutics via 'PT' acronym,
    and same-year XBRL former_name records must not enter quarter-start name lookups.
    """
    # 1. ProShares Ultra QQQ (74347R206) & ProShares Ultra S&P 500 (74347R107) vs Pluristem (0001158780)
    obs_pluri = pl.DataFrame(
        {
            "cik": ["0001158780", "0001158780"],
            "kind": ["ticker", "name"],
            "value": ["PSTI", "PLURISTEM THERAPEUTICS INC"],
            "observed_on": [date(2020, 1, 15), date(2022, 5, 10)],
            "source_ref": ["0001158780-20-000001", "0001158780-22-000010"],
        }
    )
    # Suppose a ProShares series (74347R888) shared ticker PSTI in FTD, seeding cusip6 74347R -> 0001158780
    cm_pluri = _make_cusip_map(
        [
            {"cusip": "74347R888", "ticker": "PSTI", "first_seen": date(2020, 1, 15), "last_seen": date(2024, 1, 1)},
            {"cusip": "72940R300", "ticker": "PSTI", "first_seen": date(2020, 1, 15), "last_seen": date(2024, 1, 1)},
        ]
    )
    bridge_22q3 = build_causal_bridge_as_of(date(2022, 7, 1), observations=obs_pluri, cusip_map=cm_pluri)
    h_proshares = pl.DataFrame(
        {
            "cusip": ["74347R206", "74347R107", "72940R300"],
            "issuer_name": ["Proshares Trust", "Proshares Trust", "Pluristem Therapeutics Inc"],
            "issuer_category": ["RF", "RF", "CORP"],
            "report_date": [date(2022, 4, 30)] * 3,
            "filed_date": [date(2022, 6, 28)] * 3,
        }
    )
    res_p = resolve_holdings_issuers(h_proshares, bridge_22q3, strict_causal_evidence=True)
    # Neither ProShares CUSIP resolves to Pluri; real Pluristem CORP holding resolves cleanly!
    assert res_p["issuer_cik"].to_list() == [None, None, "0001158780"]

    # 2. Same-year XBRL former_name (Krispy Kreme 2021-04-26 disclosed in Aug 18, 2021 10-Q)
    #    must be omitted from cik_names and cik_life at 2021-07-01 cutoff!
    obs_kk = pl.DataFrame(
        {
            "cik": ["0001857154", "0001857154"],
            "kind": ["former_name", "name"],
            "value": ["KRISPY KREME HOLDCO INC", "KRISPY KREME, INC."],
            "observed_on": [date(2021, 4, 26), date(2021, 8, 18)],
            "source_ref": ["0001857154-21-000013", "0001857154-21-000013"],
        }
    )
    bridge_21q3 = build_causal_bridge_as_of(date(2021, 7, 1), observations=obs_kk, cusip_map=_make_cusip_map([]))
    assert bridge_21q3.cik_names is not None
    assert "0001857154" not in bridge_21q3.cik_names


def test_empty_and_all_null_holdings_handled_cleanly() -> None:
    """Empty DataFrames and all-NULL CUSIP/date columns must never fail or fan out."""
    bridge = build_dated_bridge(
        cusip_map=_make_cusip_map([]), identifiers=_make_identifiers([])
    )

    # Empty holdings
    empty_h = pl.DataFrame(schema={"cusip": pl.String, "report_date": pl.Date})
    out_empty = resolve_holdings_issuers(empty_h, bridge)
    assert out_empty.height == 0
    assert out_empty.schema["issuer_cik"] == pl.String
    assert out_empty.schema["issuer_link_tier"] == pl.String

    # All-NULL CUSIP (pl.Null dtype) and no ticker/issuer_lei columns
    null_cusip_h = pl.DataFrame(
        {"cusip": [None, None], "report_date": [date(2020, 12, 31), None]}
    )
    out_null = resolve_holdings_issuers(null_cusip_h, bridge)
    assert out_null.height == 2
    assert out_null.schema["issuer_cik"] == pl.String
    assert out_null.schema["issuer_link_tier"] == pl.String
    assert out_null["issuer_cik"].to_list() == [None, None]
    assert out_null["issuer_link_tier"].to_list() == [None, None]
    assert "_rid" not in out_null.columns

    # Empty LEI fallback builder
    empty_lei = build_lei_fallback_map(out_empty)
    assert empty_lei.height == 0
    assert empty_lei.columns == ["issuer_lei", "issuer_cik", "earliest_filed_date"]


@pytest.mark.realdata
@pytest.mark.skipif(
    not (ZIPLIME_SECMASTER_DIR / "data" / "cusip_map").exists()
    or not (ZIPLIME_NPORT_DIR / "data" / "holdings" / "kind=2020q1").exists()
    or not (ZIPLIME_NPORT_DIR / "data" / "holdings" / "kind=2024q4").exists(),
    reason="Raw ZipLime security-master or 2020q1/2024q4 N-PORT parquet files not present",
)
def test_real_data_integration_benchmarks() -> None:
    """Integration test against ZipLime security-master + 2020q1/2024q4 benchmark funds."""
    bridge = build_dated_bridge(secmaster_dir=ZIPLIME_SECMASTER_DIR, tolerance_days=200)
    assert bridge.cm_t1.height > 0
    assert bridge.cm_t2.height > 0
    assert bridge.c6_spans.height > 0
    assert bridge.tkr_spans.height > 0

    resolved_by_key: dict[tuple[str, str], pl.DataFrame] = {}

    for quarter in ("2020q1", "2024q4"):
        fil = pl.read_parquet(
            ZIPLIME_NPORT_DIR / f"data/filings/kind={quarter}/*.parquet"
        ).with_columns(make_fund_uid_expr("series_id", "registrant_cik").alias("fund_uid"))
        hld = pl.read_parquet(ZIPLIME_NPORT_DIR / f"data/holdings/kind={quarter}/*.parquet")

        for fund_name, fuid in BENCHMARK_FUNDS.items():
            f_sub = fil.filter(pl.col("fund_uid") == fuid).sort(
                ["filed_date", "is_amendment", "accession_number"],
                descending=[True, True, True],
            )
            acc = f_sub["accession_number"][0]
            ec = hld.filter(
                (pl.col("accession_number") == acc)
                & (pl.col("asset_category") == "EC")
                & (pl.col("investment_country") == "US")
            )

            res = resolve_holdings_issuers(ec, bridge, tolerance_days=200)
            assert res.height == ec.height, f"Fan-out on {quarter} {fund_name}"
            assert "_rid" not in res.columns

            tot_val = float(res["value_usd"].sum())
            res_val = float(res.filter(pl.col("issuer_cik").is_not_null())["value_usd"].sum())
            vw_pct = (res_val / tot_val * 100.0) if tot_val > 0 else 0.0

            threshold = 98.0 if fund_name == "XBI" else 99.5
            assert vw_pct >= threshold, (
                f"{quarter} {fund_name}: value-weighted resolution {vw_pct:.4f}% < {threshold}%"
            )
            if fund_name == "XBI":
                assert vw_pct == pytest.approx(100.0, abs=1e-6)

            resolved_by_key[(quarter, fund_name)] = res

    # Historical spot checks on 2019-12-31 (2020q1 Vanguard 500)
    v500_2020 = resolved_by_key[("2020q1", "Vanguard 500")]
    fb = v500_2020.filter(pl.col("cusip") == "30303M102")
    assert fb.height == 1
    assert fb["issuer_cik"][0] == "0001326801"

    goog_rows = v500_2020.filter(pl.col("cusip").is_in(["02079K107", "02079K305"]))
    assert goog_rows.height == 2
    assert goog_rows["issuer_cik"].to_list() == ["0001652044", "0001652044"]

    # Tier 5 LEI fallback recovers 2024q4 Vanguard 500 CUSIP-less ABIOMED Inc CVR/escrow line
    lei_map = build_lei_fallback_map(v500_2020)
    v500_2024_raw = resolved_by_key[("2024q4", "Vanguard 500")].drop(
        ["issuer_cik", "issuer_link_tier"]
    )
    v500_2024_with_lei = resolve_holdings_issuers(
        v500_2024_raw, bridge, tolerance_days=200, lei_fallback=lei_map
    )
    assert v500_2024_with_lei.height == v500_2024_raw.height
    abiomed = v500_2024_with_lei.filter(pl.col("issuer_lei") == "5493001EZN4ZTB4Z5887")
    assert abiomed.height == 1
    assert abiomed["issuer_cik"][0] == "0000815094"
    assert abiomed["issuer_link_tier"][0] == TIER_5_LEI_FALLBACK
