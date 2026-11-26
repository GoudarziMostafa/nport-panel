"""Unit tests for canonical fund and share-class identity helpers (Module 1)."""

from __future__ import annotations

import polars as pl
import pytest

from nport_panel.fund_identity import (
    add_class_uid,
    add_fund_uid,
    make_fund_uid_expr,
    normalize_cik_expr,
    normalize_class_id_expr,
    strip_sentinel_expr,
)


def _materialize(frame: pl.DataFrame | pl.LazyFrame) -> pl.DataFrame:
    return frame.collect() if isinstance(frame, pl.LazyFrame) else frame


@pytest.mark.parametrize("as_lazy", [False, True])
def test_strip_sentinel_expr_trap1(as_lazy: bool) -> None:
    df = pl.DataFrame(
        {
            "val": [
                "N/A",
                "n/a",
                "NA",
                "XX",
                "",
                "   ",
                " N/A ",
                None,
                "  S000010018  ",
                "US",
            ]
        }
    )
    frame = df.lazy() if as_lazy else df
    out = _materialize(frame.select(strip_sentinel_expr("val").alias("clean")))
    assert out["clean"].to_list() == [
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        "S000010018",
        "US",
    ]


@pytest.mark.parametrize("as_lazy", [False, True])
def test_normalize_cik_expr(as_lazy: bool) -> None:
    df = pl.DataFrame(
        {
            "cik_str": [
                "884394",
                "0000884394",
                " 1067839 ",
                "CIK:1041130",
                "cik:0000936958",
                "N/A",
                "XX",
                "",
                "ABC123",
                None,
            ],
            "cik_int": [
                884394,
                884394,
                1067839,
                1041130,
                936958,
                None,
                None,
                None,
                None,
                None,
            ],
        }
    )
    frame = df.lazy() if as_lazy else df
    out = _materialize(
        frame.select(
            [
                normalize_cik_expr("cik_str").alias("norm_str"),
                normalize_cik_expr("cik_int").alias("norm_int"),
            ]
        )
    )
    assert out["norm_str"].to_list() == [
        "0000884394",
        "0000884394",
        "0001067839",
        "0001041130",
        "0000936958",
        None,
        None,
        None,
        None,
        None,
    ]
    assert out["norm_int"].to_list()[:5] == [
        "0000884394",
        "0000884394",
        "0001067839",
        "0001041130",
        "0000936958",
    ]
    assert all(v is None for v in out["norm_int"].to_list()[5:])


@pytest.mark.parametrize("as_lazy", [False, True])
@pytest.mark.parametrize("missing_series", [None, "N/A", "n/a", "NA", "XX", ""])
def test_uit_etfs_recover_cik_fund_uid(
    as_lazy: bool,
    missing_series: str | None,
) -> None:
    """SPY, QQQ, DIA, MDY with null/sentinel series_id recover CIK:<10-digit>."""
    df = pl.DataFrame(
        {
            "ticker": ["SPY", "QQQ", "DIA", "MDY"],
            "series_id": [missing_series] * 4,
            "registrant_cik": ["884394", "1067839", "1041130", "936958"],
        },
        schema={"ticker": pl.String, "series_id": pl.String, "registrant_cik": pl.String},
    )
    frame = df.lazy() if as_lazy else df
    out_frame = add_fund_uid(frame)
    assert isinstance(out_frame, pl.LazyFrame) is as_lazy
    out = _materialize(out_frame)

    assert out["fund_uid"].to_list() == [
        "CIK:0000884394",
        "CIK:0001067839",
        "CIK:0001041130",
        "CIK:0000936958",
    ]


@pytest.mark.parametrize("as_lazy", [False, True])
def test_series_lei_changes_never_split_fund_uid(as_lazy: bool) -> None:
    """Changing series_lei across filings must never split canonical fund_uid."""
    df = pl.DataFrame(
        {
            "quarter": ["2020q1", "2022q1", "2024q4", "2020q1", "2022q1", "2024q4"],
            "series_id": ["S000002839", "S000002839", "S000002839", None, "N/A", ""],
            "registrant_cik": [
                "0000036405",
                "36405",
                "0000036405",
                "884394",
                "0000884394",
                "884394",
            ],
            "series_lei": [
                "549300OLDLEI00000001",
                "N/A",
                "549300NEWLEI00000002",
                "549300SPYLEI00000001",
                "549300SPYLEI00000002",
                None,
            ],
        }
    )
    frame = df.lazy() if as_lazy else df
    out = _materialize(add_fund_uid(frame))

    assert out["fund_uid"].to_list() == [
        "S000002839",
        "S000002839",
        "S000002839",
        "CIK:0000884394",
        "CIK:0000884394",
        "CIK:0000884394",
    ]
    # Exactly 2 distinct funds despite 6 distinct series_lei values
    assert out["fund_uid"].n_unique() == 2


@pytest.mark.parametrize("as_lazy", [False, True])
def test_make_fund_uid_both_missing_returns_null(as_lazy: bool) -> None:
    df = pl.DataFrame(
        {
            "series_id": [None, "N/A", ""],
            "registrant_cik": [None, "N/A", "XX"],
        },
        schema={"series_id": pl.String, "registrant_cik": pl.String},
    )
    frame = df.lazy() if as_lazy else df
    out = _materialize(frame.select(make_fund_uid_expr().alias("fund_uid")))
    assert out["fund_uid"].to_list() == [None, None, None]


@pytest.mark.parametrize("as_lazy", [False, True])
def test_normalize_class_id_and_add_class_uid(as_lazy: bool) -> None:
    df = pl.DataFrame(
        {
            "class_id": [
                "C000007773",
                " C000092062 ",
                None,
                "N/A",
                "n/a",
                "NA",
                "XX",
                "",
                "   ",
            ]
        }
    )
    frame = df.lazy() if as_lazy else df
    out_frame = add_class_uid(frame)
    assert isinstance(out_frame, pl.LazyFrame) is as_lazy
    out = _materialize(out_frame)
    assert out["class_uid"].to_list() == [
        "C000007773",
        "C000092062",
        "SINGLE",
        "SINGLE",
        "SINGLE",
        "SINGLE",
        "SINGLE",
        "SINGLE",
        "SINGLE",
    ]

    # Expression API directly
    direct = _materialize(frame.select(normalize_class_id_expr("class_id").alias("cid")))
    assert direct["cid"].to_list() == out["class_uid"].to_list()
