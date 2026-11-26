"""Generate a publication-ready SVG overview figure directly from data/panel/.

Produces ``docs/figures/nport_panel_overview.svg`` with two side-by-side panels:
1. Left: U.S. Passive Equity AUM growth (2020Q1-2025Q4, $5.34T -> $12.67T),
   stacked by N-1A ETF, N-1A Mutual Fund, and UIT ETF (SPY/QQQ/DIA/MDY).
2. Right: Impact of SEC Form N-PORT negative-redemption sign normalization
   (19.46% of raw monthly flow rows), contrasting raw vs. normalized TNA
   reconciliation error on affected quarters and MDY 2020Q1 (95.7% -> 0.29%).

Zero external plotting dependencies (pure Python + Polars).
"""

from __future__ import annotations

import polars as pl

from nport_panel.config import PANEL_DIR, ROOT_DIR, ZIPLIME_NPORT_DIR


def _build_svg(
    quarters: list[str],
    etf_t: list[float],
    mf_t: list[float],
    uit_t: list[float],
    mdy_raw_err: float,
    mdy_norm_err: float,
    n_affected: int,
    neg_p50_raw: float,
    neg_p50_norm: float,
    neg_p75_raw: float,
    neg_p75_norm: float,
) -> str:
    w, h = 1120, 470
    # Left chart box (stacked area / bar for 24 quarters)
    lx0, ly0, lw, lh = 72, 78, 520, 315
    # Right chart box (grouped horizontal/vertical bars for TNA reconciliation error)
    rx0, ry0, rw, rh = 685, 78, 395, 315

    max_aum = 14.0  # $T ceiling
    n_q = len(quarters)
    bar_step = lw / n_q
    bar_w = bar_step * 0.72

    def ly(val: float) -> float:
        return ly0 + lh - (val / max_aum) * lh

    # Palette (clean academic palette, readable on both GitHub light & dark via white card bg)
    c_etf = "#1f5a99"
    c_mf = "#5c9bd1"
    c_uit = "#e07a2f"
    c_raw = "#c94a38"
    c_norm = "#1e7e5c"
    c_grid = "#e5e7eb"
    c_axis = "#4b5563"
    c_text = "#111827"
    c_muted = "#6b7280"

    parts: list[str] = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" '
        f'font-family="-apple-system, BlinkMacSystemFont, \'Segoe UI\', Helvetica, Arial, sans-serif">',
        f'<rect x="0" y="0" width="{w}" height="{h}" rx="10" fill="#ffffff" stroke="#e5e7eb" stroke-width="1"/>',
        # Main Header
        f'<text x="32" y="34" font-size="17" font-weight="700" fill="{c_text}">'
        "nport-panel (2020Q1–2025Q4): Passive U.S. Equity AUM &amp; Redemption-Sign Audit</text>",
        f'<text x="32" y="53" font-size="11.5" fill="{c_muted}">'
        "90-day vintage (23,803 fund-quarters, 1,366 funds, 6,240 issuers) — 100% public SEC N-PORT + N-CEN + ZipLime security-master</text>",
    ]

    # --- LEFT PANEL: Stacked AUM Bars ---
    parts.append(
        f'<text x="{lx0}" y="{ly0 - 10}" font-size="13" font-weight="600" fill="{c_text}">'
        "A. Passive U.S. Equity Lagged AUM ($ Trillions)</text>"
    )
    for tick in range(0, 15, 2):
        yy = ly(float(tick))
        parts.append(
            f'<line x1="{lx0}" y1="{yy:.1f}" x2="{lx0 + lw}" y2="{yy:.1f}" '
            f'stroke="{c_grid}" stroke-width="1"/>'
        )
        parts.append(
            f'<text x="{lx0 - 8}" y="{yy + 4:.1f}" text-anchor="end" font-size="10.5" fill="{c_axis}">'
            f"${tick}T</text>"
        )

    for i, q in enumerate(quarters):
        x = lx0 + i * bar_step + (bar_step - bar_w) / 2.0
        v_mf = mf_t[i]
        v_etf = etf_t[i]
        v_uit = uit_t[i]

        y_mf_top = ly(v_mf)
        y_etf_top = ly(v_mf + v_etf)
        y_uit_top = ly(v_mf + v_etf + v_uit)
        y_base = ly(0.0)

        parts.append(
            f'<rect x="{x:.1f}" y="{y_mf_top:.1f}" width="{bar_w:.1f}" height="{y_base - y_mf_top:.1f}" fill="{c_mf}"/>'
        )
        parts.append(
            f'<rect x="{x:.1f}" y="{y_etf_top:.1f}" width="{bar_w:.1f}" height="{y_mf_top - y_etf_top:.1f}" fill="{c_etf}"/>'
        )
        parts.append(
            f'<rect x="{x:.1f}" y="{y_uit_top:.1f}" width="{bar_w:.1f}" height="{y_etf_top - y_uit_top:.1f}" fill="{c_uit}"/>'
        )
        if q.endswith("Q1") or i == n_q - 1:
            parts.append(
                f'<text x="{x + bar_w / 2:.1f}" y="{ly0 + lh + 16}" text-anchor="middle" '
                f'font-size="10" fill="{c_axis}">{q}</text>'
            )

    # Endpoint annotations
    tot_start = mf_t[0] + etf_t[0] + uit_t[0]
    tot_end = mf_t[-1] + etf_t[-1] + uit_t[-1]
    parts.append(
        f'<text x="{lx0 + bar_step * 0.5:.1f}" y="{ly(tot_start) - 6:.1f}" text-anchor="middle" '
        f'font-size="10.5" font-weight="700" fill="{c_text}">${tot_start:.2f}T</text>'
    )
    parts.append(
        f'<text x="{lx0 + (n_q - 0.5) * bar_step:.1f}" y="{ly(tot_end) - 6:.1f}" text-anchor="end" '
        f'font-size="10.5" font-weight="700" fill="{c_text}">${tot_end:.2f}T</text>'
    )

    # Axis line & legend
    parts.append(
        f'<line x1="{lx0}" y1="{ly0 + lh}" x2="{lx0 + lw}" y2="{ly0 + lh}" stroke="{c_axis}" stroke-width="1.2"/>'
    )
    leg_y = ly0 + lh + 38
    legend_items = [
        (c_uit, "UIT ETF (SPY/QQQ/DIA/MDY)"),
        (c_etf, "N-1A ETF (incl. Vanguard hybrid)"),
        (c_mf, "N-1A Mutual Fund"),
    ]
    cx = lx0
    for col, lbl in legend_items:
        parts.append(f'<rect x="{cx}" y="{leg_y - 9}" width="11" height="11" rx="2" fill="{col}"/>')
        parts.append(f'<text x="{cx + 16}" y="{leg_y}" font-size="10.5" fill="{c_text}">{lbl}</text>')
        cx += 172 if "Mutual" not in lbl else 140

    # --- RIGHT PANEL: Negative-Redemption Sign Normalization Impact ---
    parts.append(
        f'<text x="{rx0}" y="{ry0 - 10}" font-size="13" font-weight="600" fill="{c_text}">'
        "B. Flow–TNA Reconciliation Error (Negative-Redemption Filers)</text>"
    )
    max_err = 105.0

    def ry(val: float) -> float:
        return ry0 + rh - (min(val, max_err) / max_err) * rh

    for tick in (0, 20, 40, 60, 80, 100):
        yy = ry(float(tick))
        parts.append(
            f'<line x1="{rx0}" y1="{yy:.1f}" x2="{rx0 + rw}" y2="{yy:.1f}" '
            f'stroke="{c_grid}" stroke-width="1"/>'
        )
        parts.append(
            f'<text x="{rx0 - 8}" y="{yy + 4:.1f}" text-anchor="end" font-size="10.5" fill="{c_axis}">'
            f"{tick}%</text>"
        )

    groups = [
        ("MDY 2020Q1\n(Worked Ex.)", mdy_raw_err, mdy_norm_err),
        (f"{n_affected:,} Affected FQs\n(Median / p50)", neg_p50_raw, neg_p50_norm),
        (f"{n_affected:,} Affected FQs\n(Upper Q / p75)", neg_p75_raw, neg_p75_norm),
    ]
    grp_step = rw / len(groups)
    bw = 42.0
    gap = 8.0
    y_zero = ry(0.0)

    for idx, (label, v_raw, v_norm) in enumerate(groups):
        gx = rx0 + idx * grp_step + grp_step / 2.0
        x_raw = gx - bw - gap / 2.0
        x_norm = gx + gap / 2.0

        y_raw = ry(v_raw)
        y_norm = ry(v_norm)
        parts.append(
            f'<rect x="{x_raw:.1f}" y="{y_raw:.1f}" width="{bw:.1f}" height="{max(y_zero - y_raw, 2.0):.1f}" rx="3" fill="{c_raw}"/>'
        )
        parts.append(
            f'<text x="{x_raw + bw / 2:.1f}" y="{y_raw - 6:.1f}" text-anchor="middle" '
            f'font-size="10.5" font-weight="700" fill="{c_raw}">{v_raw:.1f}%</text>'
        )

        parts.append(
            f'<rect x="{x_norm:.1f}" y="{y_norm:.1f}" width="{bw:.1f}" height="{max(y_zero - y_norm, 2.5):.1f}" rx="3" fill="{c_norm}"/>'
        )
        parts.append(
            f'<text x="{x_norm + bw / 2:.1f}" y="{y_norm - 6:.1f}" text-anchor="middle" '
            f'font-size="10.5" font-weight="700" fill="{c_norm}">{v_norm:.2f}%</text>'
        )

        for li, line in enumerate(label.split("\n")):
            parts.append(
                f'<text x="{gx:.1f}" y="{ry0 + rh + 16 + li * 13}" text-anchor="middle" '
                f'font-size="10" fill="{c_axis}">{line}</text>'
            )

    parts.append(
        f'<line x1="{rx0}" y1="{ry0 + rh}" x2="{rx0 + rw}" y2="{ry0 + rh}" stroke="{c_axis}" stroke-width="1.2"/>'
    )
    # Right legend
    parts.append(f'<rect x="{rx0}" y="{leg_y - 9}" width="11" height="11" rx="2" fill="{c_raw}"/>')
    parts.append(
        f'<text x="{rx0 + 16}" y="{leg_y}" font-size="10.5" fill="{c_text}">Raw SEC sign (redemption &lt; 0)</text>'
    )
    parts.append(f'<rect x="{rx0 + 210}" y="{leg_y - 9}" width="11" height="11" rx="2" fill="{c_norm}"/>')
    parts.append(
        f'<text x="{rx0 + 226}" y="{leg_y}" font-size="10.5" fill="{c_text}">Normalized abs(redemption)</text>'
    )

    parts.append("</svg>")
    return "\n".join(parts) + "\n"


def main() -> int:
    fq = pl.read_parquet(PANEL_DIR / "fund_quarter_panel.parquet")

    # Panel A: AUM ($T) by quarter & fund_structure
    by_q = (
        fq.group_by(["quarter", "fund_structure"])
        .agg((pl.col("lagged_net_assets").sum() / 1e12).alias("aum_t"))
        .pivot(on="fund_structure", index="quarter", values="aum_t")
        .fill_null(0.0)
        .sort("quarter")
    )
    quarters = by_q["quarter"].to_list()
    etf_t = by_q["N1A_ETF"].to_list()
    mf_t = by_q["N1A_MUTUAL_FUND"].to_list()
    uit_t = by_q["UIT_ETF"].to_list()

    # Panel B: Exact monthly-compounded raw vs normalized flow-TNA reconciliation error
    from nport_panel.calendar import generate_quarters
    from nport_panel.clean_base import build_filings_context, clean_filings, clean_returns
    from nport_panel.dedup import dedup_flows, dedup_returns

    fil_raw = pl.read_parquet(ZIPLIME_NPORT_DIR / "data" / "filings" / "**" / "*.parquet")
    ctx = build_filings_context(clean_filings(fil_raw))
    raw_flw = (
        pl.scan_parquet(ZIPLIME_NPORT_DIR / "data" / "flows" / "**" / "*.parquet")
        .select("accession_number", "month_end", "redemption", "net_flow")
        .collect()
        .join(ctx.select("accession_number", "fund_uid", "is_amendment", "filed_date"), on="accession_number", how="inner")
    )
    ret_clean = clean_returns(
        pl.read_parquet(ZIPLIME_NPORT_DIR / "data" / "returns" / "**" / "*.parquet"), ctx
    )

    q_specs = generate_quarters((2020, 1), (2025, 4))
    monthly_parts = []
    for spec in q_specs:
        m_ends = spec["month_ends"]
        cutoff = spec["cutoff_first_pub"]
        fd = dedup_flows(raw_flw.filter(pl.col("month_end").is_in(m_ends)), as_of_date=cutoff)
        rd = (
            dedup_returns(ret_clean.filter(pl.col("month_end").is_in(m_ends)), as_of_date=cutoff, class_col="class_uid")
            .group_by(["fund_uid", "month_end"])
            .agg(pl.col("total_return_pct").median().alias("med_ret_pct"))
        )
        monthly_parts.append(
            fd.select("fund_uid", "month_end", "redemption", "net_flow")
            .join(rd, on=["fund_uid", "month_end"], how="inner")
            .with_columns(pl.lit(spec["quarter"]).alias("quarter"))
        )
    m_all = (
        pl.concat(monthly_parts, how="vertical")
        .filter(pl.col("med_ret_pct").is_not_null() & pl.col("net_flow").is_not_null())
        .sort(["fund_uid", "quarter", "month_end"])
        .with_columns(
            pl.int_range(1, pl.len() + 1).over(["fund_uid", "quarter"]).alias("_m"),
            pl.len().over(["fund_uid", "quarter"]).alias("_cnt"),
            (pl.col("redemption") < 0.0).any().over(["fund_uid", "quarter"]).alias("any_neg_redemp"),
        )
        .filter((pl.col("_cnt") == 3) & pl.col("any_neg_redemp"))
    )
    m1 = m_all.filter(pl.col("_m") == 1).select("fund_uid", "quarter", (pl.col("med_ret_pct") / 100.0).alias("r1"), pl.col("net_flow").alias("f1"))
    m2 = m_all.filter(pl.col("_m") == 2).select("fund_uid", "quarter", (pl.col("med_ret_pct") / 100.0).alias("r2"), pl.col("net_flow").alias("f2"))
    m3 = m_all.filter(pl.col("_m") == 3).select("fund_uid", "quarter", (pl.col("med_ret_pct") / 100.0).alias("r3"), pl.col("net_flow").alias("f3"))

    cmp = (
        fq.filter(pl.col("flow_tna_reconcil_err_pct").is_not_null())
        .join(m1, on=["fund_uid", "quarter"], how="inner")
        .join(m2, on=["fund_uid", "quarter"], how="inner")
        .join(m3, on=["fund_uid", "quarter"], how="inner")
        .with_columns(
            (
                (
                    (
                        (pl.col("lagged_net_assets") * (1.0 + pl.col("r1")) + pl.col("f1"))
                        * (1.0 + pl.col("r2"))
                        + pl.col("f2")
                    )
                    * (1.0 + pl.col("r3"))
                    + pl.col("f3")
                )
            ).alias("tna_hat_raw")
        )
        .with_columns(
            ((pl.col("ending_net_assets") - pl.col("tna_hat_raw")).abs() / pl.col("lagged_net_assets") * 100.0).alias("raw_err_pct")
        )
    )
    mdy_row = cmp.filter((pl.col("fund_uid") == "CIK:0000936958") & (pl.col("quarter") == "2020Q1")).row(0, named=True)
    mdy_raw_err = float(mdy_row["raw_err_pct"])
    mdy_norm_err = float(mdy_row["flow_tna_reconcil_err_pct"])
    neg_p50_raw = float(cmp["raw_err_pct"].median())
    neg_p50_norm = float(cmp["flow_tna_reconcil_err_pct"].median())
    neg_p75_raw = float(cmp["raw_err_pct"].quantile(0.75))
    neg_p75_norm = float(cmp["flow_tna_reconcil_err_pct"].quantile(0.75))

    svg = _build_svg(
        quarters=quarters,
        etf_t=etf_t,
        mf_t=mf_t,
        uit_t=uit_t,
        mdy_raw_err=mdy_raw_err,
        mdy_norm_err=mdy_norm_err,
        n_affected=cmp.height,
        neg_p50_raw=neg_p50_raw,
        neg_p50_norm=neg_p50_norm,
        neg_p75_raw=neg_p75_raw,
        neg_p75_norm=neg_p75_norm,
    )
    out_path = ROOT_DIR / "docs" / "figures" / "nport_panel_overview.svg"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(svg, encoding="utf-8")
    print(
        f"Wrote {out_path} (MDY 2020Q1 raw={mdy_raw_err:.2f}% -> norm={mdy_norm_err:.2f}%; "
        f"affected n={cmp.height:,}, p50 raw={neg_p50_raw:.2f}% -> norm={neg_p50_norm:.2f}%, "
        f"p75 raw={neg_p75_raw:.2f}% -> norm={neg_p75_norm:.2f}%)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
