# Phase 4 Full-Panel Audit & Validation Report (`nport-panel`)

**Overall Audit Verdict:** **PASS**  
**Generated:** `2026-11-26 16:05:35 UTC` by `scripts/generate_panel_validation.py`  
**Coverage:** `2020Q1`–`2025Q4` (24 calendar quarters; baseline lagged holdings from late 2019)  
**Pinned Inputs:** `ZipLime/fund-holdings-nport` @ `6aa8d40e1b06` (26 quarters, Apache-2.0); `ZipLime/security-master` @ `020edda9cc5d` (Apache-2.0); 31 raw SEC DERA Form N-CEN ZIPs (`2018q3`–`2026q1`); 2 raw SEC Form N-PORT control ZIPs (`2020q1`, `2024q4`).

---

## 1. Executive Audit Verdict & Invariant Checklist

| # | Invariant | Status | Verified Measurement |
|---:|---|---|---|
| 1 | Pytest suite (unit + integration, 100% pass, all 6 DESIGN.md traps + negative redemption) | **PASS** | 93 passed, 0 failed, 0 skipped (exit=0) |
| 2 | Clean-room code & provenance (no GCAP/rosenyoung, no undated unique(cusip), static issuer_cik dropped) | **PASS** | 11 modules scanned; 0 forbidden refs; 0 undated cusip collapses; static issuer_cik dropped=True |
| 3 | SHA-256 manifest byte verification & ZIP integrity | **PASS** | 278/278 input files re-hashed & verified: 26/26 ZipLime N-PORT quarters (4 tables), 8 security-master files (3 dirs), 31/31 SEC N-CEN ZIPs (all zip_integrity_ok=True), 2/2 SEC N-PORT control ZIPs |
| 4 | Zero duplicate keys across all 5 output tables | **PASS** | 0 duplicate keys across 282,621 total rows in 5 tables |
| 5 | All 24 quarters (2020Q1–2025Q4) present in both vintages | **PASS** | first_published=24/24 quarters; realtime_pre_quarter=24/24 quarters |
| 6 | PIT cutoff: first_published lagged_filed_date <= q_end + 90d | **PASS** | 0 violations |
| 7 | PIT cutoff: first_published ncen_filing_date <= q_end + 90d | **PASS** | 0 violations |
| 8 | PIT cutoff: first_published lagged_report_date < q_start & staleness in [1, 95] | **PASS** | report_date>=q_start: 0; staleness out-of-range: 0 |
| 9 | PIT cutoff: realtime_pre_quarter lagged_filed_date <= q_start & ncen_filing_date <= q_start | **PASS** | lagged_filed>q_start: 0; ncen_filed>q_start: 0 |
| 10 | Eligibility: lagged_us_equity_share >= 0.80 and zero excluded fund types (both vintages) | **PASS** | FP violations: 0; RT violations: 0 (structures: ['N1A_ETF', 'N1A_MUTUAL_FUND', 'UIT_ETF']) |
| 11 | Zero unstripped sentinel strings in fund_uid / fund_name (both vintages) | **PASS** | 0 sentinel or null fund_uid rows; 0 sentinel fund_name rows |
| 12 | Zero NaN or Inf across all numeric columns of all 5 output tables | **PASS** | 0 NaN/Inf values |
| 13 | All 4 primary benchmarks + 3 UIT controls present 24/24 quarters in both vintages | **PASS** | XBI, XLK, Vanguard 500, SPY, QQQ, DIA, MDY all 24/24Q in first_published & realtime_pre_quarter |
| 14 | Corporate-reorg CIK integrity: Meta/FB (24/24Q), Alphabet (24/24Q), legacy pre-2015 Google (0/24Q) | **PASS** | 0001326801=24/24Q, 0001652044=24/24Q, 0001288776=0/24Q in both vintages |
| 15 | Tier 5 issuer_lei fallback date gate (zero cross-panel future look-ahead) | **PASS** | 0 rows with earliest_filed_date > row.filed_date |
| 16 | Released panel SHA-256 checksums (`data/panel/SHA256SUMS.txt`) | **PASS** | 5/5 Parquet SHA-256 checksums verified |
| 17 | Holder-count monotonicity, publication-date replay & reused-ticker/RF guards (quarter-start vintage) | **PASS** | count violations (FP/RT): 0/0; 2024Q3 pub-date replay diffs: 0/308,551; System1 SPDR leaks: 0 (flow>0=True); ProShares->Pluri leaks: 0; Hallmark 2024Q1 FTD-lag Tier1 leaks: 0; Ferguson 23Q3/24Q3 & GOOG 25Q4 OK |

### Pytest Verification & `DESIGN.md` Trap Coverage

- **Command:** `.venv/bin/pytest -v` → **93 passed, 0 failed, 0 skipped** (`exit=0`, 100% pass rate).

| DESIGN.md Trap / Data Fix | Explicit Test Coverage | Status |
|---|---|---|
| Trap #1 (Unstripped 'N/A'/'XX' sentinels) | `test_clean_filings_sentinels_cik_and_fund_uid`, `test_clean_holdings_sentinels_dummy_cusips_trap6_and_static_cik_drop`, `test_strip_sentinel_expr_trap1` | **PASS** |
| Trap #2 (Fabricated net_flow=0.0 on all-NULL flows) | `test_clean_flows_trap2_and_context_join` | **PASS** |
| Trap #3 (Same-day filing tie-breaking) | `test_trap3_same_day_nport_p_vs_amendment`, `test_trap3_same_day_two_amendments_accession_tiebreak` | **PASS** |
| Trap #4 (Overlapping MON1..MON3 FYE-change dedup) | `test_trap4_flows_overlapping_months_fye_change`, `test_trap4_returns_overlapping_months_by_class` | **PASS** |
| Trap #5 (Cross-quarter N-CEN amendments & no look-ahead) | `test_cross_quarter_ncen_amendment_no_lookahead` | **PASS** |
| Trap #6 (Zero-valued holdings retention) | `test_compute_stock_passive_exposure_dual_class_zero_value_and_cal_fye`, `test_clean_holdings_sentinels_dummy_cusips_trap6_and_static_cik_drop`, `test_trap6_dedup_holdings_preserves_zero_value_and_drops_superseded` | **PASS** |
| Negative-redemption sign normalization (~19.5% N-PORT) | `test_clean_flows_normalizes_negative_redemptions` | **PASS** |
| Tier 5 LEI date gate (zero cross-panel look-ahead) | `test_tier5_lei_fallback_enforces_earliest_filed_date_no_lookahead`, `test_tier5_lei_zero_lookahead_and_exposure_coverage_columns` | **PASS** |

### Point-in-Time Vintage Summary (90-Day Vintage vs. Quarter-Start Public Holdings)

| Vintage | Lagged Holdings & N-CEN Cutoff | Fund-Quarters | Distinct Funds | 2020Q1 AUM ($B) | 2025Q4 AUM ($B) | Stock-Quarter Rows | Distinct Stocks | Median Staleness (d) | Calendar-FYE Share |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **90-day vintage** (`first_published`, default) | `filed_date <= q_end + 90d` | 23,803 | 1,366 | 5,337.28 | 12,670.84 | 106,673 | 6,236 | 31.0 | 47.7% |
| **Quarter-start holdings + subsequently reported flows** (`realtime_pre_quarter`) | `filed_date <= q_start` (flows `<= q_end + 90d`) | 18,462 | 1,079 | 4,340.09 | 10,302.54 | 100,122 | 5,721 | 92.0 | 0.0% |

> **Timing semantics:** Form N-PORT filings are due up to 60 days after quarter-end, so a calendar-FYE fund's December 31 portfolio is not publicly filed until January–February. Under `realtime_pre_quarter` (quarter-start public holdings paired with subsequently reported flows), every portfolio weight and N-CEN eligibility classification is publicly known on EDGAR on or before `q_start` (`filed_date <= q_start`, staleness $\le 95$ days), while quarter-$q$ realized flows become observable later on `max_flow_filed_date` (bounded by `q_end + 90d`). Under the **90-day vintage** (`first_published`, `cutoff = q_end + 90d`), all contemporaneous pre-quarter holdings and day-90 reported flows are included while excluding later-year restatements; use `flow_coverage_value_share` and `n_passive_funds_with_flows` to inspect staggered-FYE flow coverage at day 90.

---

## 2. Output Table Inventory & Uniqueness Audit

| Output Table (`data/panel/`) | Primary Key | Rows | Distinct Keys | Duplicates | Cols | Size (MB) | Description |
|---|---|---:|---:|---:|---:|---:|---|
| `fund_quarter_panel.parquet` | `(fund_uid, quarter)` | 23,803 | 23,803 | **0** | 58 | 3.16 | Default (`first_published`, cutoff `q_end + 90d`) passive U.S. equity fund-quarter panel |
| `fund_quarter_panel_realtime.parquet` | `(fund_uid, quarter)` | 18,462 | 18,462 | **0** | 58 | 2.29 | Strict real-time (`realtime_pre_quarter`, cutoff `q_start`) fund-quarter panel |
| `class_quarter_returns.parquet` | `(fund_uid, class_uid, quarter)` | 33,561 | 33,561 | **0** | 6 | 0.27 | Separate share-class quarterly compounded returns (eligible funds) |
| `stock_passive_exposure.parquet` | `(issuer_cik, quarter)` | 106,673 | 106,673 | **0** | 16 | 7.43 | Stock-level lagged passive holdings & flow exposure (`first_published`) |
| `stock_passive_exposure_realtime.parquet` | `(issuer_cik, quarter)` | 100,122 | 100,122 | **0** | 16 | 5.46 | Stock-level lagged passive holdings & flow exposure (`realtime_pre_quarter`) |

**Interim Audit Artifacts (`data/interim/`):**
- `ncen_all.parquet`: **113,795** rows (1.67 MB)
- `filing_equity_shares.parquet`: **326,633** rows (10.16 MB)
- `eligible_holdings_resolved.parquet`: **9,660,738** rows (253.95 MB)
- `lei_fallback_map.parquet`: **4,470** rows (0.07 MB)

---

## 3. Quarter-by-Quarter Fund Counts & Total Lagged AUM (`2020Q1`–`2025Q4`)

Default vintage (`first_published`, `cutoff = q_end + 90d`), split by canonical `fund_structure` (`N1A_MUTUAL_FUND`, `N1A_ETF`, `UIT_ETF`), plus Vanguard-style multi-class hybrid ETF series (`is_hybrid_etf_share_class == True`, a subset of `N1A_ETF`) and a side-by-side comparison against `realtime_pre_quarter` (`cutoff = q_start`).

| Quarter | N1A MF (n) | N1A MF AUM ($B) | N1A ETF (n) | N1A ETF AUM ($B) | UIT ETF (n) | UIT ETF AUM ($B) | Total (n) | Total AUM ($B) | Hybrid ETF-Class (n / $B) | Real-Time (n / $B) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `2020Q1` | 304 | 1,242.16 | 556 | 3,659.77 | 4 | 435.35 | **864** | **5,337.28** | 42 / 2,299.30 | 686 / 4,340.09 |
| `2020Q2` | 308 | 1,112.71 | 570 | 3,050.82 | 4 | 355.03 | **882** | **4,518.55** | 42 / 1,908.47 | 694 / 4,717.33 |
| `2020Q3` | 316 | 1,185.36 | 589 | 3,500.90 | 4 | 422.51 | **909** | **5,108.77** | 42 / 2,235.68 | 722 / 3,788.92 |
| `2020Q4` | 323 | 1,310.82 | 615 | 3,786.64 | 4 | 467.83 | **942** | **5,565.29** | 42 / 2,411.81 | 726 / 4,507.06 |
| `2021Q1` | 323 | 1,402.24 | 620 | 4,322.28 | 4 | 520.91 | **947** | **6,245.42** | 42 / 2,744.02 | 720 / 4,790.59 |
| `2021Q2` | 320 | 1,520.19 | 630 | 4,760.02 | 4 | 544.90 | **954** | **6,825.11** | 42 / 2,977.74 | 743 / 5,548.88 |
| `2021Q3` | 322 | 1,671.42 | 647 | 5,171.04 | 4 | 602.22 | **973** | **7,444.69** | 41 / 3,192.98 | 752 / 5,971.19 |
| `2021Q4` | 331 | 1,750.45 | 665 | 5,331.74 | 4 | 619.43 | **1,000** | **7,701.62** | 42 / 3,311.36 | 774 / 6,553.36 |
| `2022Q1` | 325 | 1,847.85 | 672 | 5,809.61 | 4 | 723.17 | **1,001** | **8,380.64** | 42 / 3,596.83 | 773 / 6,616.90 |
| `2022Q2` | 328 | 1,774.77 | 671 | 5,643.35 | 4 | 665.69 | **1,003** | **8,083.82** | 42 / 3,472.26 | 791 / 7,218.57 |
| `2022Q3` | 328 | 1,589.01 | 679 | 4,885.12 | 4 | 544.88 | **1,011** | **7,019.02** | 42 / 2,970.04 | 792 / 6,912.68 |
| `2022Q4` | 325 | 1,541.54 | 695 | 4,720.29 | 4 | 518.48 | **1,024** | **6,780.30** | 42 / 2,865.70 | 789 / 5,931.23 |
| `2023Q1` | 327 | 1,577.29 | 664 | 5,052.80 | 4 | 549.67 | **995** | **7,179.75** | 42 / 3,062.10 | 770 / 5,678.17 |
| `2023Q2` | 330 | 1,630.12 | 660 | 5,324.68 | 4 | 596.40 | **994** | **7,551.20** | 42 / 3,271.05 | 752 / 6,080.99 |
| `2023Q3` | 331 | 1,710.72 | 665 | 5,655.81 | 4 | 672.25 | **1,000** | **8,038.78** | 42 / 3,512.37 | 779 / 6,445.30 |
| `2023Q4` | 329 | 1,775.12 | 678 | 5,598.35 | 4 | 648.00 | **1,011** | **8,021.47** | 42 / 3,428.22 | 781 / 6,974.62 |
| `2024Q1` | 322 | 1,825.16 | 683 | 6,164.57 | 4 | 774.34 | **1,009** | **8,764.08** | 42 / 3,784.56 | 767 / 6,681.96 |
| `2024Q2` | 318 | 2,055.24 | 684 | 6,834.47 | 4 | 850.88 | **1,006** | **9,740.59** | 42 / 4,203.54 | 789 / 7,652.55 |
| `2024Q3` | 320 | 2,131.07 | 708 | 7,061.89 | 4 | 881.76 | **1,032** | **10,074.72** | 42 / 4,322.97 | 792 / 8,353.20 |
| `2024Q4` | 327 | 2,327.32 | 714 | 7,647.05 | 4 | 944.06 | **1,045** | **10,918.43** | 42 / 4,657.74 | 793 / 8,695.95 |
| `2025Q1` | 325 | 2,422.95 | 729 | 7,994.48 | 4 | 1,002.24 | **1,058** | **11,419.67** | 42 / 4,821.56 | 802 / 9,274.39 |
| `2025Q2` | 320 | 2,397.42 | 722 | 7,801.61 | 4 | 933.00 | **1,046** | **11,132.03** | 42 / 4,669.92 | 826 / 9,755.30 |
| `2025Q3` | 320 | 2,454.38 | 717 | 8,410.53 | 4 | 1,048.99 | **1,041** | **11,913.90** | 42 / 5,144.90 | 820 / 9,295.79 |
| `2025Q4` | 322 | 2,664.47 | 730 | 8,886.56 | 4 | 1,119.81 | **1,056** | **12,670.84** | 42 / 5,275.82 | 829 / 10,302.54 |
| **24Q Sum / Mean** | **7,744** | *mean* 1,788.32 | **15,963** | *mean* 5,711.43 | **96** | *mean* 685.08 | **23,803** | *mean* **8,184.83** | **1,007** | **18,462** (*mean* 6,753.65) |

- **Vanguard Hybrid ETF-Share-Class Note:** `42` multi-class N-1A series (`is_hybrid_etf_share_class == True`, 42 distinct series, 1,007 fund-quarters) report both mutual-fund and ETF share classes under a single N-1A series (e.g., Vanguard 500 `S000002839`: VFIAX/VFFSX/VFINX/VOO). They account for **\$5,275.82B** (41.6% of total `2025Q4` passive U.S. equity AUM) and are classified under `N1A_ETF` with an explicit `is_hybrid_etf_share_class` flag so researchers can separate pure ETFs from hybrid multi-class series.

---

## 4. Cross-Panel Quality Distributions (`p5` / `p25` / `p50` / `p75` / `p95`)

### 4.1 Core Coverage, Reconciliation, Staleness, Resolution & Equity Share Distributions

| Metric | Vintage / Scope | `n` | `p5` | `p25` | `p50` (Median) | `p75` | `p95` |
|---|---|---:|---:|---:|---:|---:|---:|
| `holdings_to_nav_ratio` | `first_published` | 23,803 | 0.9981 | 0.9998 | **1.0030** | 1.0226 | 1.1464 |
| `holdings_to_total_assets_ratio` | `first_published` | 23,803 | 0.9752 | 0.9979 | **0.9990** | 0.9996 | 1.0040 |
| `flow_tna_reconcil_err_pct` (Net Flow) | `first_published` (all cal-FYE) | 11,048 | 0.012% | 0.094% | **0.346%** | 0.839% | 7.185% |
| `flow_tna_reconcil_err_sr_pct` (Sales − Redemp) | `first_published` (all cal-FYE) | 11,048 | 0.009% | 0.062% | **0.241%** | 0.599% | 2.754% |
| `holdings_staleness_days` | `first_published` | 23,803 | 1.0 d | 1.0 d | **31.0 d** | 61.0 d | 62.0 d |
| `holdings_staleness_days` | `realtime_pre_quarter` | 18,462 | 60.0 d | 62.0 d | **92.0 d** | 93.0 d | 93.0 d |
| `issuer_resolution_vw_pct` | `first_published` | 23,803 | 96.731% | 99.744% | **100.000%** | 100.000% | 100.000% |
| `issuer_resolution_vw_pct` | `realtime_pre_quarter` | 18,462 | 95.115% | 99.596% | **99.963%** | 100.000% | 100.000% |
| `lagged_us_equity_share` (%) | `first_published` (>=80%) | 23,803 | 87.30% | 94.48% | **96.43%** | 98.78% | 99.95% |

- **Holdings-to-NAV Upper Tail (Securities-Lending Cash Collateral):** `holdings_to_nav_ratio` has a median of **1.0030** and a `p95` of **1.1464**, whereas `holdings_to_total_assets_ratio` sits tightly around median **0.9990** (`p95 = 1.0040`). The upper tail of `holdings_to_nav_ratio` reflects securities-lending cash collateral reinvested in short-term investment vehicles (`STIV`) on the asset side (matched by a collateral-return liability in `total_liabilities`), as verified on `XBI` in Phase 1 Gate 3.
- **Staleness & Calendar-FYE Share:** `is_calendar_fye` (`holdings_staleness_days <= 5`) covers **47.7%** of fund-quarters in `first_published` (median **31.0** days; `p75 = 61.0` days) vs. **0.0%** in `realtime_pre_quarter` (median **92.0** days; `p25 = 62.0`, `p75 = 93.0` days).

### 4.2 Flow–TNA Reconciliation Error by Fund Structure & Redemption Sign-Convention Fix

| Fund Structure | Metric | `n` (cal-FYE 3m) | `p5` | `p25` | `p50` (Median) | `p75` | `p95` |
|---|---|---:|---:|---:|---:|---:|---:|
| `N1A_MUTUAL_FUND` | Net Flow (`flow_tna_reconcil_err_pct`) | 5,169 | 0.009% | 0.043% | **0.169%** | 1.123% | 11.346% |
| `N1A_MUTUAL_FUND` | Sales − Redemp (`flow_tna_reconcil_err_sr_pct`) | 5,169 | 0.006% | 0.029% | **0.078%** | 0.265% | 4.174% |
| `N1A_ETF` | Net Flow (`flow_tna_reconcil_err_pct`) | 5,813 | 0.032% | 0.220% | **0.431%** | 0.768% | 2.423% |
| `N1A_ETF` | Sales − Redemp (`flow_tna_reconcil_err_sr_pct`) | 5,813 | 0.031% | 0.203% | **0.418%** | 0.767% | 2.423% |
| `UIT_ETF` | Net Flow (`flow_tna_reconcil_err_pct`) | 66 | 0.064% | 0.190% | **0.303%** | 0.402% | 0.812% |
| `UIT_ETF` | Sales − Redemp (`flow_tna_reconcil_err_sr_pct`) | 66 | 0.064% | 0.190% | **0.303%** | 0.402% | 0.812% |

- **Negative-Redemption Sign Normalization (`clean_base.py`):** Across all **978,769** raw N-PORT monthly flow rows (`2019q4`–`2026q1`), **190,264** of **977,583** non-null `redemption` entries (**19.46%** of non-null, **19.44%** of all rows — notably iShares, T. Rowe Price, and 2020–2023 MDY) report `REDEMPTION_FLOW` as a negative number rather than a positive outflow magnitude. Taking `abs(redemption)` (while flagging `redemption_was_negative`) eliminates spurious double-counting of outflows and brings overall median monthly-compounded TNA reconciliation error down to **0.346%** (Net Flow) and **0.241%** (Sales − Redemption), with `N1A_ETF` median **0.431%** and `UIT_ETF` median **0.303%**.

### 4.3 Dated Security-to-Issuer Resolution Tier Breakdown (`eligible_holdings_resolved.parquet`)

Across all **9,660,738** eligible lagged holding rows, **9,181,843** rows (**\$192.12T** cumulative lagged position value across 24 quarters) are U.S. common equity (`asset_category == 'EC'` & `investment_country == 'US'`).

| Resolution Tier | US `EC` Rows | Share of Rows (%) | Cumulative Value ($T) | Share of Value (%) |
|---|---:|---:|---:|---:|
| Tier 1 — Dated `cusip_map` × `identifiers(ticker)` | 9,032,271 | 98.371% | 189.562 | 98.669% |
| Tier 2 — Dated `cusip_map` direct CIK ∩ CIK lifespan | 42,807 | 0.466% | 0.373 | 0.194% |
| Tier 3 — Unambiguous dated non-fund `cusip6` | 13,218 | 0.144% | 0.037 | 0.019% |
| Tier 4 — Dated holding `ticker` fallback | 30,922 | 0.337% | 0.130 | 0.068% |
| Tier 5 — Unambiguous cross-panel `issuer_lei` fallback | 15,265 | 0.166% | 0.047 | 0.025% |
| Unresolved (no operating-company EDGAR CIK) | 47,360 | 0.516% | 1.970 | 1.025% |
| **Total Resolved (Tiers 1–5)** | **9,134,483** | **99.484%** | **190.150** | **98.975%** |

**Top Unresolved U.S. `EC` Positions (Diagnostic):**

| CUSIP | Issuer Name (as reported in N-PORT) | Rows | Cumulative Value ($B) | Explanation |
|---|---|---:|---:|---|
| `NULL` | MASTER INVESTMENT PORTFOLIO | 120 | 930.75 | Master-feeder / commingled index-trust unit (not an operating-company stock) |
| `922031695` | Vanguard Real Estate II Index Fund | 23 | 190.64 | Master-feeder / commingled index-trust unit (not an operating-company stock) |
| `85749T756` | State Street Equity 500 Index II Portfolio | 22 | 109.30 | Master-feeder / commingled index-trust unit (not an operating-company stock) |
| `NULL` | SSgA Funds Management, Inc. | 24 | 85.13 | Master-feeder / commingled index-trust unit (not an operating-company stock) |
| `NULL` | BlackRock Index Funds, Inc. | 24 | 65.20 | Master-feeder / commingled index-trust unit (not an operating-company stock) |
| `NULL` | JNL Mid Cap Index Fund | 16 | 52.78 | Master-feeder / commingled index-trust unit (not an operating-company stock) |

### 4.4 Rule 35d-1 U.S. Equity Share Threshold Sensitivity (`70%` / `80%` / `90%`)

Evaluated across all **50,396** point-in-time N-CEN passive candidate fund-quarters paired to a lagged N-PORT filing (`first_published` vintage):

| Minimum `lagged_us_equity_share` | Eligible Fund-Quarters | Distinct Funds | `2025Q4` Funds | `2025Q4` Lagged AUM ($B) | Share of 80% Baseline AUM |
|---|---:|---:|---:|---:|---:|
| `>= 70%` | 25,110 | 1,437 | 1,117 | 12,719.93 | 100.39% |
| `>= 80%` *(default Rule 35d-1)* | 23,803 | 1,366 | 1,056 | 12,670.84 | 100.00% |
| `>= 90%` | 21,931 | 1,253 | 959 | 12,551.65 | 99.06% |

---

## 5. Stock-Level Passive Flow Exposure Audit

| Metric | `stock_passive_exposure.parquet` (`first_published`) | `stock_passive_exposure_realtime.parquet` (`realtime_pre_quarter`) |
|---|---:|---:|
| Total `(issuer_cik, quarter)` rows | 106,673 | 100,122 |
| Distinct `issuer_cik`s | 6,236 | 5,721 |
| Duplicate `(issuer_cik, quarter)` keys | 0 | 0 |
| NaN / Inf values across all float columns | 0 | 0 |
| Quarterly issuer count (min / median / max) | 3,929 / 4,453 / 4,851 | 3,869 / 4,157 / 4,484 |
| `2020Q1` / `2025Q4` issuer counts | 3,929 / 4,301 | 3,932 / 3,982 |
| `2025Q4` Total Lagged Passive Holdings ($B) | 12,286.72 | 10,006.80 |

### Dated Bridge Corporate-Reorganization Verification (Both Vintages)

| Issuer | `issuer_cik` | Expected (`2020Q1`–`2025Q4`) | `first_published` Quarters | `realtime_pre_quarter` Quarters | `2025Q4` Lagged Passive Holdings ($B) | Status |
|---|---|---|---:|---:|---:|---|
| Meta Platforms (formerly Facebook `FB`) | `0001326801` | `24/24` | 24/24 | 24/24 | 276.22 | **PASS** |
| Alphabet Inc. (`GOOG` + `GOOGL` collapsed) | `0001652044` | `24/24` | 24/24 | 24/24 | 419.60 | **PASS** |
| Legacy Google Inc. (pre-2015 reorg) | `0001288776` | `0/24` | 0/24 | 0/24 | 0.00 | **PASS** |

### Top 10 U.S. Stocks by `2025Q4` Lagged Passive Holdings (`first_published`)

| Rank | `issuer_cik` | Ticker | Issuer Name | Lagged Passive Holdings ($B) | `2025Q4` Passive Flow ($B) | Flow / Holdings (%) | Passive Funds (`n`) |
|---:|---|---|---|---:|---:|---:|---:|
| 1 | `0001045810` | `NVDA` | NVIDIA Corp | 786.53 | +11.55 | +1.47% | 407 |
| 2 | `0000789019` | `MSFT` | Microsoft Corp | 687.05 | +10.01 | +1.46% | 416 |
| 3 | `0000320193` | `AAPL` | Apple Inc | 650.00 | +9.62 | +1.48% | 381 |
| 4 | `0001652044` | `GOOGL` | Alphabet Inc | 419.60 | +5.99 | +1.43% | 405 |
| 5 | `0001018724` | `AMZN` | Amazon.com Inc | 358.39 | +5.40 | +1.51% | 370 |
| 6 | `0001730168` | `AVGO` | Broadcom Inc | 291.25 | +4.60 | +1.58% | 364 |
| 7 | `0001326801` | `META` | Meta Platforms Inc | 276.22 | +3.80 | +1.38% | 384 |
| 8 | `0001318605` | `TSLA` | Tesla Inc | 205.21 | +3.00 | +1.46% | 323 |
| 9 | `0000019617` | `JPM` | JPMorgan Chase & Co | 146.84 | +2.68 | +1.83% | 312 |
| 10 | `0001067983` | `BRK/B` | Berkshire Hathaway Inc | 144.43 | +2.37 | +1.64% | 270 |

---

## 6. Dedicated Benchmark Verification (`XBI`, `XLK`, `Vanguard 500`, `SPY` & UIT Controls)

### 6.1 Cross-Benchmark 24-Quarter Summary (`2020Q1`–`2025Q4`)

| Fund | `fund_uid` | Structure | Quarters (FP / RT) | `2020Q1` AUM ($B) | `2025Q4` AUM ($B) | Cum. Net Flow ($B) | Med. Hold/NAV | Med. Hold/TA | Med. TNA Err (%) | Med. Stale (d) | Med. Issuer Res (%) | Share Classes |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **XBI** | `S000010018` | `N1A_ETF` | 24/24 / 24/24 | 4.33 | 5.71 | +2.44 | 1.0851 | 0.9927 | 0.380% | 1.0 | 100.000% | 1 |
| **XLK** | `S000006415` | `N1A_ETF` | 24/24 / 24/24 | 26.00 | 90.25 | +7.56 | 1.0009 | 0.9978 | 0.238% | 1.0 | 100.000% | 1 |
| **Vanguard 500** | `S000002839` | `N1A_ETF` | 24/24 / 24/24 | 534.92 | 1,409.25 | +201.08 | 1.0006 | 0.9992 | 0.375% | 1.0 | 99.940% | 4 |
| **SPY** | `CIK:0000884394` | `UIT_ETF` | 24/24 / 24/24 | 307.39 | 672.73 | +57.01 | 1.0029 | 0.9930 | 0.329% | 1.0 | 99.933% | 1 |
| **QQQ** | `CIK:0001067839` | `UIT_ETF` | 24/24 / 24/24 | 87.22 | 385.76 | +85.79 | 1.0017 | 0.9998 | 0.190% | 1.0 | 100.000% | 1 |
| **DIA** | `CIK:0001041130` | `UIT_ETF` | 24/24 / 24/24 | 21.61 | 37.79 | +5.39 | 1.0004 | 0.9935 | — | 62.0 | 100.000% | 1 |
| **MDY** | `CIK:0000936958` | `UIT_ETF` | 24/24 / 24/24 | 19.13 | 23.54 | -3.36 | 1.0031 | 0.9989 | 0.346% | 1.0 | 99.778% | 1 |

- **Vanguard 500 (`S000002839`) Share-Class Accounting:** All **4** share classes (`C000007773`, `C000007774`, `C000092055`, `C000170274`) are kept strictly separate in `class_quarter_returns.parquet` across all 24 quarters, with a median cross-class quarterly return spread of **3.36 bps** and maximum quarterly spread of **4.22 bps** (well inside the Phase 1 Gate 2 bound of `<= 15 bps/quarter` or `<= 5 bps/month`).
- **Staggered-FYE UIT Control (`DIA`, `CIK:0001041130`):** `DIA` has an October 31 fiscal year-end (N-PORT report dates Jan 31 / Apr 30 / Jul 31 / Oct 31), yielding a median `holdings_staleness_days` of **62.0 days** (always within the 95-day window). Because `flow_tna_reconcil_err_pct` is defined for calendar-FYE fund-quarters with quarter-end `ending_net_assets`, `DIA`'s TNA reconciliation error is cleanly `NULL` rather than distorted by mismatched reporting dates.

### 6.2 Full 24-Quarter Verification Table — XBI (`S000010018`)

| Quarter | Lagged Report Date | Lagged Net Assets ($B) | Net Flow ($M) | Median Return (%) | Hold / NAV | TNA Err (%) | Staleness (d) | Issuer Res (%) | Classes |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `2020Q1` | `2019-12-31` | 4.33 | +4.67 | -18.53% | 1.0856 | 0.019% | 1 | 100.000% | 1 |
| `2020Q2` | `2020-03-31` | 3.55 | +152.80 | +44.41% | 1.0729 | 0.523% | 1 | 100.000% | 1 |
| `2020Q3` | `2020-06-30` | 5.22 | +62.33 | -0.47% | 1.1642 | 0.668% | 1 | 100.000% | 1 |
| `2020Q4` | `2020-09-30` | 5.24 | +278.47 | +26.55% | 1.1889 | 1.805% | 1 | 100.000% | 1 |
| `2021Q1` | `2020-12-31` | 7.04 | +530.20 | -3.63% | 1.1541 | 0.059% | 1 | 100.000% | 1 |
| `2021Q2` | `2021-03-31` | 7.27 | +98.32 | -0.10% | 1.1709 | 0.271% | 1 | 99.333% | 1 |
| `2021Q3` | `2021-06-30` | 7.36 | +359.78 | -7.24% | 1.1125 | 0.727% | 1 | 99.332% | 1 |
| `2021Q4` | `2021-09-30` | 7.22 | +760.45 | -11.01% | 1.0693 | 1.105% | 1 | 99.275% | 1 |
| `2022Q1` | `2021-12-31` | 7.11 | +1,211.32 | -19.61% | 1.0744 | 0.595% | 1 | 99.443% | 1 |
| `2022Q2` | `2022-03-31` | 6.95 | +1,082.44 | -17.46% | 1.0873 | 0.679% | 1 | 99.449% | 1 |
| `2022Q3` | `2022-06-30` | 6.89 | -478.97 | +6.91% | 1.0862 | 0.442% | 1 | 100.000% | 1 |
| `2022Q4` | `2022-09-30` | 6.88 | +916.17 | +4.65% | 1.0911 | 0.425% | 1 | 100.000% | 1 |
| `2023Q1` | `2022-12-31` | 8.09 | -1,038.45 | -8.22% | 1.0755 | 0.042% | 1 | 100.000% | 1 |
| `2023Q2` | `2023-03-31` | 6.48 | -518.51 | +9.21% | 1.0762 | 0.602% | 1 | 100.000% | 1 |
| `2023Q3` | `2023-06-30` | 6.51 | -210.60 | -12.23% | 1.0976 | 0.153% | 1 | 100.000% | 1 |
| `2023Q4` | `2023-09-30` | 5.50 | +147.51 | +22.18% | 1.0844 | 0.398% | 1 | 100.000% | 1 |
| `2024Q1` | `2023-12-31` | 6.99 | +143.97 | +6.46% | 1.0884 | 0.011% | 1 | 100.000% | 1 |
| `2024Q2` | `2024-03-31` | 7.55 | -191.28 | -2.32% | 1.0847 | 0.334% | 1 | 100.000% | 1 |
| `2024Q3` | `2024-06-30` | 7.13 | +110.09 | +6.65% | 1.0747 | 0.170% | 1 | 100.000% | 1 |
| `2024Q4` | `2024-09-30` | 7.70 | -650.22 | -8.86% | 1.0774 | 0.362% | 1 | 100.000% | 1 |
| `2025Q1` | `2024-12-31` | 6.37 | -684.76 | -10.00% | 1.0706 | 0.353% | 1 | 100.000% | 1 |
| `2025Q2` | `2025-03-31` | 5.12 | -378.63 | +2.21% | 1.0700 | 0.214% | 1 | 100.000% | 1 |
| `2025Q3` | `2025-06-30` | 4.83 | -88.84 | +20.91% | 1.0619 | 0.171% | 1 | 100.000% | 1 |
| `2025Q4` | `2025-09-30` | 5.71 | +817.04 | +22.13% | 1.0941 | 0.449% | 1 | 100.000% | 1 |

### 6.3 Full 24-Quarter Verification Table — XLK (`S000006415`)

| Quarter | Lagged Report Date | Lagged Net Assets ($B) | Net Flow ($M) | Median Return (%) | Hold / NAV | TNA Err (%) | Staleness (d) | Issuer Res (%) | Classes |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `2020Q1` | `2019-12-31` | 26.00 | +1,005.26 | -11.97% | 1.0021 | 0.726% | 1 | 100.000% | 1 |
| `2020Q2` | `2020-03-31` | 23.70 | +821.89 | +30.43% | 1.0033 | 0.401% | 1 | 100.000% | 1 |
| `2020Q3` | `2020-06-30` | 31.69 | -1,196.93 | +11.90% | 1.0001 | 0.298% | 1 | 100.000% | 1 |
| `2020Q4` | `2020-09-30` | 34.14 | +146.63 | +11.74% | 1.0000 | 0.346% | 1 | 100.000% | 1 |
| `2021Q1` | `2020-12-31` | 38.25 | -848.79 | +2.12% | 1.0003 | 0.220% | 1 | 100.000% | 1 |
| `2021Q2` | `2021-03-31` | 38.11 | -81.25 | +11.52% | 1.0011 | 0.252% | 1 | 100.000% | 1 |
| `2021Q3` | `2021-06-30` | 42.30 | +81.19 | +1.31% | 1.0001 | 0.055% | 1 | 100.000% | 1 |
| `2021Q4` | `2021-09-30` | 42.88 | +1,930.05 | +16.61% | 1.0000 | 0.134% | 1 | 100.000% | 1 |
| `2022Q1` | `2021-12-31` | 51.97 | -21.93 | -8.54% | 0.9999 | 0.278% | 1 | 100.000% | 1 |
| `2022Q2` | `2022-03-31` | 47.37 | +42.32 | -19.69% | 1.0012 | 0.284% | 1 | 100.000% | 1 |
| `2022Q3` | `2022-06-30` | 37.94 | +290.30 | -6.37% | 1.0002 | 0.234% | 1 | 100.000% | 1 |
| `2022Q4` | `2022-09-30` | 35.63 | +760.21 | +5.11% | 1.0026 | 0.242% | 1 | 100.000% | 1 |
| `2023Q1` | `2022-12-31` | 38.08 | -2,323.73 | +21.62% | 1.0018 | 0.441% | 1 | 100.000% | 1 |
| `2023Q2` | `2023-03-31` | 43.64 | -292.71 | +15.42% | 1.0010 | 0.307% | 1 | 100.000% | 1 |
| `2023Q3` | `2023-06-30` | 49.90 | +676.00 | -5.57% | 1.0018 | 0.192% | 1 | 100.000% | 1 |
| `2023Q4` | `2023-09-30` | 47.66 | +2,352.48 | +17.68% | 1.0008 | 0.013% | 1 | 100.000% | 1 |
| `2024Q1` | `2023-12-31` | 58.46 | +2,122.58 | +8.48% | 1.0005 | 0.269% | 1 | 100.000% | 1 |
| `2024Q2` | `2024-03-31` | 65.42 | -610.23 | +8.73% | 1.0015 | 0.431% | 1 | 100.000% | 1 |
| `2024Q3` | `2024-06-30` | 70.21 | -74.62 | -0.01% | 1.0001 | 0.070% | 1 | 100.000% | 1 |
| `2024Q4` | `2024-09-30` | 70.10 | +621.60 | +3.12% | 1.0013 | 0.234% | 1 | 100.000% | 1 |
| `2025Q1` | `2024-12-31` | 72.77 | -390.53 | -11.03% | 1.0049 | 0.100% | 1 | 100.000% | 1 |
| `2025Q2` | `2025-03-31` | 64.24 | +1,035.37 | +22.87% | 1.0004 | 0.234% | 1 | 100.000% | 1 |
| `2025Q3` | `2025-06-30` | 79.81 | +1,199.75 | +11.49% | 1.0000 | 0.035% | 1 | 100.000% | 1 |
| `2025Q4` | `2025-09-30` | 90.25 | +314.42 | +2.24% | 1.0018 | 0.089% | 1 | 100.000% | 1 |

### 6.4 Full 24-Quarter Verification Table — Vanguard 500 (`S000002839`)

| Quarter | Lagged Report Date | Lagged Net Assets ($B) | Net Flow ($M) | Median Return (%) | Hold / NAV | TNA Err (%) | Staleness (d) | Issuer Res (%) | Classes |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `2020Q1` | `2019-12-31` | 534.92 | +18,433.99 | -19.62% | 1.0019 | 0.605% | 1 | 99.944% | 4 |
| `2020Q2` | `2020-03-31` | 443.72 | +1,396.66 | +20.54% | 1.0059 | 0.528% | 1 | 99.935% | 4 |
| `2020Q3` | `2020-06-30` | 533.63 | -4,558.22 | +8.92% | 1.0075 | 0.510% | 1 | 99.929% | 4 |
| `2020Q4` | `2020-09-30` | 573.98 | -3,814.52 | +12.15% | 1.0050 | 0.577% | 1 | 99.933% | 4 |
| `2021Q1` | `2020-12-31` | 636.44 | +17,005.84 | +6.17% | 1.0029 | 0.372% | 1 | 99.920% | 4 |
| `2021Q2` | `2021-03-31` | 690.85 | +9,742.01 | +8.54% | 1.0038 | 0.355% | 1 | 99.913% | 4 |
| `2021Q3` | `2021-06-30` | 757.31 | +11,687.23 | +0.57% | 1.0004 | 0.333% | 1 | 99.909% | 4 |
| `2021Q4` | `2021-09-30` | 770.54 | +5,954.37 | +11.01% | 0.9999 | 0.381% | 1 | 99.906% | 4 |
| `2022Q1` | `2021-12-31` | 858.76 | +25,340.00 | -4.61% | 0.9993 | 0.336% | 1 | 99.867% | 4 |
| `2022Q2` | `2022-03-31` | 842.27 | +5,515.66 | -16.11% | 0.9994 | 0.319% | 1 | 99.883% | 4 |
| `2022Q3` | `2022-06-30` | 709.81 | +15,765.45 | -4.90% | 1.0006 | 0.460% | 1 | 99.890% | 4 |
| `2022Q4` | `2022-09-30` | 686.42 | +10,168.56 | +7.55% | 1.0006 | 0.476% | 1 | 99.889% | 4 |
| `2023Q1` | `2022-12-31` | 745.09 | +5,691.50 | +7.49% | 0.9991 | 0.428% | 1 | 99.908% | 4 |
| `2023Q2` | `2023-03-31` | 803.43 | +16,350.12 | +8.73% | 0.9995 | 0.411% | 1 | 99.992% | 4 |
| `2023Q3` | `2023-06-30` | 887.07 | +12,113.00 | -3.28% | 1.0006 | 0.367% | 1 | 100.000% | 4 |
| `2023Q4` | `2023-09-30` | 866.37 | +16,172.15 | +11.69% | 1.0007 | 0.426% | 1 | 100.000% | 4 |
| `2024Q1` | `2023-12-31` | 980.82 | +30,100.84 | +10.54% | 0.9990 | 0.307% | 1 | 100.000% | 4 |
| `2024Q2` | `2024-03-31` | 1,112.43 | +18,100.93 | +4.27% | 0.9992 | 0.364% | 1 | 100.000% | 4 |
| `2024Q3` | `2024-06-30` | 1,175.15 | +35,149.78 | +5.88% | 1.0030 | 0.276% | 1 | 100.000% | 4 |
| `2024Q4` | `2024-09-30` | 1,276.97 | +47,029.07 | +2.40% | 1.0008 | 0.379% | 1 | 100.000% | 4 |
| `2025Q1` | `2024-12-31` | 1,349.78 | +35,607.23 | -4.28% | 0.9994 | 0.277% | 1 | 100.000% | 4 |
| `2025Q2` | `2025-03-31` | 1,321.88 | +21,785.75 | +10.93% | 1.0006 | 0.241% | 1 | 100.000% | 4 |
| `2025Q3` | `2025-06-30` | 1,487.89 | -182,419.07 | +8.11% | 1.0026 | 0.444% | 1 | 100.000% | 4 |
| `2025Q4` | `2025-09-30` | 1,409.25 | +32,764.30 | +2.64% | 1.0011 | 0.311% | 1 | 100.000% | 4 |

### 6.5 Full 24-Quarter Verification Table — SPY (`CIK:0000884394`)

| Quarter | Lagged Report Date | Lagged Net Assets ($B) | Net Flow ($M) | Median Return (%) | Hold / NAV | TNA Err (%) | Staleness (d) | Issuer Res (%) | Classes |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `2020Q1` | `2019-12-31` | 307.39 | -13,349.37 | -19.50% | 1.0038 | 0.087% | 1 | 99.923% | 1 |
| `2020Q2` | `2020-03-31` | 236.95 | -8,658.48 | +20.47% | 1.0044 | 0.812% | 1 | 99.933% | 1 |
| `2020Q3` | `2020-06-30` | 274.45 | -2,148.25 | +8.91% | 1.0038 | 0.524% | 1 | 99.928% | 1 |
| `2020Q4` | `2020-09-30` | 295.39 | -424.75 | +12.11% | 1.0035 | 0.252% | 1 | 99.932% | 1 |
| `2021Q1` | `2020-12-31` | 329.02 | -2,794.38 | +6.15% | 1.0036 | 0.324% | 1 | 99.917% | 1 |
| `2021Q2` | `2021-03-31` | 345.00 | +1,079.35 | +8.53% | 1.0027 | 0.402% | 1 | 99.910% | 1 |
| `2021Q3` | `2021-06-30` | 374.03 | +12,167.94 | +0.57% | 1.0026 | 0.464% | 1 | 99.907% | 1 |
| `2021Q4` | `2021-09-30` | 386.35 | +27,446.00 | +10.99% | 1.0028 | 0.307% | 1 | 99.904% | 1 |
| `2022Q1` | `2021-12-31` | 455.22 | -15,560.40 | -4.62% | 1.0029 | 0.318% | 1 | 99.854% | 1 |
| `2022Q2` | `2022-03-31` | 416.98 | -4,127.35 | -16.08% | 1.0025 | 0.072% | 1 | 99.872% | 1 |
| `2022Q3` | `2022-06-30` | 346.43 | -2,050.31 | -4.88% | 1.0034 | 0.511% | 1 | 99.880% | 1 |
| `2022Q4` | `2022-09-30` | 326.28 | +7,174.10 | +7.54% | 1.0035 | 0.423% | 1 | 99.886% | 1 |
| `2023Q1` | `2022-12-31` | 356.68 | -7,008.02 | +7.48% | 1.0038 | 0.315% | 1 | 99.905% | 1 |
| `2023Q2` | `2023-03-31` | 374.83 | +15,732.55 | +8.70% | 1.0030 | 0.312% | 1 | 99.992% | 1 |
| `2023Q3` | `2023-06-30` | 422.72 | -6,945.41 | -3.30% | 1.0030 | 0.410% | 1 | 100.000% | 1 |
| `2023Q4` | `2023-09-30` | 400.96 | +50,231.53 | +11.65% | 1.0032 | 0.335% | 1 | 100.000% | 1 |
| `2024Q1` | `2023-12-31` | 497.01 | -9,200.50 | +10.53% | 1.0030 | 0.393% | 1 | 100.000% | 1 |
| `2024Q2` | `2024-03-31` | 536.15 | -15,635.11 | +4.24% | 1.0022 | 0.244% | 1 | 100.000% | 1 |
| `2024Q3` | `2024-06-30` | 540.88 | +20,518.53 | +5.85% | 1.0028 | 0.373% | 1 | 100.000% | 1 |
| `2024Q4` | `2024-09-30` | 591.49 | +20,813.50 | +2.38% | 1.0027 | 0.403% | 1 | 100.000% | 1 |
| `2025Q1` | `2024-12-31` | 623.80 | -20,068.85 | -4.28% | 1.0029 | 0.184% | 1 | 100.000% | 1 |
| `2025Q2` | `2025-03-31` | 576.01 | -874.88 | +10.91% | 1.0028 | 0.153% | 1 | 100.000% | 1 |
| `2025Q3` | `2025-06-30` | 636.78 | -13,069.39 | +8.09% | 1.0026 | 0.348% | 1 | 100.000% | 1 |
| `2025Q4` | `2025-09-30` | 672.73 | +23,766.32 | +2.62% | 1.0025 | 0.303% | 1 | 100.000% | 1 |

