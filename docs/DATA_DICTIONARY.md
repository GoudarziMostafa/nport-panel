# Data Dictionary (`nport-panel` v0.1.0)

This document defines the schema, primary keys, point-in-time timing conventions, and calculation formulas for all five released Parquet tables in `data/panel/`.

---

## 1. Point-in-Time Vintage Definitions

Form N-PORT filings are due up to 60 days after a fund’s fiscal quarter-end. Every table is constructed strictly as-of a filing-date cutoff (`filed_date <= cutoff`) so later-year `NPORT-P/A` or `N-CEN/A` restatements never rewrite earlier quarters. Two vintages are published:

| Vintage | Output Files | Lagged Holdings & N-CEN Cutoff | Quarter-$q$ Flow & Return Cutoff | Interpretation |
|---|---|---|---|---|
| **90-day vintage** (`vintage = "first_published"`, default) | `fund_quarter_panel.parquet`, `stock_passive_exposure.parquet`, `class_quarter_returns.parquet` | `filed_date <= q_end + 90d` | `filed_date <= q_end + 90d` | Reflects all contemporaneous pre-quarter holdings (`report_date < q_start`, staleness `<= 95d`) and quarter-$q$ flows observable by day 90 after quarter-end, excluding later-year restatements. Issuer links use the ±200-day date-bounded `security-master` bridge (allowing spans that start up to 200 days after `report_date` for newly listed/redomiciled issuers, so issuer assignment in the 90-day vintage is retrospective within ±200 days, while Tier 5 LEI fallback enforces `earliest_filed_date <= filed_date`). Because staggered-FYE funds may report quarter-$q$’s third month after day 90, use `n_passive_funds_with_flows`, `passive_holdings_with_flows_lag_usd`, and `flow_coverage_value_share` to inspect exact day-90 flow coverage. |
| **Quarter-start public holdings paired with subsequently reported flows** (`vintage = "realtime_pre_quarter"`) | `fund_quarter_panel_realtime.parquet`, `stock_passive_exposure_realtime.parquet` | `filed_date <= q_start` | `filed_date <= q_end + 90d` | Every lagged portfolio weight, N-CEN eligibility classification, **and per-quarter issuer-link bridge** is constructed strictly from contemporaneous filings and conservative publication-date cutoffs on or before `q_start`: ticker, name, and filing-activity spans (`valid_from`, `valid_to`, `eff_valid_to`, and ranking `observations`) are computed per quarter directly from `security-master` `observations` filtered by `kind != "former_name"`, `observed_on <= q_start`, and conservative accession-year `pub_date <= q_start` (omitting historical XBRL `former_name` records entirely and retiring old CIK tickers once the CIK starts a successor ticker); `cusip_map` supplies only `(cusip, ticker, first_seen)` filtered by conservative estimates of the SEC FTD semi-monthly release schedule (`days 1–15 -> 5th of M+1`, `days 16–31 -> 20th of M+1`, both `<= q_start` and `<= filed_date`, without reading full-history `last_seen`, `observations`, `cik`, `match_method`, or `match_confidence`), with causal within-CUSIP ticker superseding and holding-name security-identity guards (no acronym-only matches and no Tier 3 `cusip6` inheritance for registered-fund `RF`/ETF holdings); Tier 3 `cusip6` inherits solely from non-superseded causal Tier 1 for non-fund holdings with name verification; and Tier 5 LEI uniqueness is computed per quarter solely from `realtime_pre_quarter` filings in quarters `<= q` (`filed_date <= q_start`), making earlier quarter-start assignments invariant to appending post-`q_start` evidence. Those quarter-start holdings are paired with quarter $q$’s subsequently reported realized flows (`filed_date <= q_end + 90d`). `max_flow_filed_date` records the latest filing date among the included positive-holder flows (reconstructing the final day-90 sample still requires waiting until the day-90 cutoff to know which funds did not report). |

---

## 2. Table 1 & Table 2: `fund_quarter_panel.parquet` & `fund_quarter_panel_realtime.parquet`

**Primary Key:** `(fund_uid, quarter)` — verified `0` duplicates.  
**Scope:** Eligible passive U.S. equity open-end N-1A mutual funds, N-1A ETFs (including Vanguard multi-class hybrid series), and S-6 UIT equity ETFs (`SPY`, `QQQ`, `DIA`, `MDY`) with lagged `us_equity_share >= 0.80` for `2020Q1`–`2025Q4`.

| Column | Type | Description |
|---|---|---|
| `fund_uid` | `String` | Canonical fund identifier: `coalesce(nullif_sentinel(series_id), "CIK:" \|\| zfill10(registrant_cik))`. Recovers UIT ETFs (`SPY`=`CIK:0000884394`, `QQQ`=`CIK:0001067839`, `DIA`=`CIK:0001041130`, `MDY`=`CIK:0000936958`). |
| `quarter` | `String` | Calendar quarter label (`2020Q1`–`2025Q4`). |
| `vintage` | `String` | `"first_published"` (90-day vintage) or `"realtime_pre_quarter"` (quarter-start holdings + subsequently reported flows). |
| `fund_name` | `String` | Fund or registrant name from latest as-of Form N-CEN. |
| `investment_company_type` | `String` | Form N-CEN registration type (`"N-1A"` or `"S-6"`). |
| `fund_structure` | `String` | Canonical vehicle type: `"N1A_MUTUAL_FUND"`, `"N1A_ETF"`, or `"UIT_ETF"`. |
| `is_hybrid_etf_share_class` | `Boolean` | `True` for multi-class N-1A series reporting both ETF and conventional mutual-fund share classes (e.g., Vanguard 500 `S000002839`: VFIAX/VFFSX/VFINX/VOO). Flows in N-PORT are series-level and cannot be separated across share classes. |
| `n_share_classes` | `Int32` | Count of distinct share classes in N-CEN `SHARES_OUTSTANDING.tsv` (`NULL` for S-6 UITs). |
| `tickers` | `String` | Comma-separated sorted tickers from N-CEN `SHARES_OUTSTANDING.tsv`. |
| `ncen_accession_number` | `String` | Winning cross-quarter N-CEN accession number (`filing_date <= cutoff`). |
| `ncen_filing_date` | `Date` | Filing date of `ncen_accession_number`. |
| `ncen_report_ending_period` | `Date` | Fiscal period end of `ncen_accession_number`. |
| `is_index`, `is_etf`, `is_multi_inverse_index`, `is_money_market`, `is_fund_of_fund` | `Boolean` | Point-in-time N-CEN Item C.3 / `ETF.tsv` classification flags. Leveraged/inverse, money-market, and fund-of-funds are excluded. |
| `is_ncen_passive_candidate`, `is_eligible_passive_us_equity` | `Boolean` | Eligibility flags (`True` for all rows in the released panel). |
| `passes_us_eq_70`, `passes_us_eq_80`, `passes_us_eq_90` | `Boolean` | Rule 35d-1 lagged U.S. equity threshold sensitivity flags (`70%`, `80%`, `90%`). |
| `lagged_accession_number` | `String` | Pre-quarter N-PORT accession matched to quarter $q$ (`report_date < q_start`, staleness `<= 95d`, `filed_date <= cutoff`). |
| `lagged_report_date` | `Date` | Portfolio report date of `lagged_accession_number`. |
| `lagged_filed_date` | `Date` | EDGAR filing date of `lagged_accession_number`. |
| `lagged_net_assets` | `Float64` | Fund net assets (NAV, USD) at `lagged_report_date`. |
| `lagged_total_assets` | `Float64` | Gross total assets (USD) at `lagged_report_date`. |
| `lagged_cash_not_reported` | `Float64` | Cash not reported in Part C/D (USD) at `lagged_report_date`. |
| `lagged_us_equity_value_usd` | `Float64` | Sum of `value_usd` where `asset_category == "EC"` and `investment_country == "US"`. |
| `lagged_total_holdings_value_usd` | `Float64` | Sum of `value_usd` across all reported holdings (including `STIV` securities-lending cash collateral and `value_usd == 0` rows). |
| `lagged_us_equity_share` | `Float64` | Continuous ratio `lagged_us_equity_value_usd / lagged_net_assets`. |
| `holdings_staleness_days` | `Int32` | Exact days between `q_start` and `lagged_report_date` (`1`–`95`). |
| `is_calendar_fye` | `Boolean` | `holdings_staleness_days <= 5` (calendar quarter-end portfolio). |
| `holdings_to_nav_ratio` | `Float64` | `(lagged_total_holdings_value_usd + coalesce(lagged_cash_not_reported, 0)) / lagged_net_assets`. Exceeds `1.0` when securities-lending cash collateral is reinvested in `STIV`. |
| `holdings_to_total_assets_ratio` | `Float64` | `(lagged_total_holdings_value_usd + coalesce(lagged_cash_not_reported, 0)) / lagged_total_assets`. |
| `sales_q`, `reinvestment_q`, `redemption_q` | `Float64` | Calendar-quarter sums (USD) of available deduplicated monthly series flow observations filed by day 90 (`n_flow_months` months: full 3 months when `has_full_3m_flows == True`, partial when `n_flow_months` is 1 or 2, `NULL` when no monthly flow is observed). `redemption_q` is normalized to a non-negative outflow magnitude (`abs(raw_redemption)`), fixing the 19.46% negative-redemption sign convention in SEC N-PORT. |
| `net_flow_q` | `Float64` | Quarterly net dollar flow: `sales_q + reinvestment_q - redemption_q` (`NULL` when all 3 monthly components are `NULL`). |
| `sales_minus_redemption_q` | `Float64` | Quarterly external net flow excluding reinvested distributions: `sales_q - redemption_q`. |
| `n_flow_months` | `Int32` | Count of calendar months in quarter $q$ (`0`–`3`) with non-null `net_flow` filed by `q_end + 90d`. |
| `has_full_3m_flows` | `Boolean` | `n_flow_months == 3`. Only funds with `has_full_3m_flows == True` contribute to stock-level passive flow exposure. |
| `flow_max_filed_date` | `Date` | Latest EDGAR `filed_date` among the monthly flow observations included in quarter $q$ (bounded by `q_end + 90d`). |
| `n_classes`, `median_return_pct`, `min_return_pct`, `max_return_pct`, `max_class_spread_bps` | `Int32` / `Float64` | Series-level summary of compounded quarterly share-class returns (in percentage points; spread in basis points). |
| `ending_accession_number`, `ending_report_date`, `ending_filed_date`, `ending_net_assets` | `String` / `Date` / `Float64` | End-of-quarter (`report_date == q_end`) N-PORT filing observable by `q_end + 90d` (present for calendar-FYE funds). |
| `tna_hat_nf`, `flow_tna_reconcil_err_pct`, `flow_tna_reconcil_err_sr_pct` | `Float64` | Monthly-compounded TNA law-of-motion predicted ending NAV and absolute percentage reconciliation errors (`abs(ending_net_assets - tna_hat) / lagged_net_assets * 100`) using `net_flow` and `sales_minus_redemption`. |
| `n_us_ec_rows`, `n_us_ec_resolved`, `issuer_resolution_vw_pct` | `Int32` / `Float64` | Count and value-weighted percentage of lagged U.S. `EC` holdings resolved to an SEC `issuer_cik` via the 5-tier date-bounded bridge. |

---

## 3. Table 3: `class_quarter_returns.parquet`

**Primary Key:** `(fund_uid, class_uid, quarter)` — verified `0` duplicates.  
Keeps share classes strictly separate (e.g., all 4 share classes of Vanguard 500 `S000002839`).

| Column | Type | Description |
|---|---|---|
| `fund_uid` | `String` | Canonical fund identifier. |
| `class_uid` | `String` | Cleaned share-class identifier (`coalesce(nullif_sentinel(class_id), "SINGLE")`). |
| `quarter` | `String` | Calendar quarter label (`2020Q1`–`2025Q4`). |
| `quarterly_return_pct` | `Float64` | Compounded quarterly total return in percentage points: `(prod(1 + r_m / 100) - 1) * 100`. |
| `n_return_months` | `Int32` | Number of non-null monthly returns compounded (`0`–`3`). |
| `has_full_3m_returns` | `Boolean` | `n_return_months == 3`. |

---

## 4. Table 4 & Table 5: `stock_passive_exposure.parquet` & `stock_passive_exposure_realtime.parquet`

**Primary Key:** `(issuer_cik, quarter)` — verified `0` duplicates.  
Dual share classes of the same issuer held by a fund (e.g., `GOOG` + `GOOGL` → `0001652044`) are summed within each `(fund_uid, quarter, issuer_cik)` before computing portfolio weight $w_{f,i,q-1} = V_{f,i,q-1} / \text{TNA}_{f,q-1}$.

| Column | Type | Description |
|---|---|---|
| `issuer_cik` | `String` | 10-digit zero-padded SEC issuer CIK resolved via the 5-tier date-bounded bridge (zero Tier 5 look-ahead). |
| `quarter` | `String` | Calendar quarter label (`2020Q1`–`2025Q4`). |
| `passive_holdings_lag_usd` | `Float64` | Sum of lagged U.S. equity holdings $V_{f,i,q-1}$ across **all** eligible passive funds holding `issuer_cik` in that vintage (including funds whose quarter-$q$ flows were not yet filed by day 90). |
| `passive_holdings_with_flows_lag_usd` | `Float64` | Sum of lagged holdings $V_{f,i,q-1}$ restricted strictly to the **matched set of funds contributing to `passive_flow_usd`** (`has_full_3m_flows == True`, non-null `net_flow_q` and weight). |
| `flow_coverage_value_share` | `Float64` | `passive_holdings_with_flows_lag_usd / passive_holdings_lag_usd` (`[0, 1]`). Measures what fraction of lagged passive dollar holdings is covered by day-90 reported flows. |
| `passive_flow_usd` | `Float64` | Estimated passive flow-induced dollar exposure: $\sum_f w_{f,i,q-1} \cdot \text{net\_flow}_{f,q}$ over funds with `has_full_3m_flows == True`. Measures estimated flow exposure, not directly observed fund share trades. |
| `passive_flow_sr_usd` | `Float64` | Same using external net flows excluding reinvested distributions (`sales_minus_redemption_q`). |
| `passive_flow_cal_fye_usd` | `Float64` | `passive_flow_usd` restricted to calendar-FYE funds (`is_calendar_fye == True`, staleness `<= 5d`). |
| `passive_holdings_cal_fye_lag_usd` | `Float64` | Lagged passive holdings restricted to calendar-FYE funds. |
| `passive_flow_to_holdings_ratio` | `Float64` | Full-universe scaled exposure: `passive_flow_usd / passive_holdings_lag_usd`. |
| `passive_flow_to_matched_holdings_ratio` | `Float64` | Matched-denominator scaled exposure: `passive_flow_usd / passive_holdings_with_flows_lag_usd` (avoids attenuation when `flow_coverage_value_share < 1`). |
| `n_passive_funds` | `Int32` | Distinct eligible passive funds holding `issuer_cik` with `value_usd > 0`. |
| `n_passive_funds_total_rows` | `Int32` | Distinct eligible passive funds with any row for `issuer_cik` (including `value_usd == 0`). |
| `n_passive_funds_with_flows` | `Int32` | Distinct eligible passive funds with positive holdings (`value_usd > 0`) contributing non-null flow to `passive_flow_usd`. Always satisfies `0 <= n_passive_funds_with_flows <= n_passive_funds <= n_passive_funds_total_rows`. |
| `max_flow_filed_date` | `Date` | Latest EDGAR `filed_date` among all monthly flows of positive holders (`value_usd > 0`) included in `passive_flow_usd` (reconstructing the final day-90 sample still requires waiting until `q_end + 90d` to confirm which funds did not report). |
| `mean_staleness_days` | `Float64` | Value-weighted mean `holdings_staleness_days` across eligible funds holding `issuer_cik`. |
