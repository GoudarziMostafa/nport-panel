# U.S. Passive Equity Fund Flows & Stock-Level Exposure Panel (`nport-panel`)

## 1. Research Objective & Scope
Build a reproducible, clean-room, Apache-2.0/MIT Python (Polars) pipeline producing a quarterly research panel of **U.S. passive equity fund flows and lagged stock-level exposure** for **2020Q1–2025Q4**, with **late 2019 (`2019Q3`/`2019Q4`)** as baseline.

Do **not** copy code from `global-capital-allocation-project/public-US-funds-data` or `rosenyoung/public-US-funds-data-polars` (both are unlicensed / All Rights Reserved). Only SEC public-domain data and Apache-2.0 `ZipLime` artifacts (preserving `LICENSE` and `NOTICE` if any ZipLime code is adapted) may be used.

---

## 2. Locked Design Decisions

| Parameter | Locked Value | Notes |
|---|---|---|
| **SEC Fair-Access `User-Agent`** | `NPORT_SEC_USER_AGENT` env var (e.g. `nport-panel/0.1 (<contact-email>)`) | Required by `sec.gov` on every HTTP request; throttle $\le 4$ req/s with retry/resume. |
| **Base N-PORT source (default)** | `ZipLime/fund-holdings-nport` pinned at revision `6aa8d40e1b061cc4e537d45478f7eb72e2604364`, configs `filings`, `holdings`, `flows`, `returns` for `2019q4`–`2026q1` (~3.82 GB). | **Ignore** ZipLime `pit`, `fund_holdings.delta`, and static `holdings.issuer_cik`. Fall back to downloading all 26 raw SEC N-PORT ZIPs (~10.5 GB) and running a patched Apache-2.0 parser **only if Phase 1 Fidelity Gate fails**. |
| **N-CEN source** | Raw SEC DERA Form N-CEN ZIPs (`2018q3_ncen.zip`–`2026q1_ncen.zip`, ~400 MB total). | Verify ZIP integrity (`unzip -t`), record SHA-256 per archive, parse `SUBMISSION`, `REGISTRANT`, `FUND_REPORTED_INFO`, `ETF`, `SHARES_OUTSTANDING`, `UIT`. Inspect `ncen_metadata.json` for exact column names across years. |
| **Dated security-to-issuer bridge** | **100% public, date-bounded** (no WRDS access). | Build interval-dated `(cusip, report_date) -> issuer_cik` from `ZipLime/security-master` (`020edda9cc5d37a03982b9e66ee9e6138526128b`: `observations`, `identifiers`, `cusip_map` bounded by `valid_from - 200d <= report_date <= valid_to + 200d`), augmented with N-PORT `issuer_lei` / `isin` / SEC EDGAR public lookups if Phase 1 XBI resolution falls below 98.0%. Never use ZipLime's undated `unique(subset=["cusip"])` collapse. |
| **Vintage / Point-in-Time rule** | **Strictly as-of (`filed_date <= cutoff`)**. | Never allow future amendments (`NPORT-P/A` or `N-CEN/A` filed after the cutoff) to rewrite earlier history. Implement `dedup` with an explicit `as_of_date` cutoff parameter. Emit default panel using **strict real-time observability (`filed_date <= cutoff`)**, supporting both `cutoff = q_start` (publicly known before quarter $q$ begins) and `cutoff = q_end + 90d` (first-published vintage for quarter $q$ outcomes, excluding later-year restatements). Document both clearly in outputs. |
| **Fund identity** | `fund_uid = coalesce(nullif(series_id, "N/A"), "CIK:" || registrant_cik)` | Join `registrant_cik`, `form_type`, `is_amendment`, `filed_date` from `filings` onto `holdings`, `flows`, and `returns`. Recovers `SPY` (`CIK 0000884394`), `QQQ` (`CIK 0001067839`), `DIA`, `MDY` (`series_id IS NULL`) without GCAP's `SERIES_LEI`-splitting bug. |
| **Passive U.S. equity eligibility** | **Point-in-time N-CEN + lagged Rule 35d-1 80% U.S. equity filter.** | Include: (1) N-1A open-end index mutual funds and N-1A index ETFs (`IS_INDEX_FUND == True` from latest as-of N-CEN, excluding leveraged/inverse/money-market/fund-of-funds), AND (2) UIT equity ETFs (`SPY`, `QQQ`, `DIA`, `MDY` via N-CEN `UIT.tsv`, flagged `fund_structure = "UIT_ETF"`). Require lagged `us_equity_share = sum(value_usd where asset_category == "EC" and investment_country == "US") / net_assets >= 0.80` (retain continuous `us_equity_share` column for 70%/80%/90% sensitivity checks). |
| **Calendar-quarter alignment (staggered FYE)** | **Exact calendar-quarter flows + most recent pre-quarter holdings.** | 1. **Series flows:** Deduplicate unpivoted monthly flows on `(fund_uid, month_end)` and sum the exact 3 calendar months of quarter $q$ (flag `n_flow_months == 3`).<br>2. **Class returns:** Keep separate at `(fund_uid, coalesce(nullif(class_id, "N/A"), "SINGLE"), month_end)` and compound to quarter $q$.<br>3. **Lagged holdings:** For quarter $q$ starting on `q_start`, match each fund's latest holdings report with `report_date < q_start` and `(q_start - report_date) <= 95 days`. Store `holdings_staleness_days = (q_start - report_date)` so robustness can compare all passive funds vs. calendar-FYE-only (`<= 5 days`). |

---

## 3. Known Data & Code Traps (Must Have Unit Tests)
1. **Unstripped `'N/A'` / `'XX'` sentinels** in ZipLime `series_name`, `series_lei`, `issuer_lei`, `investment_country`.
2. **Fabricated `net_flow = 0.0`** in ZipLime `flows` when `sales`, `reinvestment`, and `redemption` are all `NULL` (`recompute net_flow = NULL` when all three are `NULL`).
3. **Same-day filing ties** (two `NPORT-P/A`s or `NPORT-P` + `NPORT-P/A` on the same `filed_date`): break ties deterministically with `(filed_date DESC, is_amendment DESC, accession_number DESC)`.
4. **Overlapping `MON1..MON3` flow/return months** when a fund changes fiscal year-end (e.g., `S000000008` in late 2023): deduplicate at `(fund_uid, month_end)` and `(fund_uid, class_id, month_end)`, not merely `(fund_uid, report_date)`.
5. **Cross-quarter N-CEN amendments**: rank N-CEN filings across **all** downloaded N-CEN receipt quarters (not within a single quarter) subject to `filing_date <= cutoff`.
6. **Zero-valued holdings**: retain `value_usd == 0` rows in base holdings (do not drop like GCAP) while handling zero weights cleanly.

---

## 4. Phased Execution Plan & Pass/Fail Gates

### Phase 0 — Environment & Phase 1 Sandbox Downloads
* Initialize Python `>=3.12` project with `polars`, `pyarrow`, `httpx`, `pytest`, `huggingface-hub` (use `uv` if installed, else `python3 -m venv`).
* Download into `data/raw/` with SHA-256 manifest:
  * ZipLime `filings`, `flows`, `returns` (`2019q4`–`2026q1`, ~68 MB) at commit `6aa8d40`.
  * ZipLime `holdings` for `2020q1` and `2024q4` (~300 MB) at commit `6aa8d40`.
  * ZipLime `security-master` (`cusip_map`, `identifiers`, `observations`) at commit `020edda`.
  * 2 raw SEC N-PORT ZIPs (`2020q1_nport.zip`, `2024q4_nport.zip`, ~750 MB) and 2 raw SEC N-CEN ZIPs (`2020q1_ncen.zip`, `2025q1_ncen.zip`, ~30 MB).

### Phase 1 — Go/No-Go Validation Gate (`XBI`, `XLK`, `Vanguard 500`, `SPY`)
Benchmark funds: `XBI` (`S000010018`), `XLK` (`S000006415`), `Vanguard 500 Index Fund` (`S000002839`), and `SPY` (`CIK:0000884394`, null-`series_id` control) across `2020q1` and `2024q4`.

1. **Raw-Archive Fidelity Gate:** Against direct parsing of `2020q1_nport.zip` and `2024q4_nport.zip`:
   * `0` missing accessions; `0` holding row-count delta (including `value_usd == 0`); max abs diff `< $0.01` on `value_usd`, `net_assets`, `sales`, `reinvestment`, `redemption`; `< 1e-6` pct-pt on class returns; `100%` match on `EC` 9-char `cusip` and 12-char `isin`; `0` eligible passive equity fund-months dropped by ZipLime's `reinvestment`-only filter.
   * *If FAIL:* Switch Phase 2 to downloading all 26 raw SEC N-PORT ZIPs and running a patched Apache-2.0 parser locally.
2. **Series-Flow vs. Separate Class-Return Accounting Gate:**
   * `0` duplicate `(fund_uid, month_end)` flows or `(fund_uid, class_id, month_end)` returns; all active `S000002839` share classes kept separate with pairwise monthly return diffs $\le 5\text{ bps/mo}$; quarterly net flow reconciles with TNA law of motion within `< 0.5%` of lagged TNA for `XBI`, `XLK`, and `Vanguard 500`.
3. **Portfolio Sum-to-Net-Assets Gate:**
   * $\left|\sum_i \text{value\_usd}_{i,s,q} + \text{cash\_not\_reported}_{s,q} - \text{net\_assets}_{s,q}\right| / \text{net\_assets}_{s,q} < 1.0\%$ across all 8 fund-quarter observations (`XBI`, `XLK`, `Vanguard 500`, `SPY` $\times$ 2 quarters).
4. **Public Dated Security-to-Issuer Resolution Gate:**
   * `0` join fan-out (`rows_after == rows_before`); value-weighted U.S. `EC` resolution $\ge 99.5\%$ on `XLK`/`Vanguard 500` and $\ge 98.0\%$ on `XBI`; `2019-12-31` `FB` $\to$ `0001326801`, `GOOGL`+`GOOG` $\to$ `0001652044`, and `2019-12-31` acquired `XBI` biotechs resolve to their 2019 issuer (not `NULL` or acquirer).
   * *If FAIL:* Augment the public dated bridge with N-PORT `issuer_lei` $\to$ GLEIF/SEC CIK and/or SEC 13D/13G CUSIP mappings before proceeding to Phase 3.

Write `reports/phase1_gate.md` with exact numbers and stop/branch cleanly if any gate fails.

### Phase 2 — Full Input Acquisition
* Download remaining 24 quarters of ZipLime `holdings` (`2019q4`–`2026q1`, ~3.45 GB) pinned to `6aa8d40` (or all 26 raw SEC N-PORT ZIPs if Phase 1 Gate 1 failed).
* Download all 31 SEC N-CEN ZIPs (`2018q3`–`2026q1`, ~400 MB) with integrity checks and SHA-256 inventory (`data/manifest_sha256.json`).

### Phase 3 — Clean-Room Panel Pipeline (`src/nport_panel/` + `tests/`)
Implement modular, unit-tested Polars components:
1. `clean_base.py` — sentinel cleanup, `filings` context join, clean `net_flow` recomputation.
2. `fund_identity.py` — canonical `fund_uid` (`series_id` or `CIK:<registrant_cik>`).
3. `dedup.py` — parameterized as-of (`filed_date <= cutoff`) deterministic dedup at 3 grains (holdings, monthly flows, monthly class returns).
4. `eligibility.py` — cross-quarter as-of N-CEN parser + UIT ETF inclusion + lagged 80% U.S. equity rule.
5. `issuer_link.py` — public date-bounded security-to-issuer bridge (`security-master` spans + LEI/ISIN fallback).
6. `calendar.py` — calendar-quarter flow rollup, class-return compounding, lagged holdings pairing (`holdings_staleness_days`), and stock-level passive flow-exposure outputs (`data/panel/`).

### Phase 4 — Full-Panel Audit & Report
* Run `pytest` (unit + integration tests covering all 6 traps above).
* Generate `reports/panel_validation.md` with:
  * Zero duplicate keys across all output tables;
  * Quarter-by-quarter fund counts & total AUM (split by N-1A mutual fund, N-1A ETF, UIT ETF);
  * Distributions (p5/p25/p50/p75/p95) of holdings-to-NAV coverage, flow–TNA reconciliation error, `holdings_staleness_days`, and value-weighted issuer resolution rate;
  * Dedicated verification tables for `XBI`, `XLK`, `Vanguard 500`, and `SPY`.
